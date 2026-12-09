{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Session
  (
    SessionStore (..),
    Snapshot (..),
    snapshotSession,
    loadSession,
    snapshotFlowCount,
    restoreSession,
    nowSeconds
  )
where

import Control.Monad (guard)
import Data.Attoparsec.Binary (anyWord16be, anyWord32be, anyWord64be)
import Data.Attoparsec.ByteString qualified as AP
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.ByteString.Builder
  ( Builder,
    byteString,
    toLazyByteString,
    word16BE,
    word32BE,
    word64BE,
    word8,
  )
import Data.ByteString.Lazy qualified as Lazy
import Data.Either (isRight)
import Data.Maybe (catMaybes)
import Data.Set qualified as Set
import Data.Text.Encoding qualified as Text
import Data.Time.Clock.POSIX (getPOSIXTime)
import Data.Word (Word16, Word32, Word64, Word8)

import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Codec (DecodeResult (..), decodePacket, encodePacket)
import Network.MQTT.Engine (Engine (..), PublishWait (..), SavedFlow (..), SessionState (..), restoredEngine, savedFlows, sessionOutlives)
import Network.MQTT.Engine.Expiry (ageMessage, expiryInterval)
import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties (..))
import Network.MQTT.PacketId (PacketId (..), word16ToPacketId)
import Network.MQTT.Property (TopicAlias (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))

data SessionStore = SessionStore
  { sessionLoad :: ClientId -> IO (Maybe ByteString)
  , sessionSave :: ClientId -> ByteString -> IO ()
  , sessionDelete :: ClientId -> IO ()
  }

data Snapshot = Snapshot
  { snapshotClientId :: ClientId
  , snapshotExpiry :: Word32
  , snapshotFlows :: [SavedFlow]
  , snapshotInbound :: [PacketId]
  }
  deriving stock (Eq, Show)

formatVersion :: Word8
formatVersion = 2

snapshotSession :: Word64 -> Engine -> Maybe ByteString
snapshotSession now engine = do
  guard (sessionExists session && sessionOutlives engine)
  clientId <- sessionClientId session
  flows <- traverse (encodeFlow (engineVersion engine) now) (savedFlows engine)
  let clientBytes = Text.encodeUtf8 (getClientId clientId)
      inbound = Set.toList (engineInboundQoS2 engine)
  pure . Lazy.toStrict . toLazyByteString $
    word8 formatVersion
      <> word8 (levelOf (engineVersion engine))
      <> word16BE (fromIntegral (ByteString.length clientBytes))
      <> byteString clientBytes
      <> word32BE (sessionExpiry session)
      <> word64BE now
      <> word32BE (fromIntegral (length flows))
      <> mconcat flows
      <> word32BE (fromIntegral (length inbound))
      <> mconcat [word16BE (packetIdValue packetId) | packetId <- inbound]
  where
    session :: SessionState
    session = engineSession engine

-- | A publish is written with the time its message expires, in seconds on
-- the clock of 'nowSeconds', or 0 when it does not expire.
encodeFlow :: ProtocolVersion -> Word64 -> SavedFlow -> Maybe Builder
encodeFlow version now flow =
  case flow of
    SavedPublish wait packetId publish -> do
      bytes <-
        either (const Nothing) Just $
          encodePacket version (PublishPacket publish {publishDup = False, publishPacketId = Just packetId})
      pure
        ( word8 (publishKind wait)
            <> word16BE (packetIdValue packetId)
            <> word64BE (maybe 0 ((now +) . fromIntegral) (expiryInterval (publishMessage publish)))
            <> word32BE (fromIntegral (ByteString.length bytes))
            <> byteString bytes
        )
    SavedRelease packetId ->
      pure (word8 3 <> word16BE (packetIdValue packetId))

loadSession :: Word64 -> ProtocolVersion -> ByteString -> Maybe Snapshot
loadSession now version bytes =
  either (const Nothing) Just (AP.parseOnly (snapshotParser now version <* AP.endOfInput) bytes)

snapshotFlowCount :: Snapshot -> Int
snapshotFlowCount = length . snapshotFlows

restoreSession :: ProtocolVersion -> [RequestId] -> MonoTime -> Snapshot -> Engine
restoreSession version requests restoredAt snap =
  restoredEngine
    version
    (snapshotClientId snap)
    (snapshotExpiry snap)
    restoredAt
    requests
    (snapshotFlows snap)
    (snapshotInbound snap)

nowSeconds :: IO Word64
nowSeconds = fromInteger . floor <$> getPOSIXTime

snapshotParser :: Word64 -> ProtocolVersion -> AP.Parser Snapshot
snapshotParser now version = do
  _ <- AP.word8 formatVersion
  _ <- AP.word8 (levelOf version)
  clientLength <- anyWord16be
  clientBytes <- AP.take (fromIntegral clientLength)
  expiry <- anyWord32be
  saved <- anyWord64be
  let elapsed :: Word64
      elapsed = if now >= saved then now - saved else 0
      expired :: Bool
      expired = expiry /= maxBound && elapsed >= fromIntegral expiry
  guard (not expired)
  clientId <- either (const (fail "client id is not UTF-8")) (pure . ClientId) (Text.decodeUtf8' clientBytes)
  flowCount <- anyWord32be
  flows <- catMaybes <$> AP.count (fromIntegral flowCount) (flowParser version now)
  guard (distinct (map flowPacketId flows))
  inboundCount <- anyWord32be
  inbound <- AP.count (fromIntegral inboundCount) packetIdParser
  pure
    Snapshot
      { snapshotClientId = clientId
      , snapshotExpiry = expiry
      , snapshotFlows = flows
      , snapshotInbound = inbound
      }
  where
    distinct :: [PacketId] -> Bool
    distinct packetIds = Set.size (Set.fromList packetIds) == length packetIds

    flowPacketId :: SavedFlow -> PacketId
    flowPacketId (SavedPublish _ packetId _) = packetId
    flowPacketId (SavedRelease packetId) = packetId

packetIdParser :: AP.Parser PacketId
packetIdParser = anyWord16be >>= maybe (fail "packet identifier 0") pure . word16ToPacketId

-- | A flow is dropped (Nothing) when its message has expired by the time it
-- is read. A flow fails the whole parse when it is not exactly one PUBLISH
-- with its own identifier, of the QoS its kind waits for, that the engine
-- can send again as it is. A message is read with the seconds left before
-- its stored deadline, and never more than the interval it was stored with.
flowParser :: ProtocolVersion -> Word64 -> AP.Parser (Maybe SavedFlow)
flowParser version now = do
  kind <- AP.anyWord8
  case kind of
    1 -> publishFlow AwaitingAck
    2 -> publishFlow AwaitingRec
    3 -> Just . SavedRelease <$> packetIdParser
    _ -> fail "unknown kind of outbound message"
  where
    publishFlow :: PublishWait -> AP.Parser (Maybe SavedFlow)
    publishFlow wait = do
      packetId <- packetIdParser
      deadline <- anyWord64be
      len <- anyWord32be
      bytes <- AP.take (fromIntegral len)
      case decodePacket version bytes of
        Decoded packet@(PublishPacket publish) rest -> do
          guard (ByteString.null rest && publishPacketId publish == Just packetId)
          guard (messageQoS (publishMessage publish) == waitQoS wait)
          guard (propTopicAlias (messageProperties (publishMessage publish)) == NoTopicAlias)
          guard (isRight (encodePacket version packet))
          pure (aged wait packetId deadline publish)
        _ -> fail "outbound PUBLISH does not decode"

    waitQoS :: PublishWait -> QoS
    waitQoS AwaitingAck = AtLeastOnce
    waitQoS AwaitingRec = ExactlyOnce

    aged :: PublishWait -> PacketId -> Word64 -> Publish -> Maybe SavedFlow
    aged wait packetId deadline publish =
      (\message -> SavedPublish wait packetId publish {publishMessage = message})
        <$> ageMessage
          (wait == AwaitingRec)
          (\interval -> min (toInteger interval) (toInteger deadline - toInteger now))
          (publishMessage publish)

levelOf :: ProtocolVersion -> Word8
levelOf MQTT311 = 4
levelOf MQTT50 = 5

publishKind :: PublishWait -> Word8
publishKind AwaitingAck = 1
publishKind AwaitingRec = 2

packetIdValue :: PacketId -> Word16
packetIdValue (PacketId n) = n
