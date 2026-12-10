{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Session
  (
    SessionStore (..),
    Snapshot (..),
    encodeSnapshot,
    decodeSnapshot,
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
import Data.Word (Word16, Word64, Word8)

import Network.MQTT.Topic (TopicName)
import Network.MQTT.Codec (Parsed (..), decodePacket, encodePacket)
import Network.MQTT.Core
  ( ClientId (..),
    PacketId (..),
    ProtocolVersion (..),
    QoS (..),
    protocolLevel,
    word16ToPacketId
  )
import Network.MQTT.Engine (PublishWait (..), SavedFlow (..), Snapshot (..))
import Network.MQTT.Engine.Expiry (ageSent, expiryInterval)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties (..), PublishTopic (..))
import Network.MQTT.Property (SessionExpiryInterval (..))

data SessionStore = SessionStore
  { sessionLoad :: ClientId -> IO (Maybe ByteString)
  , sessionSave :: ClientId -> ByteString -> IO ()
  , sessionDelete :: ClientId -> IO ()
  }

formatVersion :: Word8
formatVersion = 2

-- | The bytes of a snapshot saved at this time, in seconds on the clock of
-- 'nowSeconds'. 'Nothing' when one of its publishes cannot be encoded.
encodeSnapshot :: Word64 -> ProtocolVersion -> Snapshot -> Maybe ByteString
encodeSnapshot now version snap = do
  flows <- traverse (encodeFlow version now) (snapshotFlows snap)
  pure . Lazy.toStrict . toLazyByteString $
    word8 formatVersion
      <> word8 (protocolLevel version)
      <> word16BE (fromIntegral (ByteString.length clientBytes))
      <> byteString clientBytes
      <> word32BE (getSessionExpiryInterval (snapshotExpiry snap))
      <> word64BE now
      <> word32BE (fromIntegral (length flows))
      <> mconcat flows
      <> word32BE (fromIntegral (length inbound))
      <> mconcat [word16BE (packetIdValue packetId) | packetId <- inbound]
  where
    clientBytes :: ByteString
    clientBytes = Text.encodeUtf8 (getClientId (snapshotClientId snap))

    inbound :: [PacketId]
    inbound = snapshotInbound snap

-- | A publish is written with the time its message expires, in seconds on
-- the clock of 'nowSeconds', or 0 when it does not expire.
encodeFlow :: ProtocolVersion -> Word64 -> SavedFlow -> Maybe Builder
encodeFlow version now flow =
  case flow of
    SavedPublish wait packetId message -> do
      bytes <-
        either (const Nothing) Just $
          encodePacket
            version
            (PublishPacket Publish {publishDup = False, publishPacketId = Just packetId, publishMessage = message {messageTopic = Named (messageTopic message)}})
      pure
        ( word8 (publishKind wait)
            <> word16BE (packetIdValue packetId)
            <> word64BE (maybe 0 ((now +) . fromIntegral) (expiryInterval message))
            <> word32BE (fromIntegral (ByteString.length bytes))
            <> byteString bytes
        )
    SavedRelease packetId ->
      pure (word8 3 <> word16BE (packetIdValue packetId))

-- | The snapshot in these bytes, read at this time. 'Nothing' when the bytes
-- are not a snapshot of this version, or the session has expired.
decodeSnapshot :: Word64 -> ProtocolVersion -> ByteString -> Maybe Snapshot
decodeSnapshot now version bytes =
  either (const Nothing) Just (AP.parseOnly (snapshotParser now version <* AP.endOfInput) bytes)

nowSeconds :: IO Word64
nowSeconds = fromInteger . floor <$> getPOSIXTime

snapshotParser :: Word64 -> ProtocolVersion -> AP.Parser Snapshot
snapshotParser now version = do
  _ <- AP.word8 formatVersion
  _ <- AP.word8 (protocolLevel version)
  clientLength <- anyWord16be
  clientBytes <- AP.take (fromIntegral clientLength)
  expiry <- SessionExpiryInterval <$> anyWord32be
  saved <- anyWord64be

  let elapsed :: Word64
      elapsed = if now >= saved then now - saved else 0

  let expired :: Bool
      expired = expiry /= SessionNeverExpires && elapsed >= fromIntegral (getSessionExpiryInterval expiry)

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
          topic <- case messageTopic (publishMessage publish) of
            Named name -> pure name
            _ -> fail "outbound PUBLISH with a Topic Alias"
          let message = (publishMessage publish) {messageTopic = topic}
          guard (null (propSubscriptionIdentifiers (messageProperties message)))
          guard (isRight (encodePacket version packet))
          pure (aged wait packetId deadline message)
        _ -> fail "outbound PUBLISH does not decode"

    waitQoS :: PublishWait -> QoS
    waitQoS AwaitingAck = AtLeastOnce
    waitQoS AwaitingRec = ExactlyOnce

    aged :: PublishWait -> PacketId -> Word64 -> Message TopicName PublishProperties -> Maybe SavedFlow
    aged wait packetId deadline message =
      SavedPublish wait packetId
        <$> ageSent wait (\interval -> min (toInteger interval) (toInteger deadline - toInteger now)) message

publishKind :: PublishWait -> Word8
publishKind AwaitingAck = 1
publishKind AwaitingRec = 2

packetIdValue :: PacketId -> Word16
packetIdValue (PacketId n) = n
