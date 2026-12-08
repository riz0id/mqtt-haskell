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
import Data.Maybe (catMaybes)
import Data.Set qualified as Set
import Data.Text.Encoding qualified as Text
import Data.Time.Clock.POSIX (getPOSIXTime)
import Data.Word (Word16, Word32, Word64, Word8)

import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Codec (DecodeResult (..), decodePacket, encodePacket)
import Network.MQTT.Engine (Engine (..), SavedFlow (..), restoredEngine, savedFlows, sessionOutlives)
import Network.MQTT.Engine.Expiry (ageMessage)
import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.PacketId (PacketId (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))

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
formatVersion = 1

snapshotSession :: Word64 -> Engine -> Maybe ByteString
snapshotSession now engine = do
  guard (engineHasSession engine && sessionOutlives engine)
  clientId <- engineSessionClientId engine
  flows <- traverse (encodeFlow (engineVersion engine)) (savedFlows engine)
  let clientBytes = Text.encodeUtf8 (getClientId clientId)
      inbound = Set.toList (engineInboundQoS2 engine)
  pure . Lazy.toStrict . toLazyByteString $
    word8 formatVersion
      <> word8 (levelOf (engineVersion engine))
      <> word16BE (fromIntegral (ByteString.length clientBytes))
      <> byteString clientBytes
      <> word32BE (engineSessionExpiry engine)
      <> word64BE now
      <> word32BE (fromIntegral (length flows))
      <> mconcat flows
      <> word32BE (fromIntegral (length inbound))
      <> mconcat [word16BE (packetIdValue packetId) | packetId <- inbound]

encodeFlow :: ProtocolVersion -> SavedFlow -> Maybe Builder
encodeFlow version flow =
  case flow of
    SavedPublish awaitingRec packetId publish -> do
      bytes <-
        either (const Nothing) Just $
          encodePacket version (PublishPacket publish {publishDup = False, publishPacketId = Just packetId})
      pure
        ( word8 (if awaitingRec then 2 else 1)
            <> word16BE (packetIdValue packetId)
            <> word32BE (fromIntegral (ByteString.length bytes))
            <> byteString bytes
        )
    SavedRelease packetId ->
      pure (word8 3 <> word16BE (packetIdValue packetId))

loadSession :: Word64 -> ProtocolVersion -> ByteString -> Maybe Snapshot
loadSession now version bytes = do
  raw <- either (const Nothing) Just (AP.parseOnly (rawParser <* AP.endOfInput) bytes)
  guard (rawLevel raw == levelOf version)
  let elapsed = if now >= rawSaved raw then now - rawSaved raw else 0
      expiry = rawExpiry raw
      expired = expiry /= maxBound && elapsed >= fromIntegral expiry
  guard (not expired)
  clientId <- ClientId <$> either (const Nothing) Just (Text.decodeUtf8' (rawClientId raw))
  flows <- catMaybes <$> traverse (loadFlow version elapsed) (rawFlows raw)
  pure
    Snapshot
      { snapshotClientId = clientId
      , snapshotExpiry = expiry
      , snapshotFlows = flows
      , snapshotInbound = map PacketId (rawInbound raw)
      }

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

levelOf :: ProtocolVersion -> Word8
levelOf MQTT311 = 4
levelOf MQTT50 = 5

packetIdValue :: PacketId -> Word16
packetIdValue (PacketId n) = n

data Raw = Raw
  { rawLevel :: Word8
  , rawClientId :: ByteString
  , rawExpiry :: Word32
  , rawSaved :: Word64
  , rawFlows :: [RawFlow]
  , rawInbound :: [Word16]
  }

data RawFlow
  = RawPublish Bool Word16 ByteString
  | RawRelease Word16

rawParser :: AP.Parser Raw
rawParser = do
  _ <- AP.word8 formatVersion
  level <- AP.anyWord8
  clientLength <- anyWord16be
  clientBytes <- AP.take (fromIntegral clientLength)
  expiry <- anyWord32be
  saved <- anyWord64be
  flowCount <- anyWord32be
  flows <- AP.count (fromIntegral flowCount) rawFlowParser
  inboundCount <- anyWord32be
  inbound <- AP.count (fromIntegral inboundCount) anyWord16be
  pure
    Raw
      { rawLevel = level
      , rawClientId = clientBytes
      , rawExpiry = expiry
      , rawSaved = saved
      , rawFlows = flows
      , rawInbound = inbound
      }

rawFlowParser :: AP.Parser RawFlow
rawFlowParser = do
  kind <- AP.anyWord8
  case kind of
    1 -> publish False
    2 -> publish True
    3 -> RawRelease <$> anyWord16be
    _ -> fail "unknown kind of outbound message"
  where
    publish awaitingRec = do
      packetId <- anyWord16be
      len <- anyWord32be
      bytes <- AP.take (fromIntegral len)
      pure (RawPublish awaitingRec packetId bytes)

loadFlow :: ProtocolVersion -> Word64 -> RawFlow -> Maybe (Maybe SavedFlow)
loadFlow version elapsed flow =
  case flow of
    RawRelease packetId -> pure (Just (SavedRelease (PacketId packetId)))
    RawPublish awaitingRec packetId bytes ->
      case decodePacket version bytes of
        Decoded (PublishPacket publish) rest -> do
          guard (ByteString.null rest && publishPacketId publish == Just (PacketId packetId))
          pure (aged awaitingRec (PacketId packetId) publish)
        _ -> Nothing
  where
    aged awaitingRec packetId publish =
      (\message -> SavedPublish awaitingRec packetId publish {publishMessage = message})
        <$> ageMessage awaitingRec (\interval -> toInteger interval - toInteger elapsed) (publishMessage publish)
