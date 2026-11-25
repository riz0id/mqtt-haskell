{-# LANGUAGE OverloadedStrings #-}

-- | Session state kept outside the process, through a 'SessionStore' the caller
-- supplies (v5 [MQTT-3.1.2-23], [MQTT-4.1.0-1]; v3 [MQTT-4.1.0-1]). When a
-- connection ends whose session outlives it, the session is written to the
-- store; a connect that resumes one reads it back. The library writes and
-- reads the bytes, so the caller needs no format of its own.
--
-- A snapshot holds what a resume needs: the QoS 1 and 2 messages not yet
-- acknowledged, the QoS 2 identifiers received and not yet released, the
-- session's ClientId, and its expiry. Time is the wall clock, since a restart
-- does not carry the monotonic clock over: the expiry and the Message Expiry
-- Intervals are reduced by the time the snapshot waited.
module Network.MQTT.Session
  ( -- * SessionStore
    SessionStore (..),
    -- * Snapshot
    Snapshot (..),
    snapshotSession,
    loadSession,
    snapshotFlowCount,
    restoreSession,
    nowSeconds
  )
where

import Control.Monad (guard)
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
import Network.MQTT.Engine.Config (Config)
import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.PacketId (PacketId (..))
import Network.MQTT.Property (Properties (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))

-- SessionStore ----------------------------------------------------------------

-- | Where the session of a ClientId is kept between connections and processes.
-- The bytes are opaque to the caller. 'sessionSave' replaces what was stored
-- for the ClientId; 'sessionDelete' removes it. The caller owns durability and
-- atomicity: a save that does not reach the store loses the session.
data SessionStore = SessionStore
  { sessionLoad :: ClientId -> IO (Maybe ByteString)
    -- ^ the bytes stored for the ClientId, if any
  , sessionSave :: ClientId -> ByteString -> IO ()
    -- ^ store the bytes for the ClientId
  , sessionDelete :: ClientId -> IO ()
    -- ^ remove what is stored for the ClientId
  }

-- Snapshot --------------------------------------------------------------------

-- | A session read back from its bytes: what 'restoreSession' needs. Its
-- messages have had the time since they were saved taken off their expiry.
data Snapshot = Snapshot
  { snapshotClientId :: ClientId
    -- ^ the session's ClientId
  , snapshotExpiry :: Word32
    -- ^ the session's expiry, in seconds from when it was saved
  , snapshotFlows :: [SavedFlow]
    -- ^ the outbound messages, in send order
  , snapshotInbound :: [PacketId]
    -- ^ the QoS 2 identifiers received and not yet released
  }
  deriving stock (Eq, Show)

-- | The format version. Bytes written in another format are not read.
formatVersion :: Word8
formatVersion = 1

-- | The session of an engine as bytes, saved at the given wall-clock time in
-- seconds. 'Nothing' when there is no session to keep: no session state, no
-- ClientId, a session that ends with its connection (see 'sessionOutlives'),
-- or a message that cannot be encoded.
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

-- | One outbound message as bytes: its kind, its packet identifier, and for a
-- PUBLISH the packet as the codec writes it, with DUP clear.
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

-- | The session in the bytes, if it was written at the given protocol version,
-- is well formed, has not expired by the given wall-clock time in seconds, and
-- its ClientId is valid. The time since it was saved is taken off its expiry
-- and off each Message Expiry Interval. A message whose time has run out is left
-- out, and a QoS 2 message keeps at least one second, as it never expires once
-- its PUBLISH has gone out (v5 [MQTT-4.3.3-7]).
loadSession :: Word64 -> ProtocolVersion -> ByteString -> Maybe Snapshot
loadSession now version bytes = do
  raw <- either (const Nothing) Just (AP.parseOnly (rawParser <* AP.endOfInput) bytes)
  guard (rawLevel raw == levelOf version)
  let elapsed = if now >= rawSaved raw then now - rawSaved raw else 0
      expiry = rawExpiry raw
      -- An expiry of 0xFFFFFFFF never ends the session.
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

-- | The number of outbound messages a snapshot restores. A caller passes that
-- many fresh request identifiers to 'restoreSession'.
snapshotFlowCount :: Snapshot -> Int
snapshotFlowCount = length . snapshotFlows

-- | An engine that holds the session of the snapshot, with the given request
-- identifiers for its outbound messages (see 'snapshotFlowCount'), restored at
-- the given monotonic time (see 'restoredEngine'). A fresh connection starts
-- from it, and CONNACK decides whether it resumes.
restoreSession :: Config -> ProtocolVersion -> [RequestId] -> MonoTime -> Snapshot -> Engine
restoreSession config version requests restoredAt snap =
  restoredEngine
    config
    version
    (snapshotClientId snap)
    (snapshotExpiry snap)
    restoredAt
    requests
    (snapshotFlows snap)
    (snapshotInbound snap)

-- | The current wall-clock time in whole seconds since the epoch.
nowSeconds :: IO Word64
nowSeconds = fromInteger . floor <$> getPOSIXTime

-- Bytes -----------------------------------------------------------------------

-- | The MQTT protocol level byte for a version: 4 for 3.1.1, 5 for 5.0.
levelOf :: ProtocolVersion -> Word8
levelOf MQTT311 = 4
levelOf MQTT50 = 5

packetIdValue :: PacketId -> Word16
packetIdValue (PacketId n) = n

-- | A snapshot as read from the bytes, before the version and the time are
-- checked.
data Raw = Raw
  { rawLevel :: Word8
  , rawClientId :: ByteString
  , rawExpiry :: Word32
  , rawSaved :: Word64
  , rawFlows :: [RawFlow]
  , rawInbound :: [Word16]
  }

-- | One outbound message as read: a PUBLISH with its kind (True for awaiting
-- PUBREC), packet identifier and bytes, or a PUBREL.
data RawFlow
  = RawPublish Bool Word16 ByteString
  | RawRelease Word16

rawParser :: AP.Parser Raw
rawParser = do
  _ <- AP.word8 formatVersion
  level <- AP.anyWord8
  clientLength <- word16
  clientBytes <- AP.take (fromIntegral clientLength)
  expiry <- word32
  saved <- bigEndian 8
  flowCount <- word32
  flows <- AP.count (fromIntegral flowCount) rawFlowParser
  inboundCount <- word32
  inbound <- AP.count (fromIntegral inboundCount) word16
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
    3 -> RawRelease <$> word16
    _ -> fail "unknown kind of outbound message"
  where
    publish awaitingRec = do
      packetId <- word16
      len <- word32
      bytes <- AP.take (fromIntegral len)
      pure (RawPublish awaitingRec packetId bytes)

word16 :: AP.Parser Word16
word16 = fromIntegral <$> bigEndian 2

word32 :: AP.Parser Word32
word32 = fromIntegral <$> bigEndian 4

-- | An unsigned big-endian integer of the given number of bytes.
bigEndian :: Int -> AP.Parser Word64
bigEndian n = foldl (\acc b -> acc * 256 + fromIntegral b) 0 <$> AP.count n AP.anyWord8

-- | One outbound message, read back: a PUBLISH that decodes as the packet with
-- the identifier the header gives, and whose Message Expiry Interval is aged;
-- or a PUBREL. 'Nothing' for a message whose time has run out, and for bytes
-- that are not that packet, which makes the whole snapshot unreadable.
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
      case propMessageExpiryInterval (messageProperties (publishMessage publish)) of
        Nothing -> Just (SavedPublish awaitingRec packetId publish)
        Just interval ->
          let left = toInteger interval - toInteger elapsed
              seconds = if awaitingRec then max 1 left else left
           in if seconds > 0
                then Just (SavedPublish awaitingRec packetId (withSeconds seconds publish))
                else Nothing

    withSeconds seconds publish =
      publish
        { publishMessage =
            (publishMessage publish)
              { messageProperties =
                  (messageProperties (publishMessage publish))
                    {propMessageExpiryInterval = Just (fromInteger seconds)}
              }
        }
