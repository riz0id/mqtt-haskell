{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Session
  (
    SessionStore (..),
    SessionFailure (..),
    Snapshot (..),
    encodeSnapshot,
    decodeSnapshot,
    SnapshotError (..),
    nowSeconds
  )
where

import Control.DeepSeq (NFData (..), rwhnf)
import Control.Exception (SomeException)
import Control.Monad (replicateM, unless, when)
import Control.Monad.Except (throwError)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Except (ExceptT, runExceptT)
import Data.Attoparsec.Binary (anyWord16be, anyWord32be, anyWord64be)
import Data.Attoparsec.ByteString qualified as AP
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.ByteString.Builder (Builder, byteString, toLazyByteString, word16BE,
                                word32BE, word64BE, word8)
import Data.ByteString.Lazy qualified as Lazy
import Data.Data (Data)
import Data.Either (isRight)
import Data.Maybe (catMaybes)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Encoding qualified as Text
import Data.Time.Clock.POSIX (getPOSIXTime)
import Data.Word (Word16, Word64, Word8)

import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Codec (Parsed (..), decodePacket, encodePacket)
import Network.MQTT.Core (ClientId (..), PacketId (..), ProtocolVersion (..),
                          QoS (..), protocolLevel, word16ToPacketId)
import Network.MQTT.Engine (PublishWait (..), SavedFlow (..), Snapshot (..))
import Network.MQTT.Engine.Expiry (ageSent, expiryInterval)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Orphans ()
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties (..),
                                    PublishTopic (..))
import Network.MQTT.Property (SessionExpiryInterval (..))
import Network.MQTT.Topic (Topic)

data SessionStore = SessionStore
  { sessionLoad   :: ClientId -> IO (Maybe ByteString)
  , sessionSave   :: ClientId -> ByteString -> IO ()
  , sessionDelete :: ClientId -> IO ()
  }
  deriving stock (Generic)

-- | The fields are functions, which have no normal form beyond WHNF.
instance NFData SessionStore where
  rnf = rwhnf

-- | A failure of the session store, or a stored session that cannot be
-- resumed. The connection goes on without the stored session.
data SessionFailure
  = SessionLoadFailed SomeException
    -- ^ 'sessionLoad' threw
  | SessionSaveFailed SomeException
    -- ^ 'sessionSave' threw
  | SessionDeleteFailed SomeException
    -- ^ 'sessionDelete' threw
  | SessionRejected SnapshotError
    -- ^ what 'sessionLoad' gave is not a snapshot that can be resumed
  | SessionForOtherClient ClientId
    -- ^ what 'sessionLoad' gave is the session of this other ClientId
  deriving stock (Generic, Show)
  deriving anyclass (NFData)

-- | The reason bytes are not a snapshot that can be resumed.
data SnapshotError
  = SnapshotExpired
    -- ^ the session's expiry interval ran out before the snapshot was read
  | SnapshotVersionMismatch
    -- ^ the session is of the other protocol version
  | SnapshotMalformed Text
    -- ^ the bytes are not a snapshot of this format
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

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

-- | The snapshot in these bytes, read at this time.
decodeSnapshot :: Word64 -> ProtocolVersion -> ByteString -> Either SnapshotError Snapshot
decodeSnapshot now version bytes =
  case AP.parseOnly (runExceptT (snapshotParser now version <* lift AP.endOfInput)) bytes of
    Left message -> Left (SnapshotMalformed (Text.pack message))
    Right result -> result

nowSeconds :: IO Word64
nowSeconds = fromInteger . floor <$> getPOSIXTime

-- | A decoder of a snapshot, built on attoparsec. A failure inside
-- attoparsec, such as bytes that end too soon, is 'SnapshotMalformed'.
type SnapshotParser = ExceptT SnapshotError AP.Parser

malformed :: Text -> SnapshotParser a
malformed = throwError . SnapshotMalformed

snapshotParser :: Word64 -> ProtocolVersion -> SnapshotParser Snapshot
snapshotParser now version = do
  format <- lift AP.anyWord8
  unless (format == formatVersion) (malformed "unknown snapshot format")
  level <- lift AP.anyWord8
  unless (level == protocolLevel version) (throwError SnapshotVersionMismatch)
  clientLength <- lift anyWord16be
  clientBytes <- lift (AP.take (fromIntegral clientLength))
  expiry <- SessionExpiryInterval <$> lift anyWord32be
  saved <- lift anyWord64be

  let elapsed :: Word64
      elapsed = if now >= saved then now - saved else 0

  let expired :: Bool
      expired = expiry /= SessionNeverExpires && elapsed >= fromIntegral (getSessionExpiryInterval expiry)

  when expired (throwError SnapshotExpired)
  clientId <- either (const (malformed "client id is not UTF-8")) (pure . ClientId) (Text.decodeUtf8' clientBytes)
  flowCount <- lift anyWord32be
  flows <- catMaybes <$> replicateM (fromIntegral flowCount) (flowParser version now)
  unless (distinct (map flowPacketId flows)) (malformed "two outbound messages with one packet identifier")
  inboundCount <- lift anyWord32be
  inbound <- replicateM (fromIntegral inboundCount) packetIdParser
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
    flowPacketId (SavedRelease packetId)     = packetId

packetIdParser :: SnapshotParser PacketId
packetIdParser = lift anyWord16be >>= maybe (malformed "packet identifier 0") pure . word16ToPacketId

-- | A flow is dropped (Nothing) when its message has expired by the time it
-- is read. A flow fails the whole parse when it is not exactly one PUBLISH
-- with its own identifier, of the QoS its kind waits for, that the engine
-- can send again as it is. A message is read with the seconds left before
-- its stored deadline, and never more than the interval it was stored with.
flowParser :: ProtocolVersion -> Word64 -> SnapshotParser (Maybe SavedFlow)
flowParser version now = do
  kind <- lift AP.anyWord8
  case kind of
    1 -> publishFlow AwaitingAck
    2 -> publishFlow AwaitingRec
    3 -> Just . SavedRelease <$> packetIdParser
    _ -> malformed "unknown kind of outbound message"
  where
    publishFlow :: PublishWait -> SnapshotParser (Maybe SavedFlow)
    publishFlow wait = do
      packetId <- packetIdParser
      deadline <- lift anyWord64be
      len <- lift anyWord32be
      bytes <- lift (AP.take (fromIntegral len))
      case decodePacket version bytes of
        Decoded packet@(PublishPacket publish) rest -> do
          unless (ByteString.null rest && publishPacketId publish == Just packetId) $
            malformed "outbound PUBLISH is not one packet with its own identifier"
          unless (messageQoS (publishMessage publish) == waitQoS wait) $
            malformed "outbound PUBLISH of another QoS than its flow"
          topic <- case messageTopic (publishMessage publish) of
            Named name -> pure name
            _          -> malformed "outbound PUBLISH with a Topic Alias"
          let message = (publishMessage publish) {messageTopic = topic}
          unless (null (propSubscriptionIdentifiers (messageProperties message))) $
            malformed "outbound PUBLISH with a Subscription Identifier"
          unless (isRight (encodePacket version packet)) $
            malformed "outbound PUBLISH cannot be sent again"
          pure (aged wait packetId deadline message)
        _ -> malformed "outbound PUBLISH does not decode"

    waitQoS :: PublishWait -> QoS
    waitQoS AwaitingAck = AtLeastOnce
    waitQoS AwaitingRec = ExactlyOnce

    aged :: PublishWait -> PacketId -> Word64 -> Message Topic PublishProperties -> Maybe SavedFlow
    aged wait packetId deadline message =
      SavedPublish wait packetId
        <$> ageSent wait (\interval -> min (toInteger interval) (toInteger deadline - toInteger now)) message

publishKind :: PublishWait -> Word8
publishKind AwaitingAck = 1
publishKind AwaitingRec = 2

packetIdValue :: PacketId -> Word16
packetIdValue (PacketId n) = n
