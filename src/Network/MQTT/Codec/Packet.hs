{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Codec.Packet
  (
    PayloadCheck (..),
    encodePacket,
    encodedLength,
    encodedLengthWith,
    encodeFrame,
    encodeFrameWith,
    DecodeResult,
    decodePacket,
    frameSize
  )
where

import Control.DeepSeq (NFData)
import Control.Monad (guard, unless, when, (<$!>))
import Control.Monad.Except (MonadError (..), liftEither)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Except (ExceptT (..), runExceptT, throwE)

import Data.Attoparsec.ByteString qualified as AP
import Data.Bifunctor (first)
import Data.Bits (shiftL, shiftR, testBit, (.&.), (.|.))
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Data (Data)
import Data.Foldable (toList)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (fromMaybe, isJust, isNothing, maybeToList)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16, Word8)

import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)

import Network.MQTT.Codec.Encoding (Encoding (..), byteE, bytesE,
                                    encodingToByteString, word16E)
import Network.MQTT.Codec.Error (DecodeError (..), EncodeError (..))
import Network.MQTT.Codec.Primitive (Parsed (..), Parser, copyByteString,
                                     decodeVarInt, parseBinary, parseString,
                                     parseVarInt, parseWhole, parseWord16,
                                     parseWord8, parsedWith, putBinary,
                                     putString, putVarInt)
import Network.MQTT.Codec.Property (Properties (..), PropertyField (..),
                                    Schema (..), encodeFields, focus,
                                    insertBefore, schemaEncode, schemaParser,
                                    topicAlias)
import Network.MQTT.Core (ClientId (..), PacketId (..), ProtocolVersion (..),
                          QoS (..), mkClientId, protocolLevel, qosToWord8,
                          word16ToPacketId, word8ToQoS)
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (Ack, SomeAck (..), SubAck, UnsubAck)
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckResult (..),
                                    ConnectReturnCode (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Publish (Publish (..), PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..))
import Network.MQTT.Property (KeepAlive (..), PropertyIdentifier (..),
                              TopicAlias (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (RetainHandling (..), SharedFilter (..),
                                  SubscribeOptions (..), Subscription (..),
                                  SubscriptionFilter (..), isShared,
                                  mkSharedFilter, mkTopicFilter,
                                  parseSubscriptionFilter,
                                  renderSubscriptionFilter, sharePrefix)
import Network.MQTT.Topic (Topic (..), mkTopicName, renderTopicFilter,
                           renderTopicName)

-- | Whether an encode checks that a payload marked as UTF-8 is valid UTF-8.
data PayloadCheck
  = CheckPayload
  | TrustPayload
    -- ^ the payload was checked before
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

encodePacket :: ProtocolVersion -> Packet -> Either EncodeError ByteString
encodePacket v pkt = encodingToByteString <$> encodeFrame v pkt

-- | The encoded length of a packet, checked as 'encodePacket' checks it, but
-- without building the bytes.
encodedLength :: ProtocolVersion -> Packet -> Either EncodeError Int
encodedLength = encodedLengthWith CheckPayload

-- | 'encodedLength', with or without the check of a UTF-8 payload.
encodedLengthWith :: PayloadCheck -> ProtocolVersion -> Packet -> Either EncodeError Int
encodedLengthWith check v pkt = encodingLength <$> encodeFrameWith check v pkt

-- | The packet, as an 'Encoding': the fixed header byte, the Remaining Length,
-- then the body.
encodeFrame :: MonadError EncodeError m => ProtocolVersion -> Packet -> m Encoding
encodeFrame = encodeFrameWith CheckPayload

-- | 'encodeFrame', with or without the check of a UTF-8 payload.
encodeFrameWith :: MonadError EncodeError m => PayloadCheck -> ProtocolVersion -> Packet -> m Encoding
encodeFrameWith check v pkt = do
  (header, chunks) <- encodeBody check v pkt
  let body = mconcat chunks
  len <- remainingLength (encodingLength body)
  pure (byteE header <> len <> body)

remainingLength :: MonadError EncodeError m => Int -> m Encoding
remainingLength n = maybe (throwError (RemainingLengthTooLarge n)) pure (putVarInt n)

encodeBody :: MonadError EncodeError m => PayloadCheck -> ProtocolVersion -> Packet -> m (Word8, [Encoding])
encodeBody check v pkt = case pkt of
  ConnectPacket c     -> (0x10,) <$> encodeConnect check v c
  ConnAckPacket c     -> (0x20,) <$> encodeConnAck v c
  PublishPacket p     -> encodePublish check v p
  PubAckPacket a      -> (0x40,) <$> encodeAck v "PUBACK" a
  PubRecPacket a      -> (0x50,) <$> encodeAck v "PUBREC" a
  PubRelPacket a      -> (0x62,) <$> encodeAck v "PUBREL" a
  PubCompPacket a     -> (0x70,) <$> encodeAck v "PUBCOMP" a
  SubscribePacket s   -> (0x82,) <$> encodeSubscribe v s
  SubAckPacket s      -> (0x90,) <$> encodeSubAck v s
  UnsubscribePacket u -> (0xA2,) <$> encodeUnsubscribe v u
  UnsubAckPacket u    -> (0xB0,) <$> encodeUnsubAck v u
  PingReqPacket       -> pure (0xC0, [])
  PingRespPacket      -> pure (0xD0, [])
  DisconnectPacket d  -> (0xE0,) <$> encodeDisconnect v d
  AuthPacket a        -> (0xF0,) <$> encodeAuth v a

encodeConnect :: MonadError EncodeError m => PayloadCheck -> ProtocolVersion -> Connect -> m [Encoding]
encodeConnect check v c = do
  when (connectVersion c /= v) (throwError (VersionMismatch "CONNECT protocol version"))
  when (v == MQTT311 && isJust (connectPassword c) && isNothing (connectUserName c)) $
    throwError (UnsupportedInV311 "Password without User Name")
  name <- putString "Protocol Name" "MQTT"
  props <- putProperties v "CONNECT Properties" (connectProperties c)
  let ClientId cid = connectClientId c
  cid' <- putString "Client Identifier" cid
  will <- traverse encodeWill (connectWill c)
  user <- traverse (putString "User Name") (connectUserName c)
  pass <- traverse (putBinary "Password") (connectPassword c)
  let willFlags = case connectWill c of
        Nothing -> 0
        Just m ->
          0x04
            .|. (qosToWord8 (messageQoS m) `shiftL` 3)
            .|. flag 0x20 (messageRetain m)
      flags =
        flag 0x80 (isJust user)
          .|. flag 0x40 (isJust pass)
          .|. willFlags
          .|. flag 0x02 (connectCleanStart c)
  pure
    ( [ name,
        byteE (protocolLevel v),
        byteE flags,
        word16E (getKeepAlive (connectKeepAlive c)),
        props,
        cid'
      ]
        ++ fromMaybe [] will
        ++ maybeToList user
        ++ maybeToList pass
    )
  where
    encodeWill m = do
      let wire = messageProperties m
      wprops <- putProperties v "Will Properties" wire
      checkResponseTopic (Connect.propResponseTopic wire)
      checkMessageProperties
        check
        "Will Payload"
        (getPayload (messagePayload m))
        (Connect.propPayloadFormatIndicator wire)
      topic <- putTopicName "Will Topic" (messageTopic m)
      payload <- putBinary "Will Payload" (getPayload (messagePayload m))
      pure [wprops, topic, payload]

encodeConnAck :: MonadError EncodeError m => ProtocolVersion -> ConnAck -> m [Encoding]
encodeConnAck v c = do
  code <- case (v, connAckResult c) of
    (MQTT311, ConnAckV311 rc) -> pure (getConnectReturnCode rc)
    (MQTT50, ConnAckV50 (ReasonCode rc)) -> pure rc
    _ -> throwError (VersionMismatch "CONNACK result")
  props <- putProperties v "CONNACK Properties" (connAckProperties c)
  -- A non-zero code forces Session Present to 0 [MQTT-3.2.2-4] [MQTT-3.2.2-6].
  pure
    [ byteE (flag 0x01 (connAckSessionPresent c && code == 0)),
      byteE code,
      props
    ]

encodePublish :: MonadError EncodeError m => PayloadCheck -> ProtocolVersion -> Publish -> m (Word8, [Encoding])
encodePublish check v p = do
  pid <- case (qos, publishPacketId p) of
    (AtMostOnce, Nothing) -> pure []
    (AtMostOnce, Just _) -> throwError (EncodeViolation Qos0PublishWithPacketId)
    (_, Nothing) -> throwError (EncodeViolation Qos12PublishWithoutPacketId)
    (_, Just i) -> pure <$> putPacketId i
  when (qos == AtMostOnce && publishDup p) (throwError DupWithQoS0)
  topic <- encodeTopic
  props <- putPropertiesWith publishSchema v "PUBLISH Properties" (fromMaybe NoTopicAlias (aliasOf (messageTopic m)), props0)
  checkResponseTopic (Publish.propResponseTopic props0)
  checkMessageProperties
    check
    "Payload"
    (getPayload (messagePayload m))
    (Publish.propPayloadFormatIndicator props0)
  let header =
        0x30
          .|. flag 0x08 (publishDup p)
          .|. (qosToWord8 qos `shiftL` 1)
          .|. flag 0x01 (messageRetain m)
  pure (header, topic : pid ++ [props, bytesE (getPayload (messagePayload m))])
  where
    m = publishMessage p
    qos = messageQoS m
    props0 = messageProperties m
    encodeTopic = case messageTopic m of
      Named name -> putTopicName "Topic Name" name
      NamedWithAlias name _ -> putTopicName "Topic Name" name
      AliasOnly _
        | v == MQTT50 -> putString "Topic Name" Text.empty
        | otherwise -> throwError (UnsupportedInV311 "Topic Alias")

    aliasOf :: PublishTopic -> Maybe TopicAlias
    aliasOf (Named _)                = Nothing
    aliasOf (NamedWithAlias _ alias) = Just alias
    aliasOf (AliasOnly alias)        = Just alias

encodeAck :: MonadError EncodeError m => ProtocolVersion -> Text -> Ack -> m [Encoding]
encodeAck v name a = do
  pid <- putPacketId (ackPacketId a)
  props <- putProperties v (name <> " Properties") (ackProperties a)
  case v of
    MQTT311 -> do
      requireSuccessV311 (name <> " Reason Code") (ackReason a)
      pure [pid]
    MQTT50 -> pure [pid, byteE (getReasonCode (ackReason a)), props]

encodeSubscribe :: MonadError EncodeError m => ProtocolVersion -> Subscribe -> m [Encoding]
encodeSubscribe v s = do
  pid <- putPacketId (subscribePacketId s)
  props <- putProperties v name (subscribeProperties s)
  entries <- traverse entry (toList (subscribeSubscriptions s))
  pure (pid : props : concat entries)
  where
    name = "SUBSCRIBE Properties"
    entry sub = do
      filt <- putSubscriptionFilter v (subscriptionFilter sub)
      opts <- subscribeOptions (subscriptionOptions sub)
      when
        (v == MQTT50 && isShared (subscriptionFilter sub) && subOptNoLocal (subscriptionOptions sub))
        (throwError (EncodeViolation SharedSubscriptionWithNoLocal))
      pure [filt, byteE opts]
    subscribeOptions o = case v of
      MQTT311
        | subOptNoLocal o
            || subOptRetainAsPublished o
            || subOptRetainHandling o /= SendRetainedOnSubscribe ->
            throwError (UnsupportedInV311 "Subscription Options")
        | otherwise -> pure (qosToWord8 (subOptMaxQoS o))
      MQTT50 ->
        pure
          ( qosToWord8 (subOptMaxQoS o)
              .|. flag 0x04 (subOptNoLocal o)
              .|. flag 0x08 (subOptRetainAsPublished o)
              .|. (retainHandlingBits (subOptRetainHandling o) `shiftL` 4)
          )

encodeSubAck ::
  MonadError EncodeError m =>
  ProtocolVersion ->
  SubAck ->
  m [Encoding]
encodeSubAck v s = do
  pid <- putPacketId (ackPacketId s)
  props <- putProperties v "SUBACK Properties" (ackProperties s)
  pure [pid, props, mconcat (map (byteE . getReasonCode) (toList (ackReason s)))]

encodeUnsubscribe ::
  MonadError EncodeError m =>
  ProtocolVersion ->
  Unsubscribe ->
  m [Encoding]
encodeUnsubscribe v u = do
  pid <- putPacketId (unsubscribePacketId u)
  props <- putProperties v "UNSUBSCRIBE Properties" (unsubscribeProperties u)
  filters <- traverse (putSubscriptionFilter v) (toList (unsubscribeFilters u))
  pure (pid : props : filters)

encodeUnsubAck ::
  MonadError EncodeError m =>
  ProtocolVersion ->
  UnsubAck ->
  m [Encoding]
encodeUnsubAck v u = do
  pid <- putPacketId (ackPacketId u)
  props <- putProperties v "UNSUBACK Properties" (ackProperties u)
  case v of
    MQTT311 -> pure [pid]
    MQTT50 -> pure [pid, props, mconcat (map (byteE . getReasonCode) (toList (ackReason u)))]

encodeDisconnect :: MonadError EncodeError m => ProtocolVersion -> Disconnect -> m [Encoding]
encodeDisconnect v d = do
  props <- putProperties v "DISCONNECT Properties" (disconnectProperties d)
  case v of
    MQTT311 -> do
      requireSuccessV311 "DISCONNECT Reason Code" (disconnectReason d)
      pure []
    MQTT50 -> pure [byteE (getReasonCode (disconnectReason d)), props]

encodeAuth :: MonadError EncodeError m => ProtocolVersion -> Auth -> m [Encoding]
encodeAuth MQTT311 _ = throwError (UnsupportedInV311 "AUTH packet")
encodeAuth MQTT50 a = do
  props <- putProperties MQTT50 "AUTH Properties" (authProperties a)
  pure [byteE (getReasonCode (authReason a)), props]

flag :: Word8 -> Bool -> Word8
flag bit set = if set then bit else 0

retainHandlingBits :: RetainHandling -> Word8
retainHandlingBits SendRetainedOnSubscribe = 0
retainHandlingBits SendRetainedIfNew       = 1
retainHandlingBits DoNotSendRetained       = 2

putPacketId :: MonadError EncodeError m => PacketId -> m Encoding
putPacketId (PacketId 0) = throwError (EncodeViolation PacketIdentifierZero)
putPacketId (PacketId n) = pure (word16E n)

putTopicName :: MonadError EncodeError m => Text -> Topic -> m Encoding
putTopicName field name = do
  let t = renderTopicName name
  _ <- liftEither (first InvalidTopicName (mkTopicName t))
  putString field t

putSubscriptionFilter :: MonadError EncodeError m => ProtocolVersion -> SubscriptionFilter -> m Encoding
putSubscriptionFilter v sf = do
  case sf of
    PlainFilter filt -> do
      let f = renderTopicFilter filt
      _ <- liftEither (first InvalidTopicFilter (mkTopicFilter f))
      when (v == MQTT50 && sharePrefix `Text.isPrefixOf` f) (throwError (SharePrefixInPlainFilter f))
    SharedSubscription (SharedFilter g tf) -> do
      when (v == MQTT311) (throwError (UnsupportedInV311 "Shared Subscription"))
      _ <- liftEither (first InvalidTopicFilter (mkTopicFilter (renderTopicFilter tf)))
      _ <- liftEither (first InvalidSharedFilter (mkSharedFilter g tf))
      pure ()
  putString "Topic Filter" (renderSubscriptionFilter sf)

putProperties ::
  (MonadError EncodeError m, Properties r) => ProtocolVersion -> Text -> r -> m Encoding
putProperties = putPropertiesWith schema

putPropertiesWith ::
  MonadError EncodeError m => Schema r -> ProtocolVersion -> Text -> r -> m Encoding
putPropertiesWith s v name r = do
  fields <- liftEither (schemaEncode s r)
  case v of
    MQTT311
      | null fields -> pure mempty
      | otherwise -> throwError (UnsupportedInV311 name)
    MQTT50 -> encodeFields name fields

-- | The properties of a PUBLISH on the wire: the record, and the Topic Alias
-- that the packet keeps in its topic.
publishSchema :: Schema (TopicAlias, Publish.PublishProperties)
publishSchema =
  Schema
    { schemaFields = insertBefore PropUserProperty alias (map (focus snd (\p (a, _) -> (a, p))) (schemaFields schema))
    , schemaDefault = (NoTopicAlias, schemaDefault schema)
    , schemaRule = \_ _ -> Nothing
    }
  where
    alias :: PropertyField (TopicAlias, Publish.PublishProperties)
    alias = Defaulted topicAlias fst (\a (_, p) -> (a, p))

-- | A Response Topic is a topic name, so it must be valid (v5 MQTT-3.3.2-14).
checkResponseTopic :: MonadError EncodeError m => Maybe Topic -> m ()
checkResponseTopic = mapM_ check
  where
    check :: MonadError EncodeError n => Topic -> n ()
    check t = do
      _ <- liftEither (first InvalidResponseTopic (mkTopicName (renderTopicName t)))
      pure ()

checkMessageProperties ::
  MonadError EncodeError m =>
  PayloadCheck -> Text -> ByteString -> Bool -> m ()
checkMessageProperties check payloadName payload payloadFormat =
  when (check == CheckPayload && payloadFormat && not (ByteString.isValidUtf8 payload)) $
    throwError (PayloadNotUtf8 payloadName)

requireSuccessV311 :: MonadError EncodeError m => Text -> ReasonCode -> m ()
requireSuccessV311 field (ReasonCode rc) =
  unless (rc == 0) (throwError (UnsupportedInV311 field))

-- | The result of decoding one packet.
type DecodeResult = Parsed Packet

decodePacket :: ProtocolVersion -> ByteString -> DecodeResult
decodePacket v bs = case parsedWith (fixedHeader v) bs of
  NeedMore -> NeedMore
  DecodeFailed e -> DecodeFailed e
  Decoded (b0, n) rest
    | ByteString.length rest < n -> NeedMore
    | otherwise ->
        let (body, after) = ByteString.splitAt n rest
         in case parseWhole (decodeBody v b0) body of
              Left e    -> DecodeFailed e
              Right pkt -> Decoded pkt after

frameSize :: ByteString -> Maybe Int
frameSize bs = do
  (_, rest) <- ByteString.uncons bs
  case decodeVarInt rest of
    Decoded n after -> pure (1 + (ByteString.length rest - ByteString.length after) + n)
    _ -> Nothing

fixedHeader :: ProtocolVersion -> Parser (Word8, Int)
fixedHeader v = do
  b0 <- parseWord8
  liftEither (checkFlags v b0)
  n <- parseVarInt
  pure (b0, n)

checkFlags :: ProtocolVersion -> Word8 -> Either DecodeError ()
checkFlags v b0 = case packetType of
  0 -> throwError (MalformedPacket "reserved packet type 0")
  3
    | (flags `shiftR` 1) .&. 0x03 == 0x03 -> throwError (MalformedPacket "PUBLISH with QoS 3")
    | otherwise -> pure ()
  6 -> expect 0x02
  8 -> expect 0x02
  10 -> expect 0x02
  15 | v == MQTT311 -> throwError (MalformedPacket "reserved packet type 15")
  _ -> expect 0x00
  where
    packetType = b0 `shiftR` 4
    flags = b0 .&. 0x0F
    expect f
      | flags == f = pure ()
      | otherwise = throwError (MalformedPacket "invalid fixed header flags")

decodeBody :: ProtocolVersion -> Word8 -> Parser Packet
decodeBody v b0 = case b0 `shiftR` 4 of
  1  -> ConnectPacket <$> decodeConnect v
  2  -> ConnAckPacket <$> decodeConnAck v
  3  -> PublishPacket <$> decodePublish v b0
  4  -> PubAckPacket <$> decodeAck v
  5  -> PubRecPacket <$> decodeAck v
  6  -> PubRelPacket <$> decodeAck v
  7  -> PubCompPacket <$> decodeAck v
  8  -> SubscribePacket <$> decodeSubscribe v
  9  -> SubAckPacket <$> decodeSubAck v
  10 -> UnsubscribePacket <$> decodeUnsubscribe v
  11 -> UnsubAckPacket <$> decodeUnsubAck v
  12 -> PingReqPacket <$ expectEmpty "PINGREQ"
  13 -> PingRespPacket <$ expectEmpty "PINGRESP"
  14 -> DisconnectPacket <$> decodeDisconnect v
  15 -> AuthPacket <$> decodeAuth
  _  -> failWith (MalformedPacket "reserved packet type")

decodeConnect :: ProtocolVersion -> Parser Connect
decodeConnect v = do
  name <- readString "Protocol Name"
  unless (name == "MQTT") (failWith (ProtocolViolation ProtocolNameNotMqtt))
  level <- readByte
  unless (level == protocolLevel v) (failWith (ProtocolViolation UnexpectedProtocolLevel))
  flags <- readByte
  when (testBit flags 0) (failWith (MalformedPacket "CONNECT reserved flag is set"))
  let userFlag = testBit flags 7
      passFlag = testBit flags 6
      willRetain = testBit flags 5
      willFlag = testBit flags 2
  willQoS <- maybe (failWith (MalformedPacket "Will QoS 3")) pure (word8ToQoS ((flags `shiftR` 3) .&. 0x03))
  when (not willFlag && (willQoS /= AtMostOnce || willRetain)) $
    failWith (MalformedPacket "Will QoS or Will Retain set without a Will")
  when (v == MQTT311 && passFlag && not userFlag) $
    failWith (MalformedPacket "Password Flag set without User Name Flag")
  keepAlive <- readWord16
  connectProps <- readProperties v
  cidText <- readString "Client Identifier"
  cid <- liftEither (first (const (MalformedPacket "invalid Client Identifier")) (mkClientId cidText))
  will <-
    if willFlag
      then do
        willProps <- readProperties v
        topic <- readTopicName "Will Topic"
        payload <- readBinary "Will Payload"
        pure
          ( Just
              Message
                { messageTopic = topic,
                  messagePayload = Payload payload,
                  messageQoS = willQoS,
                  messageRetain = willRetain,
                  messageProperties = willProps
                }
          )
      else pure Nothing
  user <- if userFlag then Just <$> readString "User Name" else pure Nothing
  pass <- if passFlag then Just <$> readBinary "Password" else pure Nothing
  pure
    Connect
      { connectVersion = v,
        connectCleanStart = testBit flags 1,
        connectKeepAlive = KeepAlive keepAlive,
        connectClientId = cid,
        connectWill = will,
        connectUserName = user,
        connectPassword = pass,
        connectProperties = connectProps
      }

decodeConnAck :: ProtocolVersion -> Parser ConnAck
decodeConnAck v = do
  flags <- readByte
  when (flags .&. 0xFE /= 0) (failWith (MalformedPacket "CONNACK reserved flags are set"))
  code <- readByte
  connAckProps <- readProperties v
  pure
    ConnAck
      { connAckSessionPresent = testBit flags 0,
        connAckResult = case v of
          MQTT311 -> ConnAckV311 (ConnectReturnCode code)
          MQTT50  -> ConnAckV50 (ReasonCode code),
        connAckProperties = connAckProps
      }

decodePublish :: ProtocolVersion -> Word8 -> Parser Publish
decodePublish v b0 = do
  qos <- maybe (failWith (MalformedPacket "PUBLISH with QoS 3")) pure (word8ToQoS ((b0 `shiftR` 1) .&. 0x03))
  let dup = testBit b0 3 && qos /= AtMostOnce
      retain = testBit b0 0
  topicText <- readString "Topic Name"
  pid <- if qos == AtMostOnce then pure Nothing else Just <$> readPacketId
  (alias, publishProps) <- readPropertiesWith publishSchema v
  topic <- publishTopic topicText (alias <$ guard (alias /= NoTopicAlias))
  payload <- readRest
  pure
    Publish
      { publishDup = dup,
        publishPacketId = pid,
        publishMessage =
          Message
            { messageTopic = topic,
              messagePayload = Payload payload,
              messageQoS = qos,
              messageRetain = retain,
              messageProperties = publishProps
            }
      }
  where
    publishTopic t alias
      | v == MQTT50 && Text.null t = case alias of
          Just a  -> pure (AliasOnly a)
          Nothing -> failWith (ProtocolViolation EmptyTopicNameWithoutAlias)
      | otherwise = do
          name <- toTopicName "Topic Name" t
          pure (maybe (Named name) (NamedWithAlias name) alias)

decodeAck :: ProtocolVersion -> Parser Ack
decodeAck v = do
  pid <- readPacketId
  (reason, ackProps) <- case v of
    MQTT311 -> (ReasonCode 0,) <$> readProperties v
    MQTT50  -> reasonAndProperties
  pure SomeAck {ackPacketId = pid, ackReason = reason, ackProperties = ackProps}

decodeSubscribe :: ProtocolVersion -> Parser Subscribe
decodeSubscribe v = do
  pid <- readPacketId
  subProps <- readProperties v
  subs <- readNonEmpty SubscribeNoPayload $ do
    filt <- readSubscriptionFilter v
    opts <- readByte >>= subscribeOptions
    when (isShared filt && subOptNoLocal opts) (failWith (ProtocolViolation SharedSubscriptionWithNoLocal))
    pure (Subscription filt opts)
  pure
    Subscribe
      { subscribePacketId = pid,
        subscribeProperties = subProps,
        subscribeSubscriptions = subs
      }
  where
    subscribeOptions o = case v of
      MQTT311 -> do
        when (o .&. 0xFC /= 0) (failWith (MalformedPacket "reserved subscription option bits set"))
        qos <- optionQoS (MalformedPacket "subscription QoS 3") o
        pure (SubscribeOptions qos False False SendRetainedOnSubscribe)
      MQTT50 -> do
        when (o .&. 0xC0 /= 0) (failWith (MalformedPacket "reserved subscription option bits set"))
        qos <- optionQoS (ProtocolViolation SubscriptionMaximumQoS3) o
        rh <- case (o `shiftR` 4) .&. 0x03 of
          0 -> pure SendRetainedOnSubscribe
          1 -> pure SendRetainedIfNew
          2 -> pure DoNotSendRetained
          _ -> failWith (ProtocolViolation RetainHandling3)
        pure (SubscribeOptions qos (testBit o 2) (testBit o 3) rh)
    optionQoS err o = maybe (failWith err) pure (word8ToQoS (o .&. 0x03))

decodeSubAck :: ProtocolVersion -> Parser SubAck
decodeSubAck v = do
  pid <- readPacketId
  ackProps <- readProperties v
  reasons <- readNonEmpty SubAckNoPayload (ReasonCode <$> readByte)
  pure
    SomeAck
      { ackPacketId = pid,
        ackProperties = ackProps,
        ackReason = reasons
      }

decodeUnsubscribe :: ProtocolVersion -> Parser Unsubscribe
decodeUnsubscribe v = do
  pid <- readPacketId
  unsubProps <- readProperties v
  filters <- readNonEmpty UnsubscribeNoPayload (readSubscriptionFilter v)
  pure
    Unsubscribe
      { unsubscribePacketId = pid,
        unsubscribeProperties = unsubProps,
        unsubscribeFilters = filters
      }

decodeUnsubAck :: ProtocolVersion -> Parser UnsubAck
decodeUnsubAck v = do
  pid <- readPacketId
  ackProps <- readProperties v
  reasons <- case v of
    MQTT311 -> (ReasonCode 0 :| []) <$ expectEmpty "UNSUBACK"
    MQTT50  -> readNonEmpty UnsubAckNoPayload (ReasonCode <$> readByte)
  pure
    SomeAck
      { ackPacketId = pid,
        ackProperties = ackProps,
        ackReason = reasons
      }

decodeDisconnect :: ProtocolVersion -> Parser Disconnect
decodeDisconnect v = do
  (reason, disconnectProps) <- case v of
    MQTT311 -> (ReasonCode 0,) <$> readProperties v <* expectEmpty "DISCONNECT"
    MQTT50  -> reasonAndProperties
  pure Disconnect {disconnectReason = reason, disconnectProperties = disconnectProps}

decodeAuth :: Parser Auth
decodeAuth = do
  (reason, authProps) <- reasonAndProperties
  pure Auth {authReason = reason, authProperties = authProps}

failWith :: DecodeError -> Parser a
failWith = throwE

labelled :: Text -> Parser a -> Parser a
labelled field p = ExceptT (runExceptT p AP.<?> Text.unpack field)

readRest :: Parser ByteString
readRest = copyByteString <$!> lift AP.takeByteString

atEnd :: Parser Bool
atEnd = lift AP.atEnd

expectEmpty :: Text -> Parser ()
expectEmpty name = do
  done <- atEnd
  unless done (failWith (MalformedPacket (name <> " has an unexpected body")))

readByte :: Parser Word8
readByte = labelled "byte field" parseWord8

readWord16 :: Parser Word16
readWord16 = labelled "two-byte field" parseWord16

readString :: Text -> Parser Text
readString field = labelled field parseString

readBinary :: Text -> Parser ByteString
readBinary field = labelled field (copyByteString <$!> parseBinary)

readPacketId :: Parser PacketId
readPacketId = do
  n <- readWord16
  maybe (failWith (ProtocolViolation PacketIdentifierZero)) pure (word16ToPacketId n)

readProperties :: Properties r => ProtocolVersion -> Parser r
readProperties = readPropertiesWith schema

readPropertiesWith :: Schema r -> ProtocolVersion -> Parser r
readPropertiesWith s MQTT311 = pure (schemaDefault s)
readPropertiesWith s MQTT50  = labelled "Property Length" (schemaParser s)

reasonAndProperties :: Properties r => Parser (ReasonCode, r)
reasonAndProperties = do
  done <- atEnd
  if done
    then pure (ReasonCode 0, schemaDefault schema)
    else do
      reason <- ReasonCode <$> readByte
      end <- atEnd
      props <- if end then pure (schemaDefault schema) else readProperties MQTT50
      pure (reason, props)

readTopicName :: Text -> Parser Topic
readTopicName field = readString field >>= toTopicName field

toTopicName :: Text -> Text -> Parser Topic
toTopicName field t =
  liftEither (first (const (MalformedPacket ("invalid " <> field))) (mkTopicName t))

readNonEmpty :: ProtocolError -> Parser a -> Parser (NonEmpty a)
readNonEmpty noPayload p = do
  done <- atEnd
  when done (failWith (ProtocolViolation noPayload))
  x <- p
  xs <- go
  pure (x :| xs)
  where
    go = do
      done <- atEnd
      if done then pure [] else (:) <$> p <*> go

readSubscriptionFilter :: ProtocolVersion -> Parser SubscriptionFilter
readSubscriptionFilter v = do
  t <- readString "Topic Filter"
  case v of
    MQTT50 -> liftEither (first (const (MalformedPacket "invalid Topic Filter")) (parseSubscriptionFilter t))
    MQTT311 -> PlainFilter <$> toFilter t
  where
    toFilter f = liftEither (first (const (MalformedPacket "invalid Topic Filter")) (mkTopicFilter f))
