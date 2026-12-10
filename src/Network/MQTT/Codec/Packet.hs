{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Codec.Packet
  (
    encodePacket,
    encodedLength,
    encodeFrame,
    decodePacket,
    frameSize
  )
where

import Control.Monad (unless, when)
import Control.Monad.Except (MonadError (..), liftEither)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Except (ExceptT (..), runExceptT, throwE)

import Data.Attoparsec.ByteString qualified as AP
import Data.Bifunctor (first)
import Data.Bits (shiftL, shiftR, testBit, (.&.), (.|.))
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Foldable (toList)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (fromMaybe, isJust, isNothing, maybeToList)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16, Word8)

import Network.MQTT.Codec.Error
  ( DecodeError (..),
    DecodeResult,
    EncodeError (..),
    malformed,
    protocolError
  )
import Network.MQTT.Codec.Primitive
  ( Parsed (..),
    Parser,
    decodeVarInt,
    encodeBinary,
    encodeString,
    encodeVarInt,
    encodeWord16,
    parseBinary,
    parseString,
    parseVarInt,
    parseWhole,
    parseWord16,
    parseWord8,
    parsedWith
  )
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Codec.Property
  ( Entry,
    Field,
    PropertyContext (..),
    ackFields,
    ackFromEntries,
    authFields,
    authFromEntries,
    connAckFields,
    connAckFromEntries,
    connectFields,
    connectFromEntries,
    disconnectFields,
    disconnectFromEntries,
    encodeFields,
    parseEntries,
    publishFields,
    publishFromEntries,
    topicAliasFromEntries,
    subscribeFields,
    subscribeFromEntries,
    unsubscribeFields,
    unsubscribeFromEntries,
    willFields,
    willFromEntries
  )
import Network.MQTT.Core
  ( ClientId (..),
    PacketId (..),
    ProtocolVersion (..),
    QoS (..),
    mkClientId,
    protocolLevel,
    qosToWord8,
    word16ToPacketId,
    word8ToQoS
  )
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (Ack, SomeAck (..), SubAck, UnsubAck)
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckResult (..), ConnectReturnCode (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Publish (Publish (..), PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..))
import Network.MQTT.Property (KeepAlive (..), SubscriptionIdentifier (..), TopicAlias (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription
  ( RetainHandling (..),
    SharedFilter (..),
    SubscribeOptions (..),
    Subscription (..),
    SubscriptionFilter (..),
    isShared,
    mkSharedFilter,
    mkTopicFilter,
    parseSubscriptionFilter,
    renderSubscriptionFilter,
    sharePrefix
  )
import Network.MQTT.Topic (TopicName (..), TopicNameError (..), mkTopicName, renderTopicFilter, renderTopicName)
import Data.Text.Foreign (lengthWord8)

encodePacket :: ProtocolVersion -> Packet -> Either EncodeError ByteString
encodePacket v pkt = ByteString.concat <$> encodeFrame v pkt

-- | The encoded length of a packet, checked as 'encodePacket' checks it, but
-- without building the bytes.
encodedLength :: ProtocolVersion -> Packet -> Either EncodeError Int
encodedLength v pkt = sum . map ByteString.length <$> encodeFrame v pkt

-- | The packet in pieces: the fixed header byte, the Remaining Length, then
-- the body.
encodeFrame :: MonadError EncodeError m => ProtocolVersion -> Packet -> m [ByteString]
encodeFrame v pkt = do
  (header, chunks) <- encodeBody v pkt
  len <- remainingLength (sum (map ByteString.length chunks))
  pure (ByteString.singleton header : len : chunks)

remainingLength :: MonadError EncodeError m => Int -> m ByteString
remainingLength n = maybe (throwError (RemainingLengthTooLarge n)) pure (encodeVarInt n)

encodeBody :: MonadError EncodeError m => ProtocolVersion -> Packet -> m (Word8, [ByteString])
encodeBody v pkt = case pkt of
  ConnectPacket c -> (0x10,) <$> encodeConnect v c
  ConnAckPacket c -> (0x20,) <$> encodeConnAck v c
  PublishPacket p -> encodePublish v p
  PubAckPacket a -> (0x40,) <$> encodeAck v "PUBACK" a
  PubRecPacket a -> (0x50,) <$> encodeAck v "PUBREC" a
  PubRelPacket a -> (0x62,) <$> encodeAck v "PUBREL" a
  PubCompPacket a -> (0x70,) <$> encodeAck v "PUBCOMP" a
  SubscribePacket s -> (0x82,) <$> encodeSubscribe v s
  SubAckPacket s -> (0x90,) <$> encodeSubAck v s
  UnsubscribePacket u -> (0xA2,) <$> encodeUnsubscribe v u
  UnsubAckPacket u -> (0xB0,) <$> encodeUnsubAck v u
  PingReqPacket -> pure (0xC0, [])
  PingRespPacket -> pure (0xD0, [])
  DisconnectPacket d -> (0xE0,) <$> encodeDisconnect v d
  AuthPacket a -> (0xF0,) <$> encodeAuth v a

encodeConnect :: MonadError EncodeError m => ProtocolVersion -> Connect -> m [ByteString]
encodeConnect v c = do
  when (connectVersion c /= v) (throwError (VersionMismatch "CONNECT protocol version"))
  when (v == MQTT311 && isJust (connectPassword c) && isNothing (connectUserName c)) $
    throwError (UnsupportedInV311 "Password without User Name")
  when (Text.null (Connect.propAuthenticationMethod properties) && not (ByteString.null (Connect.propAuthenticationData properties))) $
    throwError AuthenticationDataWithoutMethod
  name <- putString "Protocol Name" "MQTT"
  props <- putProperties v "CONNECT Properties" (connectFields properties)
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
        ByteString.singleton (protocolLevel v),
        ByteString.singleton flags,
        encodeWord16 (getKeepAlive (connectKeepAlive c)),
        props,
        cid'
      ]
        ++ fromMaybe [] will
        ++ maybeToList user
        ++ maybeToList pass
    )
  where
    properties = connectProperties c

    encodeWill m = do
      let wire = messageProperties m
      wprops <- putProperties v "Will Properties" (willFields wire)
      checkResponseTopic (Connect.propResponseTopic wire)
      checkMessageProperties
        "Will Payload"
        (getPayload (messagePayload m))
        (Connect.propPayloadFormatIndicator wire)
      topic <- putTopicName "Will Topic" (messageTopic m)
      payload <- putBinary "Will Payload" (getPayload (messagePayload m))
      pure [wprops, topic, payload]

encodeConnAck :: MonadError EncodeError m => ProtocolVersion -> ConnAck -> m [ByteString]
encodeConnAck v c = do
  code <- case (v, connAckResult c) of
    (MQTT311, ConnAckV311 rc) -> pure (getConnectReturnCode rc)
    (MQTT50, ConnAckV50 (ReasonCode rc)) -> pure rc
    _ -> throwError (VersionMismatch "CONNACK result")
  let properties = connAckProperties c
  when (Text.null (ConnAck.propAuthenticationMethod properties) && not (ByteString.null (ConnAck.propAuthenticationData properties))) $
    throwError AuthenticationDataWithoutMethod
  props <- putProperties v "CONNACK Properties" (connAckFields properties)
  pure
    [ ByteString.singleton (flag 0x01 (connAckSessionPresent c)),
      ByteString.singleton code,
      props
    ]

encodePublish :: MonadError EncodeError m => ProtocolVersion -> Publish -> m (Word8, [ByteString])
encodePublish v p = do
  pid <- case (qos, publishPacketId p) of
    (AtMostOnce, Nothing) -> pure []
    (AtMostOnce, Just _) -> throwError PacketIdQoSMismatch
    (_, Nothing) -> throwError PacketIdQoSMismatch
    (_, Just i) -> pure <$> putPacketId i
  when (qos == AtMostOnce && publishDup p) (throwError DupWithQoS0)
  when (any ((== 0) . getSubscriptionIdentifier) (Publish.propSubscriptionIdentifiers props0)) $
    throwError (InvalidProperties "PUBLISH Properties")
  topic <- encodeTopic
  props <- putProperties v "PUBLISH Properties" (publishFields (aliasOf (messageTopic m)) props0)
  checkResponseTopic (Publish.propResponseTopic props0)
  checkMessageProperties
    "Payload"
    (getPayload (messagePayload m))
    (Publish.propPayloadFormatIndicator props0)
  let header =
        0x30
          .|. flag 0x08 (publishDup p)
          .|. (qosToWord8 qos `shiftL` 1)
          .|. flag 0x01 (messageRetain m)
  pure (header, topic : pid ++ [props, getPayload (messagePayload m)])
  where
    m = publishMessage p
    qos = messageQoS m
    props0 = messageProperties m
    encodeTopic = case messageTopic m of
      Named name -> putTopicName "Topic Name" name
      NamedWithAlias name _ -> putTopicName "Topic Name" name
      AliasOnly _
        | v == MQTT50 -> putString "Topic Name" Text.empty
        | otherwise -> throwError (InvalidTopicName TopicNameEmpty)

    aliasOf :: PublishTopic -> Maybe TopicAlias
    aliasOf (Named _) = Nothing
    aliasOf (NamedWithAlias _ alias) = Just alias
    aliasOf (AliasOnly alias) = Just alias

encodeAck :: MonadError EncodeError m => ProtocolVersion -> Text -> Ack -> m [ByteString]
encodeAck v name a = do
  pid <- putPacketId (ackPacketId a)
  props <- putProperties v (name <> " Properties") (ackFields (ackProperties a))
  case v of
    MQTT311 -> do
      requireSuccessV311 (name <> " Reason Code") (ackReason a)
      pure [pid]
    MQTT50 -> pure [pid, ByteString.singleton (getReasonCode (ackReason a)), props]

encodeSubscribe :: MonadError EncodeError m => ProtocolVersion -> Subscribe -> m [ByteString]
encodeSubscribe v s = do
  pid <- putPacketId (subscribePacketId s)
  props <- putProperties v name (subscribeFields (subscribeProperties s))
  entries <- traverse entry (toList (subscribeSubscriptions s))
  pure (pid : props : concat entries)
  where
    name = "SUBSCRIBE Properties"
    entry sub = do
      filt <- putSubscriptionFilter v (subscriptionFilter sub)
      opts <- subscribeOptions (subscriptionOptions sub)
      when
        (v == MQTT50 && isShared (subscriptionFilter sub) && subOptNoLocal (subscriptionOptions sub))
        (throwError NoLocalOnSharedSubscription)
      pure [filt, ByteString.singleton opts]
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
  m [ByteString]
encodeSubAck v s = do
  pid <- putPacketId (ackPacketId s)
  props <- putProperties v "SUBACK Properties" (ackFields (ackProperties s))
  pure [pid, props, ByteString.pack (map getReasonCode (toList (ackReason s)))]

encodeUnsubscribe ::
  MonadError EncodeError m =>
  ProtocolVersion ->
  Unsubscribe ->
  m [ByteString]
encodeUnsubscribe v u = do
  pid <- putPacketId (unsubscribePacketId u)
  props <- putProperties v "UNSUBSCRIBE Properties" (unsubscribeFields (unsubscribeProperties u))
  filters <- traverse (putSubscriptionFilter v) (toList (unsubscribeFilters u))
  pure (pid : props : filters)

encodeUnsubAck ::
  MonadError EncodeError m =>
  ProtocolVersion ->
  UnsubAck ->
  m [ByteString]
encodeUnsubAck v u = do
  pid <- putPacketId (ackPacketId u)
  props <- putProperties v "UNSUBACK Properties" (ackFields (ackProperties u))
  case v of
    MQTT311 -> pure [pid]
    MQTT50 -> pure [pid, props, ByteString.pack (map getReasonCode (toList (ackReason u)))]

encodeDisconnect :: MonadError EncodeError m => ProtocolVersion -> Disconnect -> m [ByteString]
encodeDisconnect v d = do
  props <- putProperties v "DISCONNECT Properties" (disconnectFields (disconnectProperties d))
  case v of
    MQTT311 -> do
      requireSuccessV311 "DISCONNECT Reason Code" (disconnectReason d)
      pure []
    MQTT50 -> pure [ByteString.singleton (getReasonCode (disconnectReason d)), props]

encodeAuth :: MonadError EncodeError m => ProtocolVersion -> Auth -> m [ByteString]
encodeAuth MQTT311 _ = throwError (UnsupportedInV311 "AUTH packet")
encodeAuth MQTT50 a = do
  let properties = authProperties a
  when (Text.null (Auth.propAuthenticationMethod properties) && not (ByteString.null (Auth.propAuthenticationData properties))) $
    throwError AuthenticationDataWithoutMethod
  props <- putProperties MQTT50 "AUTH Properties" (authFields (authProperties a))
  pure [ByteString.singleton (getReasonCode (authReason a)), props]

flag :: Word8 -> Bool -> Word8
flag bit set = if set then bit else 0

retainHandlingBits :: RetainHandling -> Word8
retainHandlingBits SendRetainedOnSubscribe = 0
retainHandlingBits SendRetainedIfNew = 1
retainHandlingBits DoNotSendRetained = 2

putString :: MonadError EncodeError m => Text -> Text -> m ByteString
putString field t = case encodeString t of
  Just b -> pure b
  Nothing
    | Text.any (== '\0') t -> throwError (StringContainsNull field)
    | otherwise -> throwError (StringTooLong field (lengthWord8 t))

putBinary :: MonadError EncodeError m => Text -> ByteString -> m ByteString
putBinary field b =
  maybe (throwError (BinaryTooLong field (ByteString.length b))) pure (encodeBinary b)

putPacketId :: MonadError EncodeError m => PacketId -> m ByteString
putPacketId (PacketId 0) = throwError PacketIdZero
putPacketId (PacketId n) = pure (encodeWord16 n)

putTopicName :: MonadError EncodeError m => Text -> TopicName -> m ByteString
putTopicName field name = do
  let t = renderTopicName name
  _ <- liftEither (first InvalidTopicName (mkTopicName t))
  putString field t

putSubscriptionFilter :: MonadError EncodeError m => ProtocolVersion -> SubscriptionFilter -> m ByteString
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
  MonadError EncodeError m => ProtocolVersion -> Text -> [Field] -> m ByteString
putProperties MQTT311 name fields
  | null fields = pure ByteString.empty
  | otherwise = throwError (PropertiesInV311 name)
putProperties MQTT50 name fields =
  maybe (throwError (InvalidProperties name)) pure (encodeFields fields)

-- | A Response Topic is a topic name, so it must be valid (v5 MQTT-3.3.2-14).
checkResponseTopic :: MonadError EncodeError m => Maybe TopicName -> m ()
checkResponseTopic = mapM_ check
  where
    check :: MonadError EncodeError n => TopicName -> n ()
    check t = do
      _ <- liftEither (first InvalidResponseTopic (mkTopicName (renderTopicName t)))
      pure ()

checkMessageProperties ::
  MonadError EncodeError m =>
  Text -> ByteString -> Bool -> m ()
checkMessageProperties payloadName payload payloadFormat =
  when (payloadFormat && not (ByteString.isValidUtf8 payload)) (throwError (PayloadNotUtf8 payloadName))

requireSuccessV311 :: MonadError EncodeError m => Text -> ReasonCode -> m ()
requireSuccessV311 field (ReasonCode rc) =
  unless (rc == 0) (throwError (UnsupportedInV311 field))

decodePacket :: ProtocolVersion -> ByteString -> DecodeResult
decodePacket v bs = case parsedWith (fixedHeader v) bs of
  NeedMore -> NeedMore
  DecodeFailed e -> DecodeFailed e
  Decoded (b0, n) rest
    | ByteString.length rest < n -> NeedMore
    | otherwise ->
        let (body, after) = ByteString.splitAt n rest
         in case parseWhole (decodeBody v b0) body of
              Left e -> DecodeFailed e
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
  0 -> throwError (malformed "reserved packet type 0")
  3
    | (flags `shiftR` 1) .&. 0x03 == 0x03 -> throwError (malformed "PUBLISH with QoS 3")
    | otherwise -> pure ()
  6 -> expect 0x02
  8 -> expect 0x02
  10 -> expect 0x02
  15 | v == MQTT311 -> throwError (malformed "reserved packet type 15")
  _ -> expect 0x00
  where
    packetType = b0 `shiftR` 4
    flags = b0 .&. 0x0F
    expect f
      | flags == f = pure ()
      | otherwise = throwError (malformed "invalid fixed header flags")

decodeBody :: ProtocolVersion -> Word8 -> Parser Packet
decodeBody v b0 = case b0 `shiftR` 4 of
  1 -> ConnectPacket <$> decodeConnect v
  2 -> ConnAckPacket <$> decodeConnAck v
  3 -> PublishPacket <$> decodePublish v b0
  4 -> PubAckPacket <$> decodeAck v
  5 -> PubRecPacket <$> decodeAck v
  6 -> PubRelPacket <$> decodeAck v
  7 -> PubCompPacket <$> decodeAck v
  8 -> SubscribePacket <$> decodeSubscribe v
  9 -> SubAckPacket <$> decodeSubAck v
  10 -> UnsubscribePacket <$> decodeUnsubscribe v
  11 -> UnsubAckPacket <$> decodeUnsubAck v
  12 -> PingReqPacket <$ expectEmpty "PINGREQ"
  13 -> PingRespPacket <$ expectEmpty "PINGRESP"
  14 -> DisconnectPacket <$> decodeDisconnect v
  15 -> AuthPacket <$> decodeAuth
  _ -> failWith (malformed "reserved packet type")

decodeConnect :: ProtocolVersion -> Parser Connect
decodeConnect v = do
  name <- readString "Protocol Name"
  unless (name == "MQTT") (failWith (protocolError ProtocolNameNotMqtt))
  level <- readByte
  unless (level == protocolLevel v) (failWith (protocolError UnexpectedProtocolLevel))
  flags <- readByte
  when (testBit flags 0) (failWith (malformed "CONNECT reserved flag is set"))
  let userFlag = testBit flags 7
      passFlag = testBit flags 6
      willRetain = testBit flags 5
      willFlag = testBit flags 2
  willQoS <- maybe (failWith (malformed "Will QoS 3")) pure (word8ToQoS ((flags `shiftR` 3) .&. 0x03))
  when (not willFlag && (willQoS /= AtMostOnce || willRetain)) $
    failWith (malformed "Will QoS or Will Retain set without a Will")
  when (v == MQTT311 && passFlag && not userFlag) $
    failWith (malformed "Password Flag set without User Name Flag")
  keepAlive <- readWord16
  props <- readProperties v ForConnect
  connectProps <- liftEither (connectFromEntries props)
  cidText <- readString "Client Identifier"
  cid <- liftEither (first (const (malformed "invalid Client Identifier")) (mkClientId cidText))
  will <-
    if willFlag
      then do
        wprops <- readProperties v ForWill
        willProps <- liftEither (willFromEntries wprops)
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
  when (flags .&. 0xFE /= 0) (failWith (malformed "CONNACK reserved flags are set"))
  code <- readByte
  props <- readProperties v ForConnack
  connAckProps <- liftEither (connAckFromEntries props)
  pure
    ConnAck
      { connAckSessionPresent = testBit flags 0,
        connAckResult = case v of
          MQTT311 -> ConnAckV311 (ConnectReturnCode code)
          MQTT50 -> ConnAckV50 (ReasonCode code),
        connAckProperties = connAckProps
      }

decodePublish :: ProtocolVersion -> Word8 -> Parser Publish
decodePublish v b0 = do
  qos <- maybe (failWith (malformed "PUBLISH with QoS 3")) pure (word8ToQoS ((b0 `shiftR` 1) .&. 0x03))
  let dup = testBit b0 3 && qos /= AtMostOnce
      retain = testBit b0 0
  topicText <- readString "Topic Name"
  pid <- if qos == AtMostOnce then pure Nothing else Just <$> readPacketId
  props <- readProperties v ForPublish
  publishProps <- liftEither (publishFromEntries props)
  alias <- liftEither (topicAliasFromEntries props)
  topic <- publishTopic topicText alias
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
          Just a -> pure (AliasOnly a)
          Nothing -> failWith (protocolError EmptyTopicNameWithoutAlias)
      | otherwise = do
          name <- toTopicName "Topic Name" t
          pure (maybe (Named name) (NamedWithAlias name) alias)

decodeAck :: ProtocolVersion -> Parser Ack
decodeAck v = do
  pid <- readPacketId
  (reason, props) <- case v of
    MQTT311 -> pure (ReasonCode 0, [])
    MQTT50 -> reasonAndProperties ForAck
  ackProps <- liftEither (ackFromEntries props)
  pure SomeAck {ackPacketId = pid, ackReason = reason, ackProperties = ackProps}

decodeSubscribe :: ProtocolVersion -> Parser Subscribe
decodeSubscribe v = do
  pid <- readPacketId
  props <- readProperties v ForSubscribe
  subProps <- liftEither (subscribeFromEntries props)
  subs <- readNonEmpty SubscribeNoPayload $ do
    filt <- readSubscriptionFilter v
    opts <- readByte >>= subscribeOptions
    when (isShared filt && subOptNoLocal opts) (failWith (protocolError SharedSubscriptionWithNoLocal))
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
        when (o .&. 0xFC /= 0) (failWith (malformed "reserved subscription option bits set"))
        qos <- optionQoS (malformed "subscription QoS 3") o
        pure (SubscribeOptions qos False False SendRetainedOnSubscribe)
      MQTT50 -> do
        when (o .&. 0xC0 /= 0) (failWith (malformed "reserved subscription option bits set"))
        qos <- optionQoS (protocolError SubscriptionMaximumQoS3) o
        rh <- case (o `shiftR` 4) .&. 0x03 of
          0 -> pure SendRetainedOnSubscribe
          1 -> pure SendRetainedIfNew
          2 -> pure DoNotSendRetained
          _ -> failWith (protocolError RetainHandling3)
        pure (SubscribeOptions qos (testBit o 2) (testBit o 3) rh)
    optionQoS err o = maybe (failWith err) pure (word8ToQoS (o .&. 0x03))

decodeSubAck :: ProtocolVersion -> Parser SubAck
decodeSubAck v = do
  pid <- readPacketId
  props <- readProperties v ForAck
  ackProps <- liftEither (ackFromEntries props)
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
  props <- readProperties v ForUnsubscribe
  unsubProps <- liftEither (unsubscribeFromEntries props)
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
  props <- readProperties v ForAck
  ackProps <- liftEither (ackFromEntries props)
  reasons <- case v of
    MQTT311 -> (ReasonCode 0 :| []) <$ expectEmpty "UNSUBACK"
    MQTT50 -> readNonEmpty UnsubAckNoPayload (ReasonCode <$> readByte)
  pure
    SomeAck
      { ackPacketId = pid,
        ackProperties = ackProps,
        ackReason = reasons
      }

decodeDisconnect :: ProtocolVersion -> Parser Disconnect
decodeDisconnect v = do
  (reason, props) <- case v of
    MQTT311 -> (ReasonCode 0, []) <$ expectEmpty "DISCONNECT"
    MQTT50 -> reasonAndProperties ForDisconnect
  disconnectProps <- liftEither (disconnectFromEntries props)
  pure Disconnect {disconnectReason = reason, disconnectProperties = disconnectProps}

decodeAuth :: Parser Auth
decodeAuth = do
  (reason, props) <- reasonAndProperties ForAuth
  authProps <- liftEither (authFromEntries props)
  pure Auth {authReason = reason, authProperties = authProps}

failWith :: DecodeError -> Parser a
failWith = throwE

labelled :: Text -> Parser a -> Parser a
labelled field p = ExceptT (runExceptT p AP.<?> Text.unpack field)

readRest :: Parser ByteString
readRest = lift AP.takeByteString

atEnd :: Parser Bool
atEnd = lift AP.atEnd

expectEmpty :: Text -> Parser ()
expectEmpty name = do
  done <- atEnd
  unless done (failWith (malformed (name <> " has an unexpected body")))

readByte :: Parser Word8
readByte = labelled "byte field" parseWord8

readWord16 :: Parser Word16
readWord16 = labelled "two-byte field" parseWord16

readString :: Text -> Parser Text
readString field = labelled field parseString

readBinary :: Text -> Parser ByteString
readBinary field = labelled field parseBinary

readPacketId :: Parser PacketId
readPacketId = do
  n <- readWord16
  maybe (failWith (protocolError PacketIdentifierZero)) pure (word16ToPacketId n)

readProperties :: ProtocolVersion -> PropertyContext -> Parser [Entry]
readProperties MQTT311 _ = pure []
readProperties MQTT50 ctx = labelled "Property Length" (parseEntries ctx)

reasonAndProperties :: PropertyContext -> Parser (ReasonCode, [Entry])
reasonAndProperties ctx = do
  done <- atEnd
  if done
    then pure (ReasonCode 0, [])
    else do
      reason <- ReasonCode <$> readByte
      end <- atEnd
      props <- if end then pure [] else readProperties MQTT50 ctx
      pure (reason, props)

readTopicName :: Text -> Parser TopicName
readTopicName field = readString field >>= toTopicName field

toTopicName :: Text -> Text -> Parser TopicName
toTopicName field t =
  liftEither (first (const (malformed ("invalid " <> field))) (mkTopicName t))

readNonEmpty :: ProtocolError -> Parser a -> Parser (NonEmpty a)
readNonEmpty noPayload p = do
  done <- atEnd
  when done (failWith (protocolError noPayload))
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
    MQTT50 -> liftEither (first (const (malformed "invalid Topic Filter")) (parseSubscriptionFilter t))
    MQTT311 -> PlainFilter <$> toFilter t
  where
    toFilter f = liftEither (first (const (malformed "invalid Topic Filter")) (mkTopicFilter f))
