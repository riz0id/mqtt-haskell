{-# LANGUAGE OverloadedStrings #-}

-- | Control packet codec for MQTT 3.1.1 and MQTT 5.0 (v3 §2 and §3; v5 §2 and
-- §3).
--
-- The encoder always writes the full form of a packet, with every field, and
-- in MQTT 5.0 the reason code and property set. It checks each value before it
-- writes it, so a packet built with the raw constructors cannot put invalid
-- bytes on the wire.
--
-- The decoder also accepts the short forms MQTT 5.0 allows: acknowledgements,
-- DISCONNECT and AUTH without a reason code or property length.
--
-- Neither direction checks which side may send a packet. The engine does that.
-- The one exception is a PUBLISH with a Subscription Identifier, which the
-- encoder rejects because a client must not send one (v5 [MQTT-3.3.4-6]).
module Network.MQTT.Codec.Packet
  ( -- * Encoding
    encodePacket,
    -- * Decoding
    decodePacket,
    frameSize
  )
where

import Control.Monad (unless, when)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Except (ExceptT (..), runExceptT, throwE)
import Data.Attoparsec.ByteString qualified as AP
import Data.Bifunctor (first)
import Data.Bits (shiftL, shiftR, testBit, (.&.), (.|.))
import Data.Either (isLeft)
import Data.ByteString (ByteString)
import qualified Data.ByteString as ByteString
import Data.Foldable (toList)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (fromMaybe, isJust, isNothing, maybeToList)
import Data.Text (Text)
import qualified Data.Text as Text
import qualified Data.Text.Encoding as Text
import Data.Word (Word16, Word8)

import Network.MQTT.ClientId (ClientId (..), mkClientId)
import Network.MQTT.Codec.Error
  ( DecodeError (..),
    DecodeResult (..),
    EncodeError (..),
    ErrorClass (..)
  )
import Network.MQTT.Codec.Primitive
  ( Parsed (..),
    Parser,
    encodeBinary,
    encodeRemainingLength,
    decodeRemainingLength,
    encodeString,
    parseBinary,
    parseRemainingLength,
    parseString,
    parseWhole,
    parseWord16,
    parseWord8,
    parsedWith
  )
import Network.MQTT.Codec.Property
  ( PropertyContext (..),
    emptyProperties,
    encodeProperties,
    parseProperties
  )
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet
  ( Ack (..),
    Packet (..),
    SubAck (..),
    Subscribe (..),
    UnsubAck (..),
    Unsubscribe (..)
  )
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.ConnAckResult (ConnAckResult (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.PacketId (PacketId (..), mkPacketId)
import Network.MQTT.Property (Properties (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription
  ( RetainHandling (..),
    SubscribeOptions (..),
    Subscription (..)
  )
import Network.MQTT.SubscriptionFilter
  ( SharedFilter (..),
    SubscriptionFilter (..),
    TopicFilter (..),
    mkSharedFilter,
    mkTopicFilter
  )
import Network.MQTT.Topic (parseSubscriptionFilter)
import Network.MQTT.TopicName (TopicName (..), mkTopicName)

-- Encoding --------------------------------------------------------------------

-- | Encode one control packet for the given protocol version: the fixed header
-- (v3 §2.2; v5 §2.1), then the variable header and payload of the packet type.
--
-- The fixed-header flags are the fixed values of v3 Table 2.2 and v5 Table 2-2
-- (v3 [MQTT-2.2.2-1]; v5 [MQTT-2.1.3-1]), except PUBLISH, which carries DUP,
-- QoS and RETAIN. In MQTT 5.0 every packet is written in its full form, with
-- reason code and property length, never a short form (implementation-plan §8,
-- row "PUBACK and related short forms").
--
-- Fails with an 'EncodeError' when a value cannot be written. That covers
-- properties or other MQTT 5.0 only fields in an MQTT 3.1.1 packet, a string
-- or binary field over 65,535 bytes, a body over 268,435,455 bytes, a topic
-- name, topic filter, client identifier or packet identifier that breaks its
-- smart constructor's rule, a property set the property encoder rejects, a
-- PUBLISH carrying a Subscription Identifier, a Response Topic with a
-- wildcard, a payload that is not UTF-8 under Payload Format Indicator 1, and
-- on MQTT 5.0 a plain filter starting with @$share/@.
encodePacket :: ProtocolVersion -> Packet -> Either EncodeError ByteString
encodePacket v pkt = do
  (header, chunks) <- encodeBody v pkt
  let body = ByteString.concat chunks
      n = ByteString.length body
  len <- maybe (Left (RemainingLengthTooLarge n)) Right (encodeRemainingLength n)
  Right (ByteString.concat [ByteString.singleton header, len, body])

-- The first fixed-header byte, with type and flags, and the body chunks.
encodeBody :: ProtocolVersion -> Packet -> Either EncodeError (Word8, [ByteString])
encodeBody v pkt = case pkt of
  ConnectPacket c -> (0x10,) <$> encodeConnect v c
  ConnAckPacket c -> (0x20,) <$> encodeConnAck v c
  PublishPacket p -> encodePublish v p
  PubAckPacket a -> (0x40,) <$> encodeAck v "PUBACK" a
  PubRecPacket a -> (0x50,) <$> encodeAck v "PUBREC" a
  -- Flags 0010 (v3 [MQTT-3.6.1-1]; v5 [MQTT-3.6.1-1]).
  PubRelPacket a -> (0x62,) <$> encodeAck v "PUBREL" a
  PubCompPacket a -> (0x70,) <$> encodeAck v "PUBCOMP" a
  -- Flags 0010 (v3 [MQTT-3.8.1-1]; v5 [MQTT-3.8.1-1]).
  SubscribePacket s -> (0x82,) <$> encodeSubscribe v s
  SubAckPacket s -> (0x90,) <$> encodeSubAck v s
  -- Flags 0010 (v3 [MQTT-3.10.1-1]; v5 [MQTT-3.10.1-1]).
  UnsubscribePacket u -> (0xA2,) <$> encodeUnsubscribe v u
  UnsubAckPacket u -> (0xB0,) <$> encodeUnsubAck v u
  PingReqPacket -> Right (0xC0, [])
  PingRespPacket -> Right (0xD0, [])
  DisconnectPacket d -> (0xE0,) <$> encodeDisconnect v d
  AuthPacket a -> (0xF0,) <$> encodeAuth v a

-- CONNECT (v3 §3.1; v5 §3.1). The protocol level comes from the version being
-- encoded, and must agree with 'connectVersion'.
encodeConnect :: ProtocolVersion -> Connect -> Either EncodeError [ByteString]
encodeConnect v c = do
  when (connectVersion c /= v) (Left (VersionMismatch "CONNECT protocol version"))
  -- A password needs a user name in MQTT 3.1.1 (v3 [MQTT-3.1.2-22]). MQTT 5.0
  -- drops that rule (v5 §3.1.2.9).
  when (v == MQTT311 && isJust (connectPassword c) && isNothing (connectUserName c)) $
    Left (UnsupportedInV311 "Password without User Name")
  name <- putString "Protocol Name" "MQTT"
  props <- putProperties v ForConnect "CONNECT Properties" (connectProperties c)
  let ClientId cid = connectClientId c
  _ <- first InvalidClientId (mkClientId cid)
  cid' <- putString "Client Identifier" cid
  will <- traverse encodeWill (connectWill c)
  user <- traverse (putString "User Name") (connectUserName c)
  pass <- traverse (putBinary "Password") (connectPassword c)
  let willFlags = case connectWill c of
        Nothing -> 0
        Just m ->
          0x04
            .|. (qosBits (messageQoS m) `shiftL` 3)
            .|. flag 0x20 (messageRetain m)
      flags =
        flag 0x80 (isJust user)
          .|. flag 0x40 (isJust pass)
          .|. willFlags
          .|. flag 0x02 (connectCleanStart c)
  Right
    ( [ name,
        ByteString.singleton (protocolLevel v),
        ByteString.singleton flags,
        putWord16 (connectKeepAlive c),
        props,
        cid'
      ]
        ++ fromMaybe [] will
        ++ maybeToList user
        ++ maybeToList pass
    )
  where
    -- Will Properties (MQTT 5.0 only), Will Topic, Will Payload, in that order
    -- (v3 [MQTT-3.1.3-1]; v5 [MQTT-3.1.3-1]).
    encodeWill m = do
      wprops <- putProperties v ForWill "Will Properties" (messageProperties m)
      checkMessageProperties "Will Properties" "Will Payload" m
      topic <- putTopicName "Will Topic" (messageTopic m)
      payload <- putBinary "Will Payload" (getPayload (messagePayload m))
      Right [wprops, topic, payload]

-- CONNACK (v3 §3.2; v5 §3.2). The result constructor must match the version.
encodeConnAck :: ProtocolVersion -> ConnAck -> Either EncodeError [ByteString]
encodeConnAck v c = do
  code <- case (v, connAckResult c) of
    (MQTT311, ConnAckV311 rc) -> Right (fromIntegral (fromEnum rc))
    (MQTT50, ConnAckV50 (ReasonCode rc)) -> Right rc
    _ -> Left (VersionMismatch "CONNACK result")
  props <- putProperties v ForConnack "CONNACK Properties" (connAckProperties c)
  -- Bits 7 to 1 of the acknowledge flags are 0 (v5 [MQTT-3.2.2-1]).
  Right
    [ ByteString.singleton (flag 0x01 (connAckSessionPresent c)),
      ByteString.singleton code,
      props
    ]

-- PUBLISH (v3 §3.3; v5 §3.3). Returns the first byte too, as it carries DUP,
-- QoS and RETAIN (v3 §3.3.1; v5 §3.3.1).
encodePublish :: ProtocolVersion -> Publish -> Either EncodeError (Word8, [ByteString])
encodePublish v p = do
  -- A packet identifier is present exactly when QoS is above 0
  -- (v3 §2.3.1, §3.3.2.2; v5 [MQTT-2.2.1-2], §3.3.2.2).
  pid <- case (qos, publishPacketId p) of
    (AtMostOnce, Nothing) -> Right []
    (AtMostOnce, Just _) -> Left PacketIdQoSMismatch
    (_, Nothing) -> Left PacketIdQoSMismatch
    (_, Just i) -> pure <$> putPacketId i
  -- DUP is 0 for every QoS 0 message (v3 [MQTT-3.3.1-2]; v5 [MQTT-3.3.1-2]).
  when (qos == AtMostOnce && publishDup p) (Left DupWithQoS0)
  -- A client must not send a Subscription Identifier (v5 [MQTT-3.3.4-6]).
  -- This is the one direction check in the codec.
  unless (null (propSubscriptionIdentifiers props0)) (Left SubscriptionIdentifierInPublish)
  topic <- encodeTopic
  props <- putProperties v ForPublish "PUBLISH Properties" props0
  checkMessageProperties "PUBLISH Properties" "Payload" m
  let header =
        0x30
          .|. flag 0x08 (publishDup p)
          .|. (qosBits qos `shiftL` 1)
          .|. flag 0x01 (messageRetain m)
  Right (header, topic : pid ++ [props, getPayload (messagePayload m)])
  where
    m = publishMessage p
    qos = messageQoS m
    props0 = messageProperties m
    -- In MQTT 5.0 the Topic Name may be empty when a Topic Alias is present
    -- (v5 §3.3.2.1, §3.3.2.3.4). Otherwise it follows 'mkTopicName'.
    encodeTopic
      | v == MQTT50,
        Text.null (getTopicName (messageTopic m)),
        isJust (propTopicAlias props0) =
          putString "Topic Name" Text.empty
      | otherwise = putTopicName "Topic Name" (messageTopic m)

-- PUBACK, PUBREC, PUBREL and PUBCOMP (v3 §3.4 to §3.7; v5 §3.4 to §3.7). In
-- MQTT 5.0 the full form is always written: packet identifier, reason code,
-- property set (implementation-plan §8, row "PUBACK and related short
-- forms"). MQTT 3.1.1 has only the packet identifier.
encodeAck :: ProtocolVersion -> Text -> Ack -> Either EncodeError [ByteString]
encodeAck v name a = do
  pid <- putPacketId (ackPacketId a)
  props <- putProperties v ForPublishAck (name <> " Properties") (ackProperties a)
  case v of
    MQTT311 -> do
      requireSuccessV311 (name <> " Reason Code") (ackReason a)
      Right [pid]
    MQTT50 -> Right [pid, ByteString.singleton (getReasonCode (ackReason a)), props]

-- SUBSCRIBE (v3 §3.8; v5 §3.8).
encodeSubscribe :: ProtocolVersion -> Subscribe -> Either EncodeError [ByteString]
encodeSubscribe v s = do
  pid <- putPacketId (subscribePacketId s)
  -- A Subscription Identifier of 0, or more than one, is a Protocol Error
  -- (v5 §3.8.2.1.2). One above 268,435,455 fails in 'encodeProperties'.
  let ids = propSubscriptionIdentifiers (subscribeProperties s)
  when (v == MQTT50 && (length ids > 1 || 0 `elem` ids)) (Left (InvalidProperties name))
  props <- putProperties v ForSubscribe name (subscribeProperties s)
  entries <- traverse entry (toList (subscribeSubscriptions s))
  Right (pid : props : concat entries)
  where
    name = "SUBSCRIBE Properties"
    entry sub = do
      filt <- putSubscriptionFilter v (subscriptionFilter sub)
      opts <- subscribeOptions (subscriptionOptions sub)
      -- No Local on a shared subscription is a Protocol Error
      -- (v5 [MQTT-3.8.3-4]). On 3.1.1 No Local fails in 'subscribeOptions'.
      when
        (v == MQTT50 && isShared (subscriptionFilter sub) && subOptNoLocal (subscriptionOptions sub))
        (Left NoLocalOnSharedSubscription)
      Right [filt, ByteString.singleton opts]
    -- MQTT 3.1.1 has only the requested QoS; bits 7 to 2 are 0
    -- (v3 [MQTT-3-8.3-4]). MQTT 5.0 adds No Local, Retain As Published and
    -- Retain Handling; bits 7 and 6 are 0 (v5 §3.8.3.1, [MQTT-3.8.3-5]).
    subscribeOptions o = case v of
      MQTT311
        | subOptNoLocal o
            || subOptRetainAsPublished o
            || subOptRetainHandling o /= SendRetainedOnSubscribe ->
            Left (UnsupportedInV311 "Subscription Options")
        | otherwise -> Right (qosBits (subOptMaxQoS o))
      MQTT50 ->
        Right
          ( qosBits (subOptMaxQoS o)
              .|. flag 0x04 (subOptNoLocal o)
              .|. flag 0x08 (subOptRetainAsPublished o)
              .|. (retainHandlingBits (subOptRetainHandling o) `shiftL` 4)
          )

-- SUBACK (v3 §3.9; v5 §3.9). Reason codes are written as given.
encodeSubAck :: ProtocolVersion -> SubAck -> Either EncodeError [ByteString]
encodeSubAck v s = do
  pid <- putPacketId (subAckPacketId s)
  props <- putProperties v ForSuback "SUBACK Properties" (subAckProperties s)
  Right [pid, props, ByteString.pack (map getReasonCode (subAckReasons s))]

-- UNSUBSCRIBE (v3 §3.10; v5 §3.10).
encodeUnsubscribe :: ProtocolVersion -> Unsubscribe -> Either EncodeError [ByteString]
encodeUnsubscribe v u = do
  pid <- putPacketId (unsubscribePacketId u)
  props <- putProperties v ForUnsubscribe "UNSUBSCRIBE Properties" (unsubscribeProperties u)
  filters <- traverse (putSubscriptionFilter v) (toList (unsubscribeFilters u))
  Right (pid : props : filters)

-- UNSUBACK (v3 §3.11; v5 §3.11). MQTT 3.1.1 has no payload.
encodeUnsubAck :: ProtocolVersion -> UnsubAck -> Either EncodeError [ByteString]
encodeUnsubAck v u = do
  pid <- putPacketId (unsubAckPacketId u)
  props <- putProperties v ForUnsuback "UNSUBACK Properties" (unsubAckProperties u)
  case v of
    MQTT311 -> do
      unless (null (unsubAckReasons u)) (Left (UnsupportedInV311 "UNSUBACK Reason Codes"))
      Right [pid]
    MQTT50 -> Right [pid, props, ByteString.pack (map getReasonCode (unsubAckReasons u))]

-- DISCONNECT (v3 §3.14; v5 §3.14). MQTT 3.1.1 has no body. MQTT 5.0 always
-- writes the reason code and property set.
encodeDisconnect :: ProtocolVersion -> Disconnect -> Either EncodeError [ByteString]
encodeDisconnect v d = do
  props <- putProperties v ForDisconnect "DISCONNECT Properties" (disconnectProperties d)
  case v of
    MQTT311 -> do
      requireSuccessV311 "DISCONNECT Reason Code" (disconnectReason d)
      Right []
    MQTT50 -> Right [ByteString.singleton (getReasonCode (disconnectReason d)), props]

-- AUTH (v5 §3.15). MQTT 3.1.1 has no AUTH packet. MQTT 5.0 always writes the
-- reason code and property set.
encodeAuth :: ProtocolVersion -> Auth -> Either EncodeError [ByteString]
encodeAuth MQTT311 _ = Left (UnsupportedInV311 "AUTH packet")
encodeAuth MQTT50 a = do
  props <- putProperties MQTT50 ForAuth "AUTH Properties" (authProperties a)
  Right [ByteString.singleton (getReasonCode (authReason a)), props]

-- Encoding helpers ------------------------------------------------------------

-- The Protocol Level byte (v3 §3.1.2.2; v5 §3.1.2.2).
protocolLevel :: ProtocolVersion -> Word8
protocolLevel MQTT311 = 4
protocolLevel MQTT50 = 5

flag :: Word8 -> Bool -> Word8
flag bit set = if set then bit else 0

qosBits :: QoS -> Word8
qosBits = fromIntegral . fromEnum

-- Whether a filter is a shared subscription (v5 §4.8.2).
isShared :: SubscriptionFilter -> Bool
isShared SharedSubscription {} = True
isShared PlainFilter {} = False

-- Retain Handling wire values (v5 §3.8.3.1).
retainHandlingBits :: RetainHandling -> Word8
retainHandlingBits SendRetainedOnSubscribe = 0
retainHandlingBits SendRetainedIfNew = 1
retainHandlingBits DoNotSendRetained = 2

putWord16 :: Word16 -> ByteString
putWord16 n = ByteString.pack [fromIntegral (n `shiftR` 8), fromIntegral n]

-- A UTF-8 string field (v3 §1.5.3; v5 §1.5.4).
putString :: Text -> Text -> Either EncodeError ByteString
putString field t = case encodeString t of
  Just b -> Right b
  Nothing
    | Text.any (== '\0') t -> Left (StringContainsNull field)
    | otherwise -> Left (StringTooLong field (ByteString.length (Text.encodeUtf8 t)))

-- A binary data field (v3 §3.1.3.3, §3.1.3.5; v5 §1.5.6).
putBinary :: Text -> ByteString -> Either EncodeError ByteString
putBinary field b =
  maybe (Left (BinaryTooLong field (ByteString.length b))) Right (encodeBinary b)

-- A packet identifier, checked with 'mkPacketId' (v3 [MQTT-2.3.1-1];
-- v5 [MQTT-2.2.1-3]).
putPacketId :: PacketId -> Either EncodeError ByteString
putPacketId (PacketId n) = do
  PacketId n' <- first InvalidPacketId (mkPacketId n)
  Right (putWord16 n')

-- A topic name, checked with 'mkTopicName'.
putTopicName :: Text -> TopicName -> Either EncodeError ByteString
putTopicName field (TopicName t) = do
  _ <- first InvalidTopicName (mkTopicName t)
  putString field t

-- The prefix of a shared subscription (v5 §4.8.2).
sharePrefix :: Text
sharePrefix = "$share/"

-- A SUBSCRIBE or UNSUBSCRIBE filter, checked with 'mkTopicFilter', and for a
-- shared subscription with 'mkSharedFilter'. A shared subscription is written
-- @$share/{group}/{filter}@ (v5 §4.8.2).
--
-- On MQTT 5.0 a plain filter that starts with @$share/@ fails with
-- 'SharePrefixInPlainFilter': the server would read it as a shared
-- subscription (v5 §4.8.2, [MQTT-4.8.2-1]) that has passed neither the group
-- check ([MQTT-4.8.2-2]) nor the No Local check ([MQTT-3.8.3-4]). On MQTT
-- 3.1.1 it is an ordinary filter.
putSubscriptionFilter :: ProtocolVersion -> SubscriptionFilter -> Either EncodeError ByteString
putSubscriptionFilter v sf = do
  t <- case sf of
    PlainFilter (TopicFilter f) -> do
      _ <- first InvalidTopicFilter (mkTopicFilter f)
      when (v == MQTT50 && sharePrefix `Text.isPrefixOf` f) (Left (SharePrefixInPlainFilter f))
      Right f
    SharedSubscription (SharedFilter g tf@(TopicFilter f)) -> do
      _ <- first InvalidTopicFilter (mkTopicFilter f)
      _ <- first InvalidSharedFilter (mkSharedFilter g tf)
      Right (sharePrefix <> g <> "/" <> f)
  putString "Topic Filter" t

-- A property set. MQTT 3.1.1 has none, so a non-empty set is an error and
-- nothing is written. MQTT 5.0 writes it with 'encodeProperties'.
putProperties ::
  ProtocolVersion -> PropertyContext -> Text -> Properties -> Either EncodeError ByteString
putProperties MQTT311 _ name p
  | p == emptyProperties = Right ByteString.empty
  | otherwise = Left (PropertiesInV311 name)
putProperties MQTT50 ctx name p =
  maybe (Left (InvalidProperties name)) Right (encodeProperties ctx p)

-- The checks on an application message's properties that need the message
-- itself, for a PUBLISH and for the Will. The property set has passed
-- 'putProperties', so on MQTT 3.1.1 it is empty and nothing is checked.
--
-- * A Response Topic containing @+@ or @#@ fails with
--   'WildcardInResponseTopic' (v5 [MQTT-3.3.2-14] for a PUBLISH; the Will's
--   Response Topic is likewise used as a Topic Name, v5 §3.1.3.2.6).
-- * A Payload Format Indicator of 1 with a payload that is not well-formed
--   UTF-8 fails with 'PayloadNotUtf8' (v5 §3.3.2.3.2 for a PUBLISH,
--   §3.1.3.2.3 for the Will).
checkMessageProperties :: Text -> Text -> Message -> Either EncodeError ()
checkMessageProperties propsName payloadName m = do
  when (any (Text.any (`elem` ("+#" :: String))) (propResponseTopic props)) $
    Left (WildcardInResponseTopic propsName)
  when
    ( propPayloadFormatIndicator props == Just 1
        && isLeft (Text.decodeUtf8' (getPayload (messagePayload m)))
    )
    (Left (PayloadNotUtf8 payloadName))
  where
    props = messageProperties m

-- MQTT 3.1.1 has no reason code in this packet, so only 0x00 can be encoded.
requireSuccessV311 :: Text -> ReasonCode -> Either EncodeError ()
requireSuccessV311 field (ReasonCode rc) =
  unless (rc == 0) (Left (UnsupportedInV311 field))

-- Decoding --------------------------------------------------------------------

-- | Decode one control packet from the front of a buffer, for the given
-- protocol version.
--
-- * 'NeedMore' when the buffer ends before the packet does: inside the fixed
--   header, or before the number of bytes its Remaining Length declares.
-- * 'Decoded' with the packet and the bytes after it.
-- * 'DecodeFailed' with the error class the specification assigns. Fixed-header
--   flags that break v3 Table 2.2 or v5 Table 2-2 are Malformed Packet
--   (v3 [MQTT-2.2.2-2]; v5 §2.1.3). They are checked as soon as the first byte
--   arrives.
--
-- MQTT 5.0 short forms are accepted: an acknowledgement with Remaining Length
-- 2 (success, no properties) or 3 (reason code, no properties)
-- (implementation-plan §8, row "PUBACK and related short forms"; v5 §3.4.2.1
-- to §3.7.2.2), DISCONNECT with Remaining Length 0 or 1 (v5 §3.14.2.1,
-- §3.14.2.2) and AUTH with Remaining Length 0 (v5 §3.15.2.1).
--
-- The decoder does not check which side sent the packet, and does not check
-- that a reason code is one the packet type allows.
decodePacket :: ProtocolVersion -> ByteString -> DecodeResult
decodePacket v bs = case parsedWith (fixedHeader v) bs of
  Incomplete -> NeedMore
  Failed e -> DecodeFailed e
  Done (b0, n) rest
    | ByteString.length rest < n -> NeedMore
    | otherwise ->
        let (body, after) = ByteString.splitAt n rest
         in case parseWhole (decodeBody v b0) body of
              Left e -> DecodeFailed e
              Right pkt -> Decoded pkt after

-- | The total length in bytes of the packet at the front of the buffer: the
-- fixed header, the Remaining Length and the body. 'Nothing' while the fixed
-- header is incomplete or its Remaining Length is malformed. The body need not
-- be present, so the result may exceed the buffer's length.
frameSize :: ByteString -> Maybe Int
frameSize bs = case ByteString.uncons bs of
  Nothing -> Nothing
  Just (_, rest) -> case decodeRemainingLength rest of
    Done n after -> Just (1 + (ByteString.length rest - ByteString.length after) + n)
    _ -> Nothing

-- The fixed header: the first byte, checked by 'checkFlags', then the Remaining
-- Length. A buffer that ends inside either one is incomplete.
fixedHeader :: ProtocolVersion -> Parser (Word8, Int)
fixedHeader v = do
  b0 <- parseWord8
  either throwE pure (checkFlags v b0)
  n <- parseRemainingLength
  pure (b0, n)

-- Check the packet type and fixed-header flags (v3 §2.2.1, §2.2.2, Table 2.2;
-- v5 §2.1.2, §2.1.3, Table 2-2). Every violation is Malformed Packet
-- (v3 [MQTT-2.2.2-2]; v5 §2.1.3).
checkFlags :: ProtocolVersion -> Word8 -> Either DecodeError ()
checkFlags v b0 = case packetType of
  0 -> Left (malformed "reserved packet type 0")
  -- PUBLISH: DUP, QoS and RETAIN are free, but QoS 3 is Malformed Packet
  -- (v3 [MQTT-3.3.1-4]; v5 [MQTT-3.3.1-4]).
  3
    | (flags `shiftR` 1) .&. 0x03 == 0x03 -> Left (malformed "PUBLISH with QoS 3")
    | otherwise -> Right ()
  -- PUBREL, SUBSCRIBE and UNSUBSCRIBE: 0010 (v3 [MQTT-3.6.1-1],
  -- [MQTT-3.8.1-1], [MQTT-3.10.1-1]; v5 the same tags).
  6 -> expect 0x02
  8 -> expect 0x02
  10 -> expect 0x02
  -- Type 15 is AUTH in MQTT 5.0 ([MQTT-3.15.1-1]) and reserved in MQTT 3.1.1
  -- (v3 §2.2.1).
  15 | v == MQTT311 -> Left (malformed "reserved packet type 15")
  -- Everything else: 0000 (v3 [MQTT-2.2.2-1], [MQTT-3.14.1-1];
  -- v5 [MQTT-2.1.3-1], [MQTT-3.14.1-1]).
  _ -> expect 0x00
  where
    packetType = b0 `shiftR` 4
    flags = b0 .&. 0x0F
    expect f
      | flags == f = Right ()
      | otherwise = Left (malformed "invalid fixed header flags")

-- Decode the body of the packet type in the first byte. The whole body is in
-- the buffer, so a field that runs past it is Malformed Packet.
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

-- CONNECT (v3 §3.1; v5 §3.1).
decodeConnect :: ProtocolVersion -> Parser Connect
decodeConnect v = do
  name <- readString "Protocol Name"
  -- Question for the integrator: no §8 row; the spec lets a server close or
  -- switch protocol (v3 [MQTT-3.1.2-1]; v5 [MQTT-3.1.2-1]). Protocol Error
  -- here.
  unless (name == "MQTT") (failWith (protocolError "Protocol Name is not MQTT"))
  level <- readByte
  -- Question for the integrator: no §8 row. A level other than the version
  -- being decoded is Protocol Error here (v3 [MQTT-3.1.2-2];
  -- v5 [MQTT-3.1.2-2]).
  unless (level == protocolLevel v) (failWith (protocolError "unexpected Protocol Level"))
  flags <- readByte
  -- Reserved bit 0 must be 0 (v3 [MQTT-3.1.2-3]; v5 [MQTT-3.1.2-3], Malformed
  -- Packet).
  when (testBit flags 0) (failWith (malformed "CONNECT reserved flag is set"))
  let userFlag = testBit flags 7
      passFlag = testBit flags 6
      willRetain = testBit flags 5
      willQoS = (flags `shiftR` 3) .&. 0x03
      willFlag = testBit flags 2
  -- Will QoS 3 is Malformed Packet (v3 [MQTT-3.1.2-14]; v5 [MQTT-3.1.2-12]).
  when (willQoS == 3) (failWith (malformed "Will QoS 3"))
  -- Without a Will, Will QoS and Will Retain are 0 (v3 [MQTT-3.1.2-13],
  -- [MQTT-3.1.2-15]; v5 [MQTT-3.1.2-11], [MQTT-3.1.2-13]).
  when (not willFlag && (willQoS /= 0 || willRetain)) $
    failWith (malformed "Will QoS or Will Retain set without a Will")
  -- MQTT 3.1.1 needs a user name for a password (v3 [MQTT-3.1.2-22]).
  when (v == MQTT311 && passFlag && not userFlag) $
    failWith (malformed "Password Flag set without User Name Flag")
  keepAlive <- readWord16
  props <- readProperties v ForConnect
  cidText <- readString "Client Identifier"
  cid <- either (const (failWith (malformed "invalid Client Identifier"))) pure (mkClientId cidText)
  will <-
    if willFlag
      then do
        wprops <- readProperties v ForWill
        topic <- readTopicName "Will Topic"
        payload <- readBinary "Will Payload"
        pure
          ( Just
              Message
                { messageTopic = topic,
                  messagePayload = Payload payload,
                  messageQoS = toEnum (fromIntegral willQoS),
                  messageRetain = willRetain,
                  messageProperties = wprops
                }
          )
      else pure Nothing
  user <- if userFlag then Just <$> readString "User Name" else pure Nothing
  pass <- if passFlag then Just <$> readBinary "Password" else pure Nothing
  pure
    Connect
      { connectVersion = v,
        connectCleanStart = testBit flags 1,
        connectKeepAlive = keepAlive,
        connectClientId = cid,
        connectWill = will,
        connectUserName = user,
        connectPassword = pass,
        connectProperties = props
      }

-- CONNACK (v3 §3.2; v5 §3.2).
decodeConnAck :: ProtocolVersion -> Parser ConnAck
decodeConnAck v = do
  flags <- readByte
  -- Bits 7 to 1 are reserved and 0 (v3 §3.2.2.1; v5 [MQTT-3.2.2-1]).
  -- Question for the integrator: no §8 row gives the class; Malformed here.
  when (flags .&. 0xFE /= 0) (failWith (malformed "CONNACK reserved flags are set"))
  code <- readByte
  props <- readProperties v ForConnack
  pure
    ConnAck
      { connAckSessionPresent = testBit flags 0,
        connAckResult = case v of
          MQTT311 -> ConnAckV311 (toEnum (fromIntegral code))
          MQTT50 -> ConnAckV50 (ReasonCode code),
        connAckProperties = props
      }

-- PUBLISH (v3 §3.3; v5 §3.3). The flags were checked by 'checkFlags'.
decodePublish :: ProtocolVersion -> Word8 -> Parser Publish
decodePublish v b0 = do
  let qos = toEnum (fromIntegral ((b0 `shiftR` 1) .&. 0x03)) :: QoS
      -- The DUP flag must be 0 on a QoS 0 PUBLISH ([MQTT-3.3.1-2], v3 and v5),
      -- a rule on the sender only. A receiver that sees it ignores it: the
      -- message is delivered as the QoS 0 message it is, with DUP cleared.
      dup = testBit b0 3 && qos /= AtMostOnce
      retain = testBit b0 0
  topicText <- readString "Topic Name"
  pid <- if qos == AtMostOnce then pure Nothing else Just <$> readPacketId
  props <- readProperties v ForPublish
  topic <- publishTopic topicText props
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
              messageProperties = props
            }
      }
  where
    -- An empty Topic Name is allowed in MQTT 5.0 with a Topic Alias, and is a
    -- Protocol Error without one (v5 §3.3.2.1). Any other topic must pass
    -- 'mkTopicName' (v3 [MQTT-3.3.2-2], [MQTT-4.7.3-1]; v5 [MQTT-3.3.2-2]).
    -- Question for the integrator: no §8 row gives the class of a wildcard in
    -- a received Topic Name, or of an empty one in MQTT 3.1.1; Malformed here.
    publishTopic t props
      | v == MQTT50 && Text.null t =
          if isJust (propTopicAlias props)
            then pure (TopicName t)
            else failWith (protocolError "empty Topic Name without a Topic Alias")
      | otherwise = toTopicName "Topic Name" t

-- PUBACK, PUBREC, PUBREL and PUBCOMP (v3 §3.4 to §3.7; v5 §3.4 to §3.7).
-- MQTT 3.1.1: Remaining Length 2. MQTT 5.0: Remaining Length 2 is success with
-- no properties, 3 is a reason code with no properties, 4 or more is the full
-- form (implementation-plan §8, row "PUBACK and related short forms";
-- v5 §3.4.2.1, §3.4.2.2 and the same clauses of §3.5 to §3.7).
decodeAck :: ProtocolVersion -> Parser Ack
decodeAck v = do
  pid <- readPacketId
  (reason, props) <- case v of
    MQTT311 -> pure (ReasonCode 0, emptyProperties)
    MQTT50 -> reasonAndProperties ForPublishAck
  pure Ack {ackPacketId = pid, ackReason = reason, ackProperties = props}

-- SUBSCRIBE (v3 §3.8; v5 §3.8).
decodeSubscribe :: ProtocolVersion -> Parser Subscribe
decodeSubscribe v = do
  pid <- readPacketId
  props <- readProperties v ForSubscribe
  subs <- readNonEmpty "SUBSCRIBE" $ do
    filt <- readSubscriptionFilter v
    opts <- readByte >>= subscribeOptions
    -- No Local on a shared subscription is a Protocol Error
    -- (v5 [MQTT-3.8.3-4]).
    when (isShared filt && subOptNoLocal opts) (failWith (protocolError "No Local on a Shared Subscription"))
    pure (Subscription filt opts)
  pure
    Subscribe
      { subscribePacketId = pid,
        subscribeProperties = props,
        subscribeSubscriptions = subs
      }
  where
    subscribeOptions o = case v of
      -- Bits 7 to 2 reserved and QoS 3 are Malformed Packet (v3 [MQTT-3-8.3-4]).
      MQTT311 -> do
        when (o .&. 0xFC /= 0) (failWith (malformed "reserved subscription option bits set"))
        qos <- optionQoS (malformed "subscription QoS 3") o
        pure (SubscribeOptions qos False False SendRetainedOnSubscribe)
      MQTT50 -> do
        -- Bits 7 and 6 reserved: Malformed Packet (v5 [MQTT-3.8.3-5]).
        when (o .&. 0xC0 /= 0) (failWith (malformed "reserved subscription option bits set"))
        -- Maximum QoS 3 and Retain Handling 3 are Protocol Error
        -- (v5 §3.8.3.1).
        qos <- optionQoS (protocolError "subscription Maximum QoS 3") o
        rh <- case (o `shiftR` 4) .&. 0x03 of
          0 -> pure SendRetainedOnSubscribe
          1 -> pure SendRetainedIfNew
          2 -> pure DoNotSendRetained
          _ -> failWith (protocolError "Retain Handling 3")
        pure (SubscribeOptions qos (testBit o 2) (testBit o 3) rh)
    optionQoS err o = case o .&. 0x03 of
      3 -> failWith err
      q -> pure (toEnum (fromIntegral q))

-- SUBACK (v3 §3.9; v5 §3.9). Reason codes are kept as received.
decodeSubAck :: ProtocolVersion -> Parser SubAck
decodeSubAck v = do
  pid <- readPacketId
  props <- readProperties v ForSuback
  reasons <- readRest
  pure
    SubAck
      { subAckPacketId = pid,
        subAckProperties = props,
        subAckReasons = map ReasonCode (ByteString.unpack reasons)
      }

-- UNSUBSCRIBE (v3 §3.10; v5 §3.10).
decodeUnsubscribe :: ProtocolVersion -> Parser Unsubscribe
decodeUnsubscribe v = do
  pid <- readPacketId
  props <- readProperties v ForUnsubscribe
  filters <- readNonEmpty "UNSUBSCRIBE" (readSubscriptionFilter v)
  pure
    Unsubscribe
      { unsubscribePacketId = pid,
        unsubscribeProperties = props,
        unsubscribeFilters = filters
      }

-- UNSUBACK (v3 §3.11; v5 §3.11). MQTT 3.1.1 has Remaining Length 2 and no
-- reason codes.
decodeUnsubAck :: ProtocolVersion -> Parser UnsubAck
decodeUnsubAck v = do
  pid <- readPacketId
  props <- readProperties v ForUnsuback
  reasons <- case v of
    MQTT311 -> ByteString.empty <$ expectEmpty "UNSUBACK"
    MQTT50 -> readRest
  pure
    UnsubAck
      { unsubAckPacketId = pid,
        unsubAckProperties = props,
        unsubAckReasons = map ReasonCode (ByteString.unpack reasons)
      }

-- DISCONNECT (v3 §3.14; v5 §3.14). MQTT 3.1.1 has no body. MQTT 5.0:
-- Remaining Length 0 is Normal disconnection with no properties
-- (v5 §3.14.2.1), 1 is a reason code with no properties (v5 §3.14.2.2).
decodeDisconnect :: ProtocolVersion -> Parser Disconnect
decodeDisconnect v = do
  (reason, props) <- case v of
    MQTT311 -> (ReasonCode 0, emptyProperties) <$ expectEmpty "DISCONNECT"
    MQTT50 -> reasonAndProperties ForDisconnect
  pure Disconnect {disconnectReason = reason, disconnectProperties = props}

-- AUTH (v5 §3.15). Remaining Length 0 is Success with no properties
-- (v5 §3.15.2.1). Only reached in MQTT 5.0; 'checkFlags' rejects type 15 in
-- MQTT 3.1.1.
-- Question for the integrator: v5 §3.15.2 does not describe Remaining Length
-- 1. It is read as a reason code with no properties, as for DISCONNECT.
decodeAuth :: Parser Auth
decodeAuth = do
  (reason, props) <- reasonAndProperties ForAuth
  pure Auth {authReason = reason, authProperties = props}

-- Decoding helpers ------------------------------------------------------------

failWith :: DecodeError -> Parser a
failWith = throwE

malformed :: Text -> DecodeError
malformed = DecodeError MalformedPacket

protocolError :: Text -> DecodeError
protocolError = DecodeError ProtocolError

-- Name the field a read is for, so an error says which field failed.
labelled :: Text -> Parser a -> Parser a
labelled field p = ExceptT (runExceptT p AP.<?> Text.unpack field)

-- The packet body is complete, so a read that runs past its end is Malformed
-- Packet, as is anything left unread when the body ends.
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

-- A packet identifier. Question for the integrator: no §8 row gives the class
-- of a received identifier 0 (v3 [MQTT-2.3.1-1]; v5 [MQTT-2.2.1-3]); Protocol
-- Error here.
readPacketId :: Parser PacketId
readPacketId = do
  n <- readWord16
  either (const (failWith (protocolError "packet identifier 0"))) pure (mkPacketId n)

-- A property set: decoded in MQTT 5.0, absent in MQTT 3.1.1.
readProperties :: ProtocolVersion -> PropertyContext -> Parser Properties
readProperties MQTT311 _ = pure emptyProperties
readProperties MQTT50 ctx = labelled "Property Length" (parseProperties ctx)

-- The MQTT 5.0 tail shared by acknowledgements, DISCONNECT and AUTH: nothing
-- left means reason 0x00 and no properties; one byte means a reason code and
-- no properties; more means reason code and property set.
reasonAndProperties :: PropertyContext -> Parser (ReasonCode, Properties)
reasonAndProperties ctx = do
  done <- atEnd
  if done
    then pure (ReasonCode 0, emptyProperties)
    else do
      reason <- ReasonCode <$> readByte
      end <- atEnd
      props <- if end then pure emptyProperties else readProperties MQTT50 ctx
      pure (reason, props)

-- A received topic name, checked with 'mkTopicName'.
readTopicName :: Text -> Parser TopicName
readTopicName field = readString field >>= toTopicName field

toTopicName :: Text -> Text -> Parser TopicName
toTopicName field t =
  either (const (failWith (malformed ("invalid " <> field)))) pure (mkTopicName t)

-- One or more entries up to the end of the body. None is Protocol Error
-- (v3 [MQTT-3.8.3-3], [MQTT-3.10.3-2]; v5 [MQTT-3.8.3-2], [MQTT-3.10.3-2]).
readNonEmpty :: Text -> Parser a -> Parser (NonEmpty a)
readNonEmpty name p = do
  done <- atEnd
  when done (failWith (protocolError (name <> " has no payload")))
  x <- p
  xs <- go
  pure (x :| xs)
  where
    go = do
      done <- atEnd
      if done then pure [] else (:) <$> p <*> go

-- A SUBSCRIBE or UNSUBSCRIBE filter. In MQTT 5.0 a filter that starts with
-- @$share/@ is a shared subscription, @$share/{group}/{filter}@ (v5 §4.8.2,
-- [MQTT-4.8.2-1], [MQTT-4.8.2-2]); MQTT 3.1.1 has no shared subscriptions, so
-- every filter is plain. Question for the integrator: no §8 row gives the class
-- of a badly formed received filter; Malformed here.
readSubscriptionFilter :: ProtocolVersion -> Parser SubscriptionFilter
readSubscriptionFilter v = do
  t <- readString "Topic Filter"
  case v of
    MQTT50 -> either (const (failWith (malformed "invalid Topic Filter"))) pure (parseSubscriptionFilter t)
    MQTT311 -> PlainFilter <$> toFilter t
  where
    toFilter f = either (const (failWith (malformed "invalid Topic Filter"))) pure (mkTopicFilter f)
