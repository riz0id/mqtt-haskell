{-# LANGUAGE OverloadedStrings #-}

-- | Packets the encoder must refuse, and some it must accept next to them.
module Codec.Reject
  ( tests,
  )
where

import Control.Monad (void)
import Data.List.NonEmpty (NonEmpty (..))
import qualified Data.ByteString as ByteString
import qualified Data.Text as Text
import Test.Tasty (TestTree, testGroup)

import Codec.Gen
import Network.MQTT.ClientId (ClientId (..), ClientIdError (..))
import Network.MQTT.Codec
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.PacketId (PacketIdError (..))
import Network.MQTT.Property (Properties (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (RetainHandling (..), SubscribeOptions (..), Subscription (..))
import Network.MQTT.SubscriptionFilter
import Network.MQTT.TopicName (TopicNameError (..))

-- | The encoder's result with success reduced to 'Right ()', so the error
-- compares by constructor and fields.
rejects :: String -> ProtocolVersion -> Packet -> EncodeError -> TestTree
rejects name v p e = eq name (void (encodePacket v p)) (Left e)

-- | The encoder accepts the packet.
accepts :: String -> ProtocolVersion -> Packet -> TestTree
accepts name v p = eq name (void (encodePacket v p)) (Right ())

publish :: Message -> Packet
publish m = PublishPacket (Publish False Nothing m)

connectWith :: ProtocolVersion -> Connect
connectWith v = Connect v True 0 (ClientId "c") Nothing Nothing Nothing noProps

tests :: TestTree
tests =
  testGroup
    "Encoder rejections"
    [ -- v3.1.1 has no properties (v5 §2.2.2).
      rejects "property in 3.1.1 PUBLISH" MQTT311
        (publish ((msg "t" "" AtMostOnce False) {messageProperties = noProps {propContentType = Just "x"}}))
        (PropertiesInV311 "PUBLISH Properties"),
      rejects "property in 3.1.1 CONNECT" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectProperties = noProps {propSessionExpiryInterval = Just 1}})
        (PropertiesInV311 "CONNECT Properties"),
      rejects "property in 3.1.1 PUBACK" MQTT311
        (PubAckPacket (Ack (pid 1) (ReasonCode 0) noProps {propReasonString = Just "r"}))
        (PropertiesInV311 "PUBACK Properties"),
      rejects "AUTH in 3.1.1" MQTT311 (AuthPacket (Auth (ReasonCode 0) noProps)) (UnsupportedInV311 "AUTH packet"),
      rejects "non-zero reason code in 3.1.1 PUBACK" MQTT311
        (PubAckPacket (Ack (pid 1) (ReasonCode 0x10) noProps))
        (UnsupportedInV311 "PUBACK Reason Code"),
      rejects "CONNECT version differs from the encoding version" MQTT50
        (ConnectPacket (connectWith MQTT311))
        (VersionMismatch "CONNECT protocol version"),
      -- Strings (v3 §1.5.3; v5 [MQTT-1.5.4-3]).
      rejects "string of 65,536 bytes" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectUserName = Just (Text.replicate 65536 "a")})
        (StringTooLong "User Name" 65536),
      rejects "string of 65,536 bytes in 5.0" MQTT50
        (ConnectPacket (connectWith MQTT50) {connectUserName = Just (Text.replicate 65536 "a")})
        (StringTooLong "User Name" 65536),
      rejects "multi-byte string over 65,535 bytes" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectUserName = Just (Text.replicate 32768 "\233")})
        (StringTooLong "User Name" 65536),
      rejects "client identifier over 65,535 bytes" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectClientId = ClientId (Text.replicate 65536 "a")})
        (InvalidClientId (ClientIdTooLong 65536)),
      rejects "U+0000 in a string" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectUserName = Just "a\0b"})
        (StringContainsNull "User Name"),
      rejects "binary over 65,535 bytes" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectUserName = Just "u", connectPassword = Just (ByteString.replicate 65536 0)})
        (BinaryTooLong "Password" 65536),
      rejects "password without user name in 3.1.1" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectPassword = Just "p"})
        (UnsupportedInV311 "Password without User Name"),
      -- Topic names (v3 §4.7.3; v5 [MQTT-3.3.2-2], [MQTT-4.7.3-1]).
      rejects "topic name with +" MQTT311
        (publish (msg "a/+" "" AtMostOnce False)) (InvalidTopicName TopicNameContainsWildcard),
      rejects "topic name with #" MQTT50
        (publish (msg "a/#" "" AtMostOnce False)) (InvalidTopicName TopicNameContainsWildcard),
      rejects "empty topic name" MQTT311
        (publish (msg "" "" AtMostOnce False)) (InvalidTopicName TopicNameEmpty),
      rejects "empty topic name in 5.0 without a Topic Alias" MQTT50
        (publish (msg "" "" AtMostOnce False)) (InvalidTopicName TopicNameEmpty),
      rejects "topic name with U+0000" MQTT311
        (publish (msg "a\0b" "" AtMostOnce False)) (InvalidTopicName TopicNameContainsNull),
      rejects "topic name over 65,535 bytes" MQTT311
        (publish (msg (Text.replicate 65536 "a") "" AtMostOnce False)) (InvalidTopicName (TopicNameTooLong 65536)),
      rejects "Will topic with a wildcard" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectWill = Just (msg "a/#" "" AtMostOnce False)})
        (InvalidTopicName TopicNameContainsWildcard),
      -- PUBLISH (v5 [MQTT-3.3.4-6]; v3 [MQTT-3.3.1-2]; v5 [MQTT-2.2.1-2]).
      rejects "PUBLISH with a Subscription Identifier" MQTT50
        (publish ((msg "t" "" AtMostOnce False) {messageProperties = noProps {propSubscriptionIdentifiers = [1]}}))
        SubscriptionIdentifierInPublish,
      rejects "PUBLISH QoS 0 with a packet identifier" MQTT311
        (PublishPacket (Publish False (Just (pid 1)) (msg "t" "" AtMostOnce False)))
        PacketIdQoSMismatch,
      rejects "PUBLISH QoS 1 without a packet identifier" MQTT50
        (PublishPacket (Publish False Nothing (msg "t" "" AtLeastOnce False)))
        PacketIdQoSMismatch,
      rejects "PUBLISH DUP with QoS 0" MQTT311
        (PublishPacket (Publish True Nothing (msg "t" "" AtMostOnce False)))
        DupWithQoS0,
      rejects "5.0 PUBLISH with a property not allowed there" MQTT50
        (publish ((msg "t" "" AtMostOnce False) {messageProperties = noProps {propSessionExpiryInterval = Just 1}}))
        (InvalidProperties "PUBLISH Properties"),
      -- A property value the decoder would refuse is not encoded either (v5
      -- §3.1.2.11.3, §3.1.2.11.7).
      rejects "5.0 CONNECT with Receive Maximum 0" MQTT50
        (ConnectPacket ((connectWith MQTT50) {connectProperties = noProps {propReceiveMaximum = Just 0}}))
        (InvalidProperties "CONNECT Properties"),
      rejects "5.0 CONNECT with Request Problem Information 2" MQTT50
        (ConnectPacket ((connectWith MQTT50) {connectProperties = noProps {propRequestProblemInformation = Just 2}}))
        (InvalidProperties "CONNECT Properties"),
      -- Packet identifiers (v3 [MQTT-2.3.1-1]; v5 [MQTT-2.2.1-3]).
      rejects "packet identifier 0" MQTT311
        (PubAckPacket (Ack (pid 0) (ReasonCode 0) noProps)) (InvalidPacketId PacketIdZero),
      -- Filters (v3 §4.7.1; v5 §4.8.2).
      rejects "topic filter with # not last" MQTT311
        (UnsubscribePacket (Unsubscribe (pid 1) noProps (plain "a/#/b" :| [])))
        (InvalidTopicFilter TopicFilterHashNotLast),
      rejects "empty topic filter" MQTT50
        (UnsubscribePacket (Unsubscribe (pid 1) noProps (plain "" :| [])))
        (InvalidTopicFilter TopicFilterEmpty),
      rejects "shared filter with an empty group" MQTT50
        (UnsubscribePacket (Unsubscribe (pid 1) noProps (SharedSubscription (SharedFilter "" (TopicFilter "a")) :| [])))
        (InvalidSharedFilter SharedGroupEmpty),
      rejects "3.1.1 subscription with No Local" MQTT311
        (SubscribePacket (Subscribe (pid 1) noProps (Subscription (plain "a") (SubscribeOptions AtMostOnce True False SendRetainedOnSubscribe) :| [])))
        (UnsupportedInV311 "Subscription Options"),
      -- SUBSCRIBE (v5 §3.8.2.1.2, [MQTT-3.8.3-4]).
      rejects "shared subscription with No Local" MQTT50
        (SubscribePacket (Subscribe (pid 1) noProps (Subscription (SharedSubscription (SharedFilter "g" (TopicFilter "a"))) (SubscribeOptions AtMostOnce True False SendRetainedOnSubscribe) :| [])))
        NoLocalOnSharedSubscription,
      rejects "Subscription Identifier 0 in SUBSCRIBE" MQTT50
        (SubscribePacket (Subscribe (pid 1) noProps {propSubscriptionIdentifiers = [0]} (sub (plain "a") AtMostOnce :| [])))
        (InvalidProperties "SUBSCRIBE Properties"),
      rejects "Subscription Identifier above 268,435,455 in SUBSCRIBE" MQTT50
        (SubscribePacket (Subscribe (pid 1) noProps {propSubscriptionIdentifiers = [268435456]} (sub (plain "a") AtMostOnce :| [])))
        (InvalidProperties "SUBSCRIBE Properties"),
      rejects "two Subscription Identifiers in SUBSCRIBE" MQTT50
        (SubscribePacket (Subscribe (pid 1) noProps {propSubscriptionIdentifiers = [1, 2]} (sub (plain "a") AtMostOnce :| [])))
        (InvalidProperties "SUBSCRIBE Properties"),
      rejects "3.1.1 UNSUBACK with reason codes" MQTT311
        (UnsubAckPacket (UnsubAck (pid 1) noProps [ReasonCode 0]))
        (UnsupportedInV311 "UNSUBACK Reason Codes"),
      -- A plain filter starting with $share/ is a shared subscription on 5.0
      -- (v5 §4.8.2, [MQTT-4.8.2-1], [MQTT-4.8.2-2], [MQTT-3.8.3-4]).
      rejects "5.0 SUBSCRIBE with a plain $share/ filter" MQTT50
        (SubscribePacket (Subscribe (pid 1) noProps (sub (plain "$share/g/a") AtMostOnce :| [])))
        (SharePrefixInPlainFilter "$share/g/a"),
      rejects "5.0 UNSUBSCRIBE with a plain $share/ filter" MQTT50
        (UnsubscribePacket (Unsubscribe (pid 1) noProps (plain "$share/g/a" :| [])))
        (SharePrefixInPlainFilter "$share/g/a"),
      accepts "3.1.1 SUBSCRIBE with a plain $share/ filter is an ordinary filter" MQTT311
        (SubscribePacket (Subscribe (pid 1) noProps (sub (plain "$share/g/a") AtMostOnce :| []))),
      accepts "3.1.1 UNSUBSCRIBE with a plain $share/ filter is an ordinary filter" MQTT311
        (UnsubscribePacket (Unsubscribe (pid 1) noProps (plain "$share/g/a" :| []))),
      -- Response Topic (v5 [MQTT-3.3.2-14], §3.1.3.2.6).
      rejects "PUBLISH Response Topic with +" MQTT50
        (publish ((msg "t" "" AtMostOnce False) {messageProperties = noProps {propResponseTopic = Just "r/+"}}))
        (WildcardInResponseTopic "PUBLISH Properties"),
      rejects "Will Response Topic with #" MQTT50
        (ConnectPacket (connectWith MQTT50) {connectWill = Just ((msg "w" "" AtMostOnce False) {messageProperties = noProps {propResponseTopic = Just "r/#"}})})
        (WildcardInResponseTopic "Will Properties"),
      accepts "PUBLISH Response Topic without wildcards" MQTT50
        (publish ((msg "t" "" AtMostOnce False) {messageProperties = noProps {propResponseTopic = Just "r/s"}})),
      -- Payload Format Indicator 1 needs a UTF-8 payload (v5 §3.3.2.3.2,
      -- §3.1.3.2.3).
      rejects "PUBLISH Payload Format Indicator 1 with a payload that is not UTF-8" MQTT50
        (publish ((msg "t" (ByteString.pack [0x61, 0xFF]) AtMostOnce False) {messageProperties = noProps {propPayloadFormatIndicator = Just 1}}))
        (PayloadNotUtf8 "Payload"),
      rejects "Will Payload Format Indicator 1 with a payload that is not UTF-8" MQTT50
        (ConnectPacket (connectWith MQTT50) {connectWill = Just ((msg "w" (ByteString.pack [0xC0, 0x80]) AtMostOnce False) {messageProperties = noProps {propPayloadFormatIndicator = Just 1}})})
        (PayloadNotUtf8 "Will Payload"),
      accepts "PUBLISH Payload Format Indicator 1 with a UTF-8 payload" MQTT50
        (publish ((msg "t" "caf\195\169" AtMostOnce False) {messageProperties = noProps {propPayloadFormatIndicator = Just 1}})),
      accepts "PUBLISH Payload Format Indicator 0 with a payload that is not UTF-8" MQTT50
        (publish ((msg "t" (ByteString.pack [0xFF]) AtMostOnce False) {messageProperties = noProps {propPayloadFormatIndicator = Just 0}}))
    ]
