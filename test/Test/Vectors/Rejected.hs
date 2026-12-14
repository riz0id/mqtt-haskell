{-# LANGUAGE OverloadedStrings #-}

module Test.Vectors.Rejected
  ( tests,
  )
where

import Data.ByteString qualified as ByteString
import Data.List.NonEmpty (NonEmpty (..))
import Data.Text qualified as Text
import Test.Tasty (TestTree, testGroup)

import Data.Default (def)
import Network.MQTT.Codec
import Network.MQTT.Core (ClientId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Ack qualified as Ack
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Publish (Publish (..), PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.Packet.Subscribe qualified as Subscribe
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..))
import Network.MQTT.Property (Authentication (..), KeepAlive (..),
                              PropertyIdentifier (..), ReasonString (..),
                              ReceiveMaximum (..), SessionExpiryInterval (..),
                              SubscriptionIdentifier (..), TopicAlias (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription
import Network.MQTT.Topic (Topic, TopicNameError (..), WildcardError (..))
import Test.Vectors

publish :: Message Topic Publish.PublishProperties -> Packet
publish m = PublishPacket (Publish False Nothing m {messageTopic = Named (messageTopic m)})

connectWith :: ProtocolVersion -> Connect
connectWith v = Connect v True KeepAliveDisabled (ClientId "c") Nothing Nothing Nothing def

connectProps :: Connect.ConnectProperties
connectProps = def

willProps :: Connect.WillProperties
willProps = def

publishProps :: Publish.PublishProperties
publishProps = def

subscribeProps :: Subscribe.SubscribeProperties
subscribeProps = def

-- | A QoS 0 message to topic "t" with the given properties.
withProps :: p -> Message Topic p
withProps = msgWith "t" "" AtMostOnce False

tests :: TestTree
tests =
  testGroup
    "rejected"
    [
      rejects "property in 3.1.1 PUBLISH" MQTT311
        (publish (withProps publishProps {Publish.propContentType = Just "x"}))
        (UnsupportedInV311 "PUBLISH Properties"),
      rejects "property in 3.1.1 CONNECT" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectProperties = connectProps {Connect.propSessionExpiryInterval = SessionExpiryInterval 1}})
        (UnsupportedInV311 "CONNECT Properties"),
      rejects "property in 3.1.1 PUBACK" MQTT311
        (PubAckPacket (SomeAck (pid 1) (ReasonCode 0) (def :: Ack.AckProperties) {Ack.propReasonString = ReasonString (Just "r")}))
        (UnsupportedInV311 "PUBACK Properties"),
      rejects "PUBLISH with only a Topic Alias in 3.1.1" MQTT311
        (PublishPacket (Publish False Nothing (msg "t" "" AtMostOnce False) {messageTopic = AliasOnly (TopicAlias 1)}))
        (UnsupportedInV311 "Topic Alias"),
      rejects "property string of 65,536 bytes" MQTT50
        (ConnectPacket ((connectWith MQTT50) {connectProperties = connectProps {Connect.propAuthentication = def {propAuthenticationMethod = Text.replicate 65536 "a"}}}))
        (StringTooLong "Authentication Method" 65536),
      rejects "property string with U+0000" MQTT50
        (publish (withProps publishProps {Publish.propUserProperties = [("k", "a\0b")]}))
        (StringContainsNull "User Property"),
      rejects "AUTH in 3.1.1" MQTT311 (AuthPacket (Auth (ReasonCode 0) def)) (UnsupportedInV311 "AUTH packet"),
      rejects "non-zero reason code in 3.1.1 PUBACK" MQTT311
        (PubAckPacket (SomeAck (pid 1) (ReasonCode 0x10) def))
        (UnsupportedInV311 "PUBACK Reason Code"),
      rejects "CONNECT version differs from the encoding version" MQTT50
        (ConnectPacket (connectWith MQTT311))
        (VersionMismatch "CONNECT protocol version"),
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
        (StringTooLong "Client Identifier" 65536),
      rejects "U+0000 in a string" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectUserName = Just "a\0b"})
        (StringContainsNull "User Name"),
      rejects "binary over 65,535 bytes" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectUserName = Just "u", connectPassword = Just (ByteString.replicate 65536 0)})
        (BinaryTooLong "Password" 65536),
      rejects "password without user name in 3.1.1" MQTT311
        (ConnectPacket (connectWith MQTT311) {connectPassword = Just "p"})
        (UnsupportedInV311 "Password without User Name"),
      rejects "topic name with +" MQTT311
        (publish (msg "a/+" "" AtMostOnce False)) (InvalidTopicName (TopicNameWildcard PlusNotAllowed)),
      rejects "topic name with #" MQTT50
        (publish (msg "a/#" "" AtMostOnce False)) (InvalidTopicName (TopicNameWildcard HashNotAllowed)),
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
        (InvalidTopicName (TopicNameWildcard HashNotAllowed)),
      rejects "PUBLISH with Subscription Identifier 0" MQTT50
        (publish (withProps publishProps {Publish.propSubscriptionIdentifiers = [SubscriptionIdentifier 0]}))
        (EncodeViolation (InvalidPropertyValue PropSubscriptionIdentifier)),
      rejects "PUBLISH QoS 0 with a packet identifier" MQTT311
        (PublishPacket (Publish False (Just (pid 1)) (named (msg "t" "" AtMostOnce False))))
        (EncodeViolation Qos0PublishWithPacketId),
      rejects "PUBLISH QoS 1 without a packet identifier" MQTT50
        (PublishPacket (Publish False Nothing (named (msg "t" "" AtLeastOnce False))))
        (EncodeViolation Qos12PublishWithoutPacketId),
      rejects "PUBLISH DUP with QoS 0" MQTT311
        (PublishPacket (Publish True Nothing (named (msg "t" "" AtMostOnce False))))
        DupWithQoS0,
      rejects "5.0 CONNECT with Receive Maximum 0" MQTT50
        (ConnectPacket ((connectWith MQTT50) {connectProperties = connectProps {Connect.propReceiveMaximum = ReceiveMaximum 0}}))
        (EncodeViolation (InvalidPropertyValue PropReceiveMaximum)),
      rejects "5.0 CONNECT with Authentication Data and no Authentication Method" MQTT50
        (ConnectPacket ((connectWith MQTT50) {connectProperties = connectProps {Connect.propAuthentication = def {propAuthenticationData = "x"}}}))
        (EncodeViolation AuthDataWithoutMethod),
      accepts "5.0 CONNECT with Authentication Data and an Authentication Method" MQTT50
        (ConnectPacket ((connectWith MQTT50) {connectProperties = connectProps {Connect.propAuthentication = Authentication {propAuthenticationData = "x", propAuthenticationMethod = "m"}}})),
      rejects "packet identifier 0" MQTT311
        (PubAckPacket (SomeAck (pid 0) (ReasonCode 0) def)) (EncodeViolation PacketIdentifierZero),
      rejects "topic filter with # not last" MQTT311
        (UnsubscribePacket (Unsubscribe (pid 1) def (plain "a/#/b" :| [])))
        (InvalidTopicFilter (TopicFilterWildcard HashNotLast)),
      rejects "empty topic filter" MQTT50
        (UnsubscribePacket (Unsubscribe (pid 1) def (plain "" :| [])))
        (InvalidTopicFilter TopicFilterEmpty),
      rejects "shared filter with an empty group" MQTT50
        (UnsubscribePacket (Unsubscribe (pid 1) def (SharedSubscription (SharedFilter "" "a") :| [])))
        (InvalidSharedFilter SharedGroupEmpty),
      rejects "shared filter with U+0000 in the group" MQTT50
        (UnsubscribePacket (Unsubscribe (pid 1) def (SharedSubscription (SharedFilter "g\0" "a") :| [])))
        (InvalidSharedFilter SharedGroupContainsNull),
      rejects "3.1.1 SUBSCRIBE with a shared subscription" MQTT311
        (SubscribePacket (Subscribe (pid 1) def (sub (SharedSubscription (SharedFilter "g" "a")) AtMostOnce :| [])))
        (UnsupportedInV311 "Shared Subscription"),
      rejects "3.1.1 UNSUBSCRIBE with a shared subscription" MQTT311
        (UnsubscribePacket (Unsubscribe (pid 1) def (SharedSubscription (SharedFilter "g" "a") :| [])))
        (UnsupportedInV311 "Shared Subscription"),
      rejects "3.1.1 subscription with No Local" MQTT311
        (SubscribePacket (Subscribe (pid 1) def (Subscription (plain "a") (SubscribeOptions AtMostOnce True False SendRetainedOnSubscribe) :| [])))
        (UnsupportedInV311 "Subscription Options"),
      rejects "shared subscription with No Local" MQTT50
        (SubscribePacket (Subscribe (pid 1) def (Subscription (SharedSubscription (SharedFilter "g" "a")) (SubscribeOptions AtMostOnce True False SendRetainedOnSubscribe) :| [])))
        (EncodeViolation SharedSubscriptionWithNoLocal),
      rejects "Subscription Identifier above 268,435,455 in SUBSCRIBE" MQTT50
        (SubscribePacket (Subscribe (pid 1) subscribeProps {Subscribe.propSubscriptionIdentifier = SubscriptionIdentifier 268435456} (sub (plain "a") AtMostOnce :| [])))
        (EncodeViolation (InvalidPropertyValue PropSubscriptionIdentifier)),
      rejects "5.0 SUBSCRIBE with a plain $share/ filter" MQTT50
        (SubscribePacket (Subscribe (pid 1) def (sub (plain "$share/g/a") AtMostOnce :| [])))
        (SharePrefixInPlainFilter "$share/g/a"),
      rejects "5.0 UNSUBSCRIBE with a plain $share/ filter" MQTT50
        (UnsubscribePacket (Unsubscribe (pid 1) def (plain "$share/g/a" :| [])))
        (SharePrefixInPlainFilter "$share/g/a"),
      accepts "3.1.1 SUBSCRIBE with a plain $share/ filter is an ordinary filter" MQTT311
        (SubscribePacket (Subscribe (pid 1) def (sub (plain "$share/g/a") AtMostOnce :| []))),
      accepts "3.1.1 UNSUBSCRIBE with a plain $share/ filter is an ordinary filter" MQTT311
        (UnsubscribePacket (Unsubscribe (pid 1) def (plain "$share/g/a" :| []))),
      rejects "PUBLISH Response Topic with +" MQTT50
        (publish (withProps publishProps {Publish.propResponseTopic = Just (rawTopicName "r/+")}))
        (InvalidResponseTopic (TopicNameWildcard PlusNotAllowed)),
      rejects "Will Response Topic with #" MQTT50
        (ConnectPacket (connectWith MQTT50) {connectWill = Just (msgWith "w" "" AtMostOnce False willProps {Connect.propResponseTopic = Just (rawTopicName "r/#")})})
        (InvalidResponseTopic (TopicNameWildcard HashNotAllowed)),
      accepts "PUBLISH Response Topic without wildcards" MQTT50
        (publish (withProps publishProps {Publish.propResponseTopic = Just "r/s"})),
      rejects "PUBLISH Payload Format Indicator 1 with a payload that is not UTF-8" MQTT50
        (publish (msgWith "t" (ByteString.pack [0x61, 0xFF]) AtMostOnce False publishProps {Publish.propPayloadFormatIndicator = True}))
        (PayloadNotUtf8 "Payload"),
      rejects "Will Payload Format Indicator 1 with a payload that is not UTF-8" MQTT50
        (ConnectPacket (connectWith MQTT50) {connectWill = Just (msgWith "w" (ByteString.pack [0xC0, 0x80]) AtMostOnce False willProps {Connect.propPayloadFormatIndicator = True})})
        (PayloadNotUtf8 "Will Payload"),
      accepts "PUBLISH Payload Format Indicator 1 with a UTF-8 payload" MQTT50
        (publish (msgWith "t" "caf\195\169" AtMostOnce False publishProps {Publish.propPayloadFormatIndicator = True})),
      accepts "PUBLISH Payload Format Indicator 0 with a payload that is not UTF-8" MQTT50
        (publish (msgWith "t" (ByteString.pack [0xFF]) AtMostOnce False publishProps {Publish.propPayloadFormatIndicator = False}))
    ]
