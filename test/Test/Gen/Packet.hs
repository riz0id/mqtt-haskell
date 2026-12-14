{-# LANGUAGE LambdaCase #-}

-- | Packets that are valid for the protocol version they travel with.
module Test.Gen.Packet
  ( -- * Versioned
    Versioned (..),
    genVersioned,
    -- * Packets
    genPacket,
    genConnect,
    packetName,
    genMessage,
    genSubscribeOptions,
    -- * Builders
    message,
    subscription,
  )
where

import Control.DeepSeq (NFData)
import Data.ByteString (ByteString)
import Data.Data (Data)
import Data.Default (Default, def)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Text (Text)
import Data.Text.Encoding qualified as Text
import GHC.Generics (Generic)
import Hedgehog (Gen)
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range

import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Core (PacketId, ProtocolVersion (..), QoS (..))
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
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
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (RetainHandling (..), SubscribeOptions (..),
                                  Subscription (..), SubscriptionFilter (..))
import Network.MQTT.Topic (Topic, mkTopicName)
import Test.Gen.Core (genClientId, genPacketId, genQoS, genSmallBytes,
                      genSmallText, genVersion)
import Test.Gen.Property
import Test.Gen.Topic (genSubscriptionFilter, genTopicName)

--------------------------------------------------------------------------------

-- | A packet that is valid for the protocol version it travels with.
data Versioned = Versioned ProtocolVersion Packet
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

genVersioned :: Gen Versioned
genVersioned = do
  v <- genVersion
  Versioned v <$> genPacket v

-- | The packet type's name, for coverage labels.
packetName :: Packet -> String
packetName = \case
  ConnectPacket {} -> "CONNECT"
  ConnAckPacket {} -> "CONNACK"
  PublishPacket {} -> "PUBLISH"
  PubAckPacket {} -> "PUBACK"
  PubRecPacket {} -> "PUBREC"
  PubRelPacket {} -> "PUBREL"
  PubCompPacket {} -> "PUBCOMP"
  SubscribePacket {} -> "SUBSCRIBE"
  SubAckPacket {} -> "SUBACK"
  UnsubscribePacket {} -> "UNSUBSCRIBE"
  UnsubAckPacket {} -> "UNSUBACK"
  PingReqPacket -> "PINGREQ"
  PingRespPacket -> "PINGRESP"
  DisconnectPacket {} -> "DISCONNECT"
  AuthPacket {} -> "AUTH"

-- | A packet valid for the version: no properties and no 5.0-only values in
-- 3.1.1. Shrinks towards PINGREQ.
genPacket :: ProtocolVersion -> Gen Packet
genPacket v =
  Gen.choice $
    [ pure PingReqPacket,
      pure PingRespPacket,
      PubAckPacket <$> genAck,
      PubRecPacket <$> genAck,
      PubRelPacket <$> genAck,
      PubCompPacket <$> genAck,
      PublishPacket <$> genPublish,
      SubscribePacket <$> genSubscribe,
      SubAckPacket <$> genSubAck,
      UnsubscribePacket <$> genUnsubscribe,
      UnsubAckPacket <$> genUnsubAck,
      DisconnectPacket <$> genDisconnect,
      ConnAckPacket <$> genConnAck,
      ConnectPacket <$> genConnect v
    ]
      <> [AuthPacket <$> (Auth <$> genReasonCode <*> genAuthProperties) | v5]
  where
    v5 :: Bool
    v5 = v == MQTT50

    props :: Default p => Gen p -> Gen p
    props = forVersion v

    reason :: Gen ReasonCode
    reason = if v5 then genReasonCode else pure (ReasonCode 0)

    reasons :: Gen (NonEmpty ReasonCode)
    reasons = (:|) <$> genReasonCode <*> Gen.list (Range.linear 0 3) genReasonCode

    genAck = SomeAck <$> genPacketId <*> reason <*> props genAckProperties

    genPublish = publish <$> Gen.bool <*> genPacketId <*> genMessage Publish.propPayloadFormatIndicator (props genPublishProperties)

    genSubscribe =
      Subscribe
        <$> genPacketId
        <*> props genSubscribeProperties
        <*> nonEmpty (subscription <$> genSubscriptionFilter v <*> genSubscribeOptions v)

    genSubAck = SomeAck <$> genPacketId <*> reasons <*> props genAckProperties

    genUnsubscribe =
      Unsubscribe
        <$> genPacketId
        <*> props genUnsubscribeProperties
        <*> nonEmpty (genSubscriptionFilter v)

    genUnsubAck =
      SomeAck
        <$> genPacketId
        <*> (if v5 then reasons else pure (ReasonCode 0 :| []))
        <*> props genAckProperties

    genDisconnect = Disconnect <$> reason <*> props genDisconnectProperties

    genConnAck = do
      result <- if v5 then ConnAckV50 <$> genReasonCode else ConnAckV311 <$> genReturnCode
      -- A refusal has Session Present 0 [MQTT-3.2.2-4] [MQTT-3.2.2-6].
      present <- case result of
        ConnAckV311 ReturnAccepted -> Gen.bool
        ConnAckV50 (ReasonCode 0)  -> Gen.bool
        _                          -> pure False
      ConnAck present result <$> props genConnAckProperties

-- | Properties exist only in MQTT 5.0.
forVersion :: Default p => ProtocolVersion -> Gen p -> Gen p
forVersion v g = if v == MQTT50 then g else pure def

-- | A CONNECT valid for the version. In 3.1.1 a password needs a user name
-- (v3 [MQTT-3.1.2-22]).
genConnect :: ProtocolVersion -> Gen Connect
genConnect v =
  connect
    <$> Gen.bool
    <*> genKeepAlive
    <*> genClientId
    <*> Gen.maybe (genMessage Connect.propPayloadFormatIndicator (forVersion v genWillProperties))
    <*> Gen.maybe genSmallText
    <*> Gen.maybe genSmallBytes
    <*> forVersion v genConnectProperties
  where
    connect clean keepAlive cid will user pass =
      Connect v clean keepAlive cid will user (if v == MQTT50 then pass else user *> pass)

-- | One to four values.
nonEmpty :: Gen a -> Gen (NonEmpty a)
nonEmpty g = (:|) <$> g <*> Gen.list (Range.linear 0 3) g

-- | QoS 0 has no packet identifier and no DUP (v5 [MQTT-2.2.1-2],
-- [MQTT-3.3.1-2]).
publish :: Bool -> PacketId -> Message Topic Publish.PublishProperties -> Publish
publish dup pid m = case messageQoS m of
  AtMostOnce -> Publish False Nothing named
  _          -> Publish dup (Just pid) named
  where
    named :: Message PublishTopic Publish.PublishProperties
    named = m {messageTopic = Named (messageTopic m)}

-- | A message. When its properties set the Payload Format Indicator the
-- payload is UTF-8, as the encoder requires (v5 §3.3.2.3.2, §3.1.3.2.3).
genMessage :: (p -> Bool) -> Gen p -> Gen (Message Topic p)
genMessage utf8 genProps = do
  m <- Message <$> genTopicName <*> (Payload <$> genSmallBytes) <*> genQoS <*> Gen.bool <*> genProps
  text <- genSmallText
  pure if utf8 (messageProperties m) then m {messagePayload = Payload (Text.encodeUtf8 text)} else m

-- | Options valid for the version: 3.1.1 has only the maximum QoS.
genSubscribeOptions :: ProtocolVersion -> Gen SubscribeOptions
genSubscribeOptions MQTT311 = (\q -> SubscribeOptions q False False SendRetainedOnSubscribe) <$> genQoS
genSubscribeOptions MQTT50 = SubscribeOptions <$> genQoS <*> Gen.bool <*> Gen.bool <*> genRetainHandling

-- | A subscription. No Local on a shared subscription cannot be encoded (v5
-- [MQTT-3.8.3-4]), so it is dropped there.
subscription :: SubscriptionFilter -> SubscribeOptions -> Subscription
subscription f@SharedSubscription {} o = Subscription f o {subOptNoLocal = False}
subscription f o = Subscription f o

-- | A message with the default properties.
message :: Default p => Text -> ByteString -> QoS -> Bool -> Message Topic p
message topic payload qos retain = Message (either (error . show) id (mkTopicName topic)) (Payload payload) qos retain def
