-- | Generators for "Network.MQTT.Property", reason codes, and the property
-- records of each packet type (v5 §2.2.2.2, Table 2-4).
module Test.Gen.Property
  ( -- * Property values
    genPacketSize,
    genSessionExpiry,
    genKeepAlive,
    genMessageExpiry,
    genTopicAlias,
    genReceiveMaximum,
    genSubscriptionIdentifier,
    genReasonCode,
    genReturnCode,
    genRetainHandling,
    -- * Property records
    genConnectProperties,
    genWillProperties,
    genConnAckProperties,
    genPublishProperties,
    genSubscribeProperties,
    genUnsubscribeProperties,
    genDisconnectProperties,
    genAuthProperties,
    genAckProperties,
  )
where

import Data.ByteString qualified as ByteString
import Data.Text qualified as Text
import Hedgehog (Gen)
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range

import Network.MQTT.Packet.Ack (AckProperties (..))
import Network.MQTT.Packet.Auth (AuthProperties (..))
import Network.MQTT.Packet.ConnAck (ConnAckProperties (..), ConnectReturnCode)
import Network.MQTT.Packet.Connect (ConnectProperties (..), WillProperties (..))
import Network.MQTT.Packet.Disconnect (DisconnectProperties (..))
import Network.MQTT.Packet.Publish (PublishProperties (..))
import Network.MQTT.Packet.Subscribe (SubscribeProperties (..))
import Network.MQTT.Packet.Unsubscribe (UnsubscribeProperties (..))
import Network.MQTT.Property
  ( KeepAlive,
    MessageExpiryInterval (..),
    PacketSize,
    ReasonString (..),
    ReceiveMaximum,
    SessionExpiryInterval,
    SubscriptionIdentifier (NoSubscriptionIdentifier),
    TopicAlias (..),
    TopicAliasMaximum (..),
    WillDelayInterval (..),
  )
import Network.MQTT.Core (ClientId (..))
import Network.MQTT.ReasonCode (ReasonCode)
import Network.MQTT.Subscription (RetainHandling)
import Test.Gen.Core (boundedWord, enumerated, genQoS, genSmallBytes, genSmallText, genUserProperties)
import Test.Gen.Topic (genResponseTopic)

--------------------------------------------------------------------------------

genPacketSize :: Gen PacketSize
genPacketSize = boundedWord

genSessionExpiry :: Gen SessionExpiryInterval
genSessionExpiry = boundedWord

genKeepAlive :: Gen KeepAlive
genKeepAlive = boundedWord

-- | Absent, or any number of seconds.
genMessageExpiry :: Gen MessageExpiryInterval
genMessageExpiry =
  maybe NoMessageExpiryInterval MessageExpiryInterval
    <$> Gen.maybe (Gen.word32 (Range.exponential 0 maxBound))

genTopicAlias :: Gen TopicAlias
genTopicAlias = boundedWord

genReceiveMaximum :: Gen ReceiveMaximum
genReceiveMaximum = boundedWord

genSubscriptionIdentifier :: Gen SubscriptionIdentifier
genSubscriptionIdentifier = boundedWord

genReasonCode :: Gen ReasonCode
genReasonCode = enumerated

genReturnCode :: Gen ConnectReturnCode
genReturnCode = enumerated

genRetainHandling :: Gen RetainHandling
genRetainHandling = enumerated

--------------------------------------------------------------------------------

-- | Authentication Data goes only with an Authentication Method (v5
-- §3.1.2.11.10), so it is dropped when there is no method.
genAuthData :: Text.Text -> Gen ByteString.ByteString
genAuthData method = if Text.null method then pure ByteString.empty else genSmallBytes

genConnectProperties :: Gen ConnectProperties
genConnectProperties = do
  method <- genSmallText
  ConnectProperties
    <$> genSessionExpiry
    <*> pure method
    <*> genAuthData method
    <*> Gen.bool
    <*> Gen.bool
    <*> genReceiveMaximum
    <*> (TopicAliasMaximum <$> Gen.word16 (Range.exponential 0 maxBound))
    <*> genUserProperties
    <*> genPacketSize

genWillProperties :: Gen WillProperties
genWillProperties =
  WillProperties
    <$> Gen.bool
    <*> genMessageExpiry
    <*> Gen.maybe genSmallText
    <*> Gen.maybe genResponseTopic
    <*> Gen.maybe genSmallBytes
    <*> (WillDelayInterval <$> Gen.word32 (Range.exponential 0 maxBound))
    <*> genUserProperties

genConnAckProperties :: Gen ConnAckProperties
genConnAckProperties = do
  method <- genSmallText
  ConnAckProperties
    <$> Gen.maybe genSessionExpiry
    <*> (ClientId <$> genSmallText)
    <*> Gen.maybe genKeepAlive
    <*> pure method
    <*> genAuthData method
    <*> genSmallText
    <*> genSmallText
    <*> (ReasonString <$> Gen.maybe genSmallText)
    <*> genReceiveMaximum
    <*> (TopicAliasMaximum <$> Gen.word16 (Range.exponential 0 maxBound))
    <*> genQoS
    <*> Gen.bool
    <*> genUserProperties
    <*> genPacketSize
    <*> Gen.bool
    <*> Gen.bool
    <*> Gen.bool

-- | No Subscription Identifier: the engine refuses one in a PUBLISH it sends
-- (v5 [MQTT-3.3.4-6]).
genPublishProperties :: Gen PublishProperties
genPublishProperties =
  PublishProperties
    <$> Gen.bool
    <*> genMessageExpiry
    <*> Gen.maybe genSmallText
    <*> Gen.maybe genResponseTopic
    <*> Gen.maybe genSmallBytes
    <*> pure []
    <*> genUserProperties

genSubscribeProperties :: Gen SubscribeProperties
genSubscribeProperties =
  SubscribeProperties
    <$> Gen.choice [pure NoSubscriptionIdentifier, genSubscriptionIdentifier]
    <*> genUserProperties

genUnsubscribeProperties :: Gen UnsubscribeProperties
genUnsubscribeProperties = UnsubscribeProperties <$> genUserProperties

genDisconnectProperties :: Gen DisconnectProperties
genDisconnectProperties =
  DisconnectProperties
    <$> Gen.maybe genSessionExpiry
    <*> genSmallText
    <*> (ReasonString <$> Gen.maybe genSmallText)
    <*> genUserProperties

genAuthProperties :: Gen AuthProperties
genAuthProperties = do
  method <- genSmallText
  AuthProperties method
    <$> genAuthData method
    <*> (ReasonString <$> Gen.maybe genSmallText)
    <*> genUserProperties

genAckProperties :: Gen AckProperties
genAckProperties = AckProperties . ReasonString <$> Gen.maybe genSmallText <*> genUserProperties
