{-# LANGUAGE OverloadedStrings #-}

-- | Shared helpers and generators for the codec tests.
module Codec.Gen
  ( -- * Versioned
    Versioned (..),
    -- * Generators
    genPacket,
    Props (..),
    -- * Helpers
    bytes,
    str,
    eq,
    msg,
    msgWith,
    pid,
    sub,
    plain,
  )
where

import Data.ByteString (ByteString)
import qualified Data.ByteString as ByteString
import Data.Char (ord)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (fromMaybe, isNothing)
import Data.Text (Text)
import qualified Data.Text as Text
import qualified Data.Text.Encoding as Text
import Data.Word (Word8)
import Test.QuickCheck
import Test.Tasty (TestTree)
import Test.Tasty.QuickCheck (testProperty)

import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Codec.Property
  ( ackFromEntries,
    authFromEntries,
    connAckFromEntries,
    connectFromEntries,
    disconnectFromEntries,
    publishFromEntries,
    subscribeFromEntries,
    unsubscribeFromEntries,
    willFromEntries,
  )
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet
import Network.MQTT.Packet.Ack (AckProperties, SomeAck (..))
import Network.MQTT.Packet.Ack qualified as Ack
import Network.MQTT.Packet.Auth (Auth (..), AuthProperties)
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckProperties, ConnAckResult (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect (..), ConnectProperties, WillProperties)
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect (Disconnect (..), DisconnectProperties)
import Network.MQTT.Packet.Disconnect qualified as Disconnect
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties)
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe (Subscribe (..), SubscribeProperties)
import Network.MQTT.Packet.Subscribe qualified as Subscribe
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..), UnsubscribeProperties)
import Network.MQTT.Packet.Unsubscribe qualified as Unsubscribe
import Network.MQTT.PacketId (PacketId (..))
import Network.MQTT.Property
  ( KeepAlive (..),
    MessageExpiryInterval (..),
    PacketSize (..),
    ReceiveMaximum (..),
    SessionExpiryInterval (..),
    TopicAlias (..),
    integralToSubscriptionIdentifier,
  )
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription
import Network.MQTT.SubscriptionFilter
import Network.MQTT.TopicName (TopicName (..))

-- Versioned -------------------------------------------------------------------

-- | A packet that is valid for the protocol version it travels with.
data Versioned = Versioned ProtocolVersion Packet
  deriving stock (Eq, Show)

instance Arbitrary Versioned where
  arbitrary = do
    v <- elements [MQTT311, MQTT50]
    Versioned v <$> genPacket v

-- Helpers ---------------------------------------------------------------------

bytes :: [Word8] -> ByteString
bytes = ByteString.pack

-- | ASCII bytes of a string.
str :: String -> [Word8]
str = map (fromIntegral . ord)

-- | A property that holds once: equality of two values.
eq :: (Eq a, Show a) => String -> a -> a -> TestTree
eq name a b = testProperty name (once (a === b))

-- | The properties of a packet type: the default record, and a generator for
-- the properties Table 2-4 allows there (v5 §2.2.2.2).
class Props p where
  noProps :: p
  genProps :: Gen p

fromEntries :: Show e => Either e a -> a
fromEntries = either (error . show) id

instance Props ConnectProperties where
  noProps = fromEntries (connectFromEntries [])
  genProps = do
    -- Authentication Data goes only with an Authentication Method (v5
    -- §3.1.2.11.10).
    method <- smallText
    authData <- if Text.null method then pure ByteString.empty else smallBytes
    Connect.ConnectProperties
      <$> (SessionExpiryInterval <$> arbitrary)
      <*> pure method
      <*> pure authData
      <*> arbitrary
      <*> arbitrary
      <*> (ReceiveMaximum <$> choose (1, maxBound))
      <*> arbitrary
      <*> genUsers
      <*> (PacketSize <$> arbitrary)

instance Props WillProperties where
  noProps = fromEntries (willFromEntries [])
  genProps =
    Connect.WillProperties
      <$> arbitrary
      <*> genExpiry
      <*> maybeG smallText
      <*> maybeG genResponseTopic
      <*> maybeG smallBytes
      <*> arbitrary
      <*> genUsers

instance Props ConnAckProperties where
  noProps = fromEntries (connAckFromEntries [])
  genProps =
    ConnAck.ConnAckProperties
      <$> maybeG (SessionExpiryInterval <$> orZero)
      <*> smallText
      <*> maybeG (KeepAlive <$> orZero)
      <*> smallText
      <*> smallBytes
      <*> smallText
      <*> smallText
      <*> smallText
      <*> (ReceiveMaximum <$> choose (1, maxBound))
      <*> arbitrary
      <*> elements [AtMostOnce, AtLeastOnce, ExactlyOnce]
      <*> arbitrary
      <*> genUsers
      <*> (PacketSize <$> arbitrary)
      <*> arbitrary
      <*> arbitrary
      <*> arbitrary

-- | No Subscription Identifier: the encoder refuses one in a PUBLISH it sends
-- (v5 [MQTT-3.3.4-6]).
instance Props PublishProperties where
  noProps = fromEntries (publishFromEntries [])
  genProps =
    Publish.PublishProperties
      <$> arbitrary
      <*> genExpiry
      <*> maybeG smallText
      <*> maybeG genResponseTopic
      <*> maybeG smallBytes
      <*> pure []
      <*> frequency [(1, pure NoTopicAlias), (2, TopicAlias <$> choose (1, maxBound))]
      <*> genUsers

instance Props SubscribeProperties where
  noProps = fromEntries (subscribeFromEntries [])
  genProps =
    Subscribe.SubscribeProperties
      <$> maybeG (fromMaybe minBound . integralToSubscriptionIdentifier <$> choose (1 :: Int, 268435455))
      <*> genUsers

instance Props UnsubscribeProperties where
  noProps = fromEntries (unsubscribeFromEntries [])
  genProps = Unsubscribe.UnsubscribeProperties <$> genUsers

instance Props DisconnectProperties where
  noProps = fromEntries (disconnectFromEntries [])
  genProps =
    Disconnect.DisconnectProperties
      <$> maybeG (SessionExpiryInterval <$> orZero)
      <*> smallText
      <*> maybeG smallText
      <*> genUsers

instance Props AuthProperties where
  noProps = fromEntries (authFromEntries [])
  genProps =
    Auth.AuthProperties
      <$> smallText
      <*> smallBytes
      <*> maybeG smallText
      <*> genUsers

instance Props AckProperties where
  noProps = fromEntries (ackFromEntries [])
  genProps = Ack.AckProperties <$> maybeG smallText <*> genUsers

pid :: Int -> PacketId
pid = PacketId . fromIntegral

msg :: Props p => Text -> ByteString -> QoS -> Bool -> Message p
msg t p q r = msgWith t p q r noProps

msgWith :: Text -> ByteString -> QoS -> Bool -> p -> Message p
msgWith t p q r = Message (TopicName t) (Payload p) q r

plain :: Text -> SubscriptionFilter
plain = PlainFilter . TopicFilter

sub :: SubscriptionFilter -> QoS -> Subscription
sub f q = Subscription f (SubscribeOptions q False False SendRetainedOnSubscribe)

-- Generators ------------------------------------------------------------------

smallText :: Gen Text
smallText = Text.pack . filter (/= '\0') <$> resize 6 arbitrary

smallBytes :: Gen ByteString
smallBytes = ByteString.pack <$> resize 8 arbitrary

maybeG :: Gen a -> Gen (Maybe a)
maybeG g = frequency [(1, pure Nothing), (2, Just <$> g)]

-- | Zero often: where a property may be absent, an explicit 0 is a value of
-- its own.
orZero :: (Arbitrary a, Num a) => Gen a
orZero = frequency [(1, pure 0), (2, arbitrary)]

genUsers :: Gen [(Text, Text)]
genUsers = resize 3 (listOf ((,) <$> smallText <*> smallText))

genExpiry :: Gen MessageExpiryInterval
genExpiry = MessageExpiryInterval <$> maybeG arbitrary

-- | A Response Topic has no wildcards (v5 [MQTT-3.3.2-14]).
genResponseTopic :: Gen Text
genResponseTopic = Text.filter (`notElem` ("+#" :: String)) <$> smallText

genTopic :: Gen TopicName
genTopic = do
  t <- Text.filter (`notElem` ("+#" :: String)) <$> smallText
  pure (TopicName (if Text.null t then "t" else t))

genQoS :: Gen QoS
genQoS = elements [minBound .. maxBound]

genPid :: Gen PacketId
genPid = PacketId <$> choose (1, maxBound)

genReason :: Gen ReasonCode
genReason = ReasonCode <$> arbitrary

genTopicFilter :: Gen TopicFilter
genTopicFilter = do
  n <- choose (1, 3)
  levels <- vectorOf n (elements ["a", "b", "sport", "$SYS", "+"])
  hash <- arbitrary
  pure (TopicFilter (Text.intercalate "/" (levels ++ ["#" | hash])))

genFilter :: ProtocolVersion -> Gen SubscriptionFilter
genFilter MQTT311 = PlainFilter <$> genTopicFilter
genFilter MQTT50 =
  oneof
    [ PlainFilter <$> genTopicFilter,
      SharedSubscription <$> (SharedFilter <$> elements ["g", "grp"] <*> genTopicFilter)
    ]

-- Properties exist only in MQTT 5.0.
genPropsV :: Props p => ProtocolVersion -> Gen p
genPropsV MQTT311 = pure noProps
genPropsV MQTT50 = genProps

-- | A message valid for the version. With Payload Format Indicator 1 the
-- payload is UTF-8, as the encoder requires (v5 §3.3.2.3.2, §3.1.3.2.3).
genMessage :: Props p => (p -> Bool) -> ProtocolVersion -> Gen (Message p)
genMessage utf8 v = do
  props <- genPropsV v
  payload <-
    if utf8 props
      then Text.encodeUtf8 <$> smallText
      else smallBytes
  Message <$> genTopic <*> pure (Payload payload) <*> genQoS <*> arbitrary <*> pure props

-- | A packet valid for the version: no properties or 5.0-only values in 3.1.1.
genPacket :: ProtocolVersion -> Gen Packet
genPacket v =
  oneof $
    [ ConnectPacket <$> genConnect,
      ConnAckPacket <$> genConnAck,
      PublishPacket <$> genPublish,
      PubAckPacket <$> genAck,
      PubRecPacket <$> genAck,
      PubRelPacket <$> genAck,
      PubCompPacket <$> genAck,
      SubscribePacket <$> genSubscribe,
      SubAckPacket <$> genSubAck,
      UnsubscribePacket <$> genUnsubscribe,
      UnsubAckPacket <$> genUnsubAck,
      pure PingReqPacket,
      pure PingRespPacket,
      DisconnectPacket <$> genDisconnect
    ]
      ++ [AuthPacket <$> (Auth <$> genReason <*> genProps) | v == MQTT50]
  where
    v5 = v == MQTT50
    props :: Props p => Gen p
    props = genPropsV v
    genConnect = do
      user <- maybeG smallText
      pass <- if v == MQTT311 && isNothing user then pure Nothing else maybeG smallBytes
      Connect v <$> arbitrary <*> (KeepAlive <$> arbitrary) <*> (ClientId <$> smallText)
        <*> maybeG (genMessage Connect.propPayloadFormatIndicator v) <*> pure user <*> pure pass <*> props
    genConnAck =
      ConnAck <$> arbitrary
        <*> (if v5 then ConnAckV50 <$> genReason else ConnAckV311 . toEnum <$> choose (0, 255))
        <*> props
    genPublish = do
      m <- genMessage Publish.propPayloadFormatIndicator v
      let q = messageQoS m
      dup <- if q == AtMostOnce then pure False else arbitrary
      i <- if q == AtMostOnce then pure Nothing else Just <$> genPid
      pure (Publish dup i m)
    genAck = SomeAck <$> genPid <*> (if v5 then genReason else pure (ReasonCode 0)) <*> props
    genSubscribe = do
      n <- choose (0, 3)
      Subscribe <$> genPid <*> props
        <*> ((:|) <$> genSub <*> vectorOf n genSub)
    -- No Local on a shared subscription cannot be encoded (v5 [MQTT-3.8.3-4]).
    genSub = do
      f <- genFilter v
      o <- genOpts
      pure $ case f of
        SharedSubscription _ -> Subscription f o {subOptNoLocal = False}
        PlainFilter _ -> Subscription f o
    genOpts
      | v5 = SubscribeOptions <$> genQoS <*> arbitrary <*> arbitrary <*> elements [minBound .. maxBound]
      | otherwise = (\q -> SubscribeOptions q False False SendRetainedOnSubscribe) <$> genQoS
    genSubAck = SomeAck <$> genPid <*> genReasons <*> props
    genUnsubscribe = do
      n <- choose (0, 3)
      Unsubscribe <$> genPid <*> props
        <*> ((:|) <$> genFilter v <*> vectorOf n (genFilter v))
    genUnsubAck =
      SomeAck <$> genPid <*> (if v5 then genReasons else pure (ReasonCode 0 :| [])) <*> props
    genReasons = (:|) <$> genReason <*> resize 3 (listOf genReason)
    genDisconnect =
      Disconnect <$> (if v5 then genReason else pure (ReasonCode 0)) <*> props
