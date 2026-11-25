{-# LANGUAGE OverloadedStrings #-}

-- | Shared helpers and generators for the codec tests.
module Codec.Gen
  ( -- * Versioned
    Versioned (..),
    -- * Generators
    genPacket,
    genProps,
    -- * Helpers
    bytes,
    str,
    eq,
    msg,
    pid,
    noProps,
    sub,
    plain,
  )
where

import Data.ByteString (ByteString)
import qualified Data.ByteString as ByteString
import Data.Char (ord)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (isNothing)
import Data.Text (Text)
import qualified Data.Text as Text
import qualified Data.Text.Encoding as Text
import Data.Word (Word8)
import Test.QuickCheck
import Test.Tasty (TestTree)
import Test.Tasty.QuickCheck (testProperty)

import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Codec.Property (PropertyContext (..), emptyProperties)
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.ConnAckResult (ConnAckResult (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.PacketId (PacketId (..))
import Network.MQTT.Property (Properties (..))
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

noProps :: Properties
noProps = emptyProperties

pid :: Int -> PacketId
pid = PacketId . fromIntegral

msg :: Text -> ByteString -> QoS -> Bool -> Message
msg t p q r = Message (TopicName t) (Payload p) q r emptyProperties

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

-- | A property set valid in the context, built from a random subset of the
-- properties Table 2-4 allows there (v5 §2.2.2.2).
genProps :: PropertyContext -> Gen Properties
genProps ctx = do
  fs <- mapM (\g -> frequency [(3, pure id), (1, g)]) [g | (cs, g) <- fields, ctx `elem` cs]
  pure (foldl (flip ($)) emptyProperties fs)
  where
    pubWill = [ForPublish, ForWill]
    fields :: [([PropertyContext], Gen (Properties -> Properties))]
    fields =
      [ (pubWill, (\x p -> p {propPayloadFormatIndicator = Just x}) <$> elements [0, 1]),
        (pubWill, (\x p -> p {propMessageExpiryInterval = Just x}) <$> arbitrary),
        (pubWill, (\x p -> p {propContentType = Just x}) <$> smallText),
        -- A Response Topic has no wildcards (v5 [MQTT-3.3.2-14]).
        (pubWill, (\x p -> p {propResponseTopic = Just x}) . Text.filter (`notElem` ("+#" :: String)) <$> smallText),
        (pubWill, (\x p -> p {propCorrelationData = Just x}) <$> smallBytes),
        ([ForSubscribe], (\x p -> p {propSubscriptionIdentifiers = [x]}) <$> choose (1, 268435455)),
        ([ForConnect, ForConnack, ForDisconnect], (\x p -> p {propSessionExpiryInterval = Just x}) <$> arbitrary),
        ([ForConnack], (\x p -> p {propAssignedClientIdentifier = Just x}) <$> smallText),
        ([ForConnack], (\x p -> p {propServerKeepAlive = Just x}) <$> arbitrary),
        ([ForConnect, ForConnack, ForAuth], (\x p -> p {propAuthenticationMethod = Just x}) <$> smallText),
        ([ForConnect, ForConnack, ForAuth], (\x p -> p {propAuthenticationData = Just x}) <$> smallBytes),
        ([ForConnect], (\x p -> p {propRequestProblemInformation = Just x}) <$> elements [0, 1]),
        ([ForWill], (\x p -> p {propWillDelayInterval = Just x}) <$> arbitrary),
        ([ForConnect], (\x p -> p {propRequestResponseInformation = Just x}) <$> elements [0, 1]),
        ([ForConnack], (\x p -> p {propResponseInformation = Just x}) <$> smallText),
        ([ForConnack, ForDisconnect], (\x p -> p {propServerReference = Just x}) <$> smallText),
        ([ForConnack, ForPublishAck, ForSuback, ForUnsuback, ForDisconnect, ForAuth], (\x p -> p {propReasonString = Just x}) <$> smallText),
        ([ForConnect, ForConnack], (\x p -> p {propReceiveMaximum = Just x}) <$> choose (1, maxBound)),
        ([ForConnect, ForConnack], (\x p -> p {propTopicAliasMaximum = Just x}) <$> arbitrary),
        ([ForPublish], (\x p -> p {propTopicAlias = Just x}) <$> choose (1, maxBound)),
        ([ForConnack], (\x p -> p {propMaximumQoS = Just x}) <$> elements [0, 1]),
        ([ForConnack], (\x p -> p {propRetainAvailable = Just x}) <$> elements [0, 1]),
        ([minBound .. maxBound], (\x p -> p {propUserProperties = x}) <$> resize 3 (listOf ((,) <$> smallText <*> smallText))),
        ([ForConnect, ForConnack], (\x p -> p {propMaximumPacketSize = Just x}) <$> choose (1, maxBound)),
        ([ForConnack], (\x p -> p {propWildcardSubscriptionAvailable = Just x}) <$> elements [0, 1]),
        ([ForConnack], (\x p -> p {propSubscriptionIdentifierAvailable = Just x}) <$> elements [0, 1]),
        ([ForConnack], (\x p -> p {propSharedSubscriptionAvailable = Just x}) <$> elements [0, 1])
      ]

-- Properties exist only in MQTT 5.0.
genPropsV :: ProtocolVersion -> PropertyContext -> Gen Properties
genPropsV MQTT311 _ = pure emptyProperties
genPropsV MQTT50 ctx = genProps ctx

-- | A message valid for the version. With Payload Format Indicator 1 the
-- payload is UTF-8, as the encoder requires (v5 §3.3.2.3.2, §3.1.3.2.3).
genMessage :: ProtocolVersion -> PropertyContext -> Gen Message
genMessage v ctx = do
  props <- genPropsV v ctx
  payload <-
    if propPayloadFormatIndicator props == Just 1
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
      ++ [AuthPacket <$> (Auth <$> genReason <*> genProps ForAuth) | v == MQTT50]
  where
    v5 = v == MQTT50
    props = genPropsV v
    genConnect = do
      user <- maybeG smallText
      pass <- if v == MQTT311 && isNothing user then pure Nothing else maybeG smallBytes
      Connect v <$> arbitrary <*> arbitrary <*> (ClientId <$> smallText)
        <*> maybeG (genMessage v ForWill) <*> pure user <*> pure pass <*> props ForConnect
    genConnAck =
      ConnAck <$> arbitrary
        <*> (if v5 then ConnAckV50 <$> genReason else ConnAckV311 . toEnum <$> choose (0, 255))
        <*> props ForConnack
    genPublish = do
      m <- genMessage v ForPublish
      let q = messageQoS m
      dup <- if q == AtMostOnce then pure False else arbitrary
      i <- if q == AtMostOnce then pure Nothing else Just <$> genPid
      pure (Publish dup i m)
    genAck = Ack <$> genPid <*> (if v5 then genReason else pure (ReasonCode 0)) <*> props ForPublishAck
    genSubscribe = do
      n <- choose (0, 3)
      Subscribe <$> genPid <*> props ForSubscribe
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
    genSubAck = SubAck <$> genPid <*> props ForSuback <*> resize 4 (listOf genReason)
    genUnsubscribe = do
      n <- choose (0, 3)
      Unsubscribe <$> genPid <*> props ForUnsubscribe
        <*> ((:|) <$> genFilter v <*> vectorOf n (genFilter v))
    genUnsubAck =
      UnsubAck <$> genPid <*> props ForUnsuback
        <*> (if v5 then resize 4 (listOf genReason) else pure [])
    genDisconnect =
      Disconnect <$> (if v5 then genReason else pure (ReasonCode 0)) <*> props ForDisconnect
