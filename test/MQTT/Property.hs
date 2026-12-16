{-# LANGUAGE OverloadedStrings #-}

{- HLINT ignore "Monoid law, left identity" -}
{- HLINT ignore "Monoid law, right identity" -}

-- | Tests for "Network.MQTT.Property".
module MQTT.Property
  ( tests,
    -- * Properties
    prop_packetSizeWire,
    prop_messageExpiryRange,
    prop_receiveMaximumRange,
    prop_subscriptionIdentifierRange,
    prop_reasonStringMonoid,
    prop_jsonRejectsInvalid,
  )
where

import Data.Aeson (eitherDecode)
import Data.Either (isLeft)
import Data.Word (Word32)
import Hedgehog (Gen, Property, assert, forAll, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Property (Authentication, MessageExpiryInterval (..),
                              PacketSize (..), PropertyIdentifier,
                              ReasonString (..), ReceiveMaximum (..),
                              SubscriptionIdentifier (..), TopicAlias,
                              integralToMessageExpiryInterval,
                              integralToReceiveMaximum,
                              integralToSubscriptionIdentifier,
                              mkReceiveMaximum, mkSubscriptionIdentifier,
                              packetSizeToWord32, word32ToPacketSize)
import Test.Gen.Core (enumerated, genAround, genClientId, genQoS,
                      genSmallText)
import Test.Gen.Property (genAckProperties, genAuthProperties,
                          genAuthentication, genConnAckProperties,
                          genConnectProperties, genDisconnectProperties,
                          genKeepAlive, genMessageExpiry, genPacketSize,
                          genPublishProperties, genReceiveMaximum,
                          genSessionExpiry, genSubscribeProperties,
                          genSubscriptionIdentifier, genTopicAlias,
                          genUnsubscribeProperties, genWillProperties)
import Test.Gen.Topic (genTopicName)
import Test.Laws (jsonRoundTrip, laws)
import Test.Tree (prop)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Property"
    [ laws "PropertyIdentifier" (enumerated :: Gen PropertyIdentifier),
      laws "PacketSize" genPacketSize,
      laws "SessionExpiryInterval" genSessionExpiry,
      laws "KeepAlive" genKeepAlive,
      laws "MessageExpiryInterval" genMessageExpiry,
      laws "TopicAlias" genTopicAlias,
      laws "ReceiveMaximum" genReceiveMaximum,
      laws "SubscriptionIdentifier" genSubscriptionIdentifier,
      prop "packetSizeWire" prop_packetSizeWire,
      prop "messageExpiryRange" prop_messageExpiryRange,
      prop "receiveMaximumRange" prop_receiveMaximumRange,
      prop "subscriptionIdentifierRange" prop_subscriptionIdentifierRange,
      prop "reasonStringMonoid" prop_reasonStringMonoid,
      jsonTests
    ]

-- | Every type with a JSON instance round-trips, and invalid JSON is rejected.
jsonTests :: TestTree
jsonTests =
  testGroup
    "JSON"
    [ jsonRoundTrip "PropertyIdentifier" (enumerated :: Gen PropertyIdentifier),
      jsonRoundTrip "PacketSize" genPacketSize,
      jsonRoundTrip "SessionExpiryInterval" genSessionExpiry,
      jsonRoundTrip "KeepAlive" genKeepAlive,
      jsonRoundTrip "MessageExpiryInterval" genMessageExpiry,
      jsonRoundTrip "TopicAlias" genTopicAlias,
      jsonRoundTrip "ReceiveMaximum" genReceiveMaximum,
      jsonRoundTrip "SubscriptionIdentifier" genSubscriptionIdentifier,
      jsonRoundTrip "Authentication" genAuthentication,
      jsonRoundTrip "QoS" genQoS,
      jsonRoundTrip "ClientId" genClientId,
      jsonRoundTrip "Topic" genTopicName,
      jsonRoundTrip "AckProperties" genAckProperties,
      jsonRoundTrip "AuthProperties" genAuthProperties,
      jsonRoundTrip "ConnAckProperties" genConnAckProperties,
      jsonRoundTrip "ConnectProperties" genConnectProperties,
      jsonRoundTrip "WillProperties" genWillProperties,
      jsonRoundTrip "DisconnectProperties" genDisconnectProperties,
      jsonRoundTrip "PublishProperties" genPublishProperties,
      jsonRoundTrip "SubscribeProperties" genSubscribeProperties,
      jsonRoundTrip "UnsubscribeProperties" genUnsubscribeProperties,
      prop "jsonRejectsInvalid" prop_jsonRejectsInvalid
    ]

-- | Zero where the wire forbids it, an out-of-range Subscription Identifier,
-- and Authentication Data that is not base64, all fail to decode.
prop_jsonRejectsInvalid :: Property
prop_jsonRejectsInvalid = withTests 1 $ property do
  assert (isLeft (eitherDecode "0" :: Either String TopicAlias))
  assert (isLeft (eitherDecode "0" :: Either String ReceiveMaximum))
  assert (isLeft (eitherDecode "268435456" :: Either String SubscriptionIdentifier))
  assert (isLeft (eitherDecode "{\"propAuthenticationData\":\"!!\"}" :: Either String Authentication))

-- | On the wire 0 means no Maximum Packet Size; every other value is one.
prop_packetSizeWire :: Property
prop_packetSizeWire = withTests 1000 $ property do
  w <- forAll (Gen.word32 (Range.exponential 0 maxBound))
  packetSizeToWord32 (word32ToPacketSize w) === if w == 0 then Nothing else Just w
  word32ToPacketSize w === if w == 0 then PacketSizeUnspecified else PacketSize w

-- | A Message Expiry Interval is a Four Byte Integer (v5 §3.3.2.3.3).
prop_messageExpiryRange :: Property
prop_messageExpiryRange = withTests 1000 $ property do
  n <- forAll (genAround [0, 4294967295, 4294967296])
  integralToMessageExpiryInterval n
    === if 0 <= n && n <= toInteger (maxBound :: Word32)
      then Just (MessageExpiryInterval (fromInteger n))
      else Nothing

-- | Receive Maximum is 1 to 65,535; 0 is a Protocol Error (v5 §3.1.2.11.3).
prop_receiveMaximumRange :: Property
prop_receiveMaximumRange = withTests 1000 $ property do
  n <- forAll (genAround [0, 1, 65535, 65536])
  integralToReceiveMaximum n
    === if 1 <= n && n <= 65535 then Just (ReceiveMaximum (fromInteger n)) else Nothing
  w <- forAll (Gen.word16 (Range.exponential 0 maxBound))
  mkReceiveMaximum w === if w == 0 then Nothing else Just (ReceiveMaximum w)

-- | A Subscription Identifier is 1 to 268,435,455 (v5 §3.8.2.1.2).
prop_subscriptionIdentifierRange :: Property
prop_subscriptionIdentifierRange = withTests 1000 $ property do
  n <- forAll (genAround [0, 1, 268435455, 268435456])
  integralToSubscriptionIdentifier n
    === if 1 <= n && n <= 268435455 then Just (SubscriptionIdentifier (fromInteger n)) else Nothing
  w <- forAll (Gen.word32 (Range.exponential 0 maxBound))
  mkSubscriptionIdentifier w
    === if 1 <= w && w <= 268435455 then Just (SubscriptionIdentifier w) else Nothing

-- | 'NoReasonString' is the identity of joining reasons, and joining is
-- associative.
prop_reasonStringMonoid :: Property
prop_reasonStringMonoid = withTests 1000 $ property do
  a <- forAll genReason
  b <- forAll genReason
  c <- forAll genReason
  mempty <> a === a
  a <> mempty === a
  (a <> b) <> c === a <> (b <> c)
  where
    genReason :: Gen ReasonString
    genReason = ReasonString <$> Gen.maybe genSmallText
