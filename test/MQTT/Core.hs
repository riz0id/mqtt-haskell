{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Core".
module MQTT.Core
  ( tests,
    -- * Properties
    prop_qosWire,
    prop_packetIdRange,
    prop_clientIdValid,
    prop_clientIdLength,
  )
where

import Data.Text qualified as Text
import Data.Word (Word16)
import Hedgehog (Property, forAll, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Core (ClientId (..), ClientIdError (..), PacketId (..),
                          integralToPacketId, mkClientId, qosToWord8,
                          word16ToPacketId, word8ToQoS)
import Test.Gen.Core (genAround, genPacketId, genQoS, genVersion)
import Test.Laws (laws)
import Test.Tree (example, prop)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Core"
    [ laws "ProtocolVersion" genVersion,
      laws "QoS" genQoS,
      laws "PacketId" genPacketId,
      prop "qosWire" prop_qosWire,
      prop "packetIdRange" prop_packetIdRange,
      prop "clientIdValid" prop_clientIdValid,
      example "clientIdLength" prop_clientIdLength
    ]

-- | Only 0, 1 and 2 are QoS values on the wire, and each QoS has one.
prop_qosWire :: Property
prop_qosWire = withTests 1000 $ property do
  w <- forAll (Gen.word8 (Range.constant 0 maxBound))
  q <- forAll genQoS
  word8ToQoS w === if w <= 2 then Just (toEnum (fromIntegral w)) else Nothing
  word8ToQoS (qosToWord8 q) === Just q

-- | A packet identifier is 1 to 65,535 (v5 [MQTT-2.2.1-3]).
prop_packetIdRange :: Property
prop_packetIdRange = withTests 1000 $ property do
  n <- forAll (genAround [0, 1, 65535, 65536])
  integralToPacketId n === if 1 <= n && n <= 65535 then Just (PacketId (fromInteger n)) else Nothing
  w <- forAll (Gen.word16 (Range.exponential 0 maxBound))
  word16ToPacketId w === if w == 0 then Nothing else Just (PacketId (w :: Word16))

-- | Any string with no U+0000 is a client identifier, including the empty
-- string (v5 §3.1.3.1).
prop_clientIdValid :: Property
prop_clientIdValid = withTests 1000 $ property do
  t <- forAll (Text.concat <$> Gen.list (Range.linear 0 6) (Gen.element ["a", "é", "\0", "+"]))
  mkClientId t === if Text.elem '\0' t then Left ClientIdContainsNull else Right (ClientId t)

-- | The limit is 65,535 bytes of UTF-8, not characters (v5 [MQTT-1.5.4-3]).
prop_clientIdLength :: Property
prop_clientIdLength = property do
  mkClientId (Text.replicate 65535 "a") === Right (ClientId (Text.replicate 65535 "a"))
  mkClientId (Text.replicate 65536 "a") === Left (ClientIdTooLong 65536)
  mkClientId (Text.replicate 32768 "é") === Left (ClientIdTooLong 65536)
  mkClientId (Text.replicate 32767 "é" <> "a") === Right (ClientId (Text.replicate 32767 "é" <> "a"))
