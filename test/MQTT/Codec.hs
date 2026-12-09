-- | Tests for "Network.MQTT.Codec": primitives, then properties, then whole
-- packets, each only if the one before passed.
module MQTT.Codec
  ( tests,
  )
where

import Test.Tasty (TestTree)

import MQTT.Codec.Packet qualified as Packet
import MQTT.Codec.Primitive qualified as Primitive
import MQTT.Codec.Property qualified as Property
import Test.Tree (stages)

tests :: TestTree
tests = stages "Codec" [Primitive.tests, Property.tests, Packet.tests]
