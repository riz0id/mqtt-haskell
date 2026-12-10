-- | Tests for "Network.MQTT.ReasonCode" and the CONNACK return code of
-- "Network.MQTT.Packet.ConnAck".
module MQTT.ReasonCode
  ( tests,
  )
where

import Test.Tasty (TestTree, testGroup)

import Test.Gen.Property (genReasonCode, genReturnCode)
import Test.Laws (laws)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "ReasonCode"
    [ laws "ReasonCode" genReasonCode,
      laws "ConnectReturnCode" genReturnCode
    ]
