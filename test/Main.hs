module Main (main) where

import Test.Tasty (defaultMain, testGroup)

import Client.Phase qualified
import Engine.Cases qualified
import Integration.Runtime qualified
import Integration.Suite qualified
import MQTT.Codec qualified
import MQTT.Core qualified
import MQTT.Engine qualified
import MQTT.Property qualified
import MQTT.ReasonCode qualified
import MQTT.Subscription qualified
import MQTT.Topic qualified

main :: IO ()
main = do
  integration <- Integration.Suite.tests
  defaultMain
    ( testGroup
        "MQTT"
        [ MQTT.Core.tests,
          MQTT.Property.tests,
          MQTT.ReasonCode.tests,
          MQTT.Topic.tests,
          MQTT.Subscription.tests,
          MQTT.Codec.tests,
          MQTT.Engine.tests,
          testGroup "LegacyEngine" [Engine.Cases.tests],
          Client.Phase.tests,
          Integration.Runtime.tests,
          integration
        ]
    )
