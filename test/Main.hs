module Main (main) where

import Test.Tasty (defaultMain, testGroup)

import MQTT.Client qualified
import MQTT.Codec qualified
import MQTT.Core qualified
import MQTT.Diagnostics qualified
import MQTT.Engine qualified
import MQTT.Mosquitto qualified
import MQTT.Property qualified
import MQTT.ReasonCode qualified
import MQTT.Session qualified
import MQTT.Subscription qualified
import MQTT.Topic qualified
import MQTT.Topic.TH qualified
import MQTT.Topic.Template qualified

main :: IO ()
main = do
  mosquitto <- MQTT.Mosquitto.tests
  defaultMain
    ( testGroup
        "MQTT"
        [ MQTT.Core.tests,
          MQTT.Property.tests,
          MQTT.ReasonCode.tests,
          MQTT.Diagnostics.tests,
          MQTT.Topic.tests,
          MQTT.Topic.Template.tests,
          MQTT.Topic.TH.tests,
          MQTT.Subscription.tests,
          MQTT.Codec.tests,
          MQTT.Session.tests,
          MQTT.Engine.tests,
          MQTT.Client.tests,
          mosquitto
        ]
    )
