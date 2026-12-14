module Main (main) where

import Criterion.Main (defaultMain)

import MQTT.Client qualified
import MQTT.Codec qualified
import MQTT.Codec.Primitive qualified
import MQTT.Engine qualified
import MQTT.Session qualified
import MQTT.Topic qualified

main :: IO ()
main =
  defaultMain
    [ MQTT.Codec.Primitive.benchmarks,
      MQTT.Topic.benchmarks,
      MQTT.Codec.benchmarks,
      MQTT.Session.benchmarks,
      MQTT.Engine.benchmarks,
      MQTT.Client.benchmarks
    ]
