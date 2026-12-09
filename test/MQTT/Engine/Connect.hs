{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Engine.Connect". The handshake is checked first:
-- every other engine test assumes it.
module MQTT.Engine.Connect
  ( tests,
    -- * Properties
    prop_handshake,
  )
where

import Data.Default (def)
import Hedgehog (Property, annotate, cover, failure, forAll, property, withTests, (===))
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Core (ProtocolVersion (..))
import Network.MQTT.Engine (ConnState (..), Engine (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Outcome (Outcome (..))
import Network.MQTT.Engine.Output (Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Test.Engine (Trace (..), acceptFor, opening, renderTraces, run)
import Test.Gen.Core (genVersion)
import Test.Gen.Packet (genConnect)
import Test.Gen.Property (genConnAckProperties)
import Test.Tree (prop, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests = testGroup "Connect" [prop "handshake" prop_handshake]

--------------------------------------------------------------------------------

-- | A CONNECT is sent as given and leaves the engine waiting; a CONNACK that
-- accepts it, with Session Present 0, the CONNECT's Authentication Method and
-- any limits, completes the request and opens the connection.
prop_handshake :: Property
prop_handshake = withTests 1000 $ property do
  spec "MQTT-3.1.0-1, MQTT-3.2.2-5, MQTT-4.12.0-5"
  version <- forAll genVersion
  connect <- forAll (genConnect version)
  limits <- forAll (if version == MQTT50 then genConnAckProperties else pure def)
  let method = Connect.propAuthenticationMethod (connectProperties connect)
      connAck = case version of
        MQTT311 -> acceptFor connect
        MQTT50 -> (acceptFor connect) {connAckProperties = limits {ConnAck.propAuthenticationMethod = method}}
      traces = run version (opening connect connAck)
  cover 30 "MQTT 3.1.1" (version == MQTT311)
  cover 10 "MQTT 5.0 with an Authentication Method" (version == MQTT50 && method /= mempty)
  annotate (renderTraces traces)
  case traces of
    [start, answer] -> do
      traceInput start === Command (CmdConnect (RequestId 0) connect)
      traceOutputs start === [Send (ConnectPacket connect)]
      engineConnState (traceEngine start) === Connecting
      traceOutputs answer === [Complete (RequestId 0) (ConnectResult connAck)]
      engineConnState (traceEngine answer) === Connected
    _ -> failure
