{-# LANGUAGE OverloadedStrings #-}

-- | Benchmarks for the pure engine: the handshake, whole publish flows each
-- way, and single steps as the publishes in flight or waiting grow.
module MQTT.Engine
  ( benchmarks,
  )
where

import Control.Monad (guard)
import Criterion.Main (Benchmark, bgroup, env, nf)
import Data.Default (def)
import Nanotime (MonoTime (..))

import Bench.Fixtures
  ( ackOf,
    benchConfig,
    connAckFor,
    connected,
    connectedBy,
    connectFor,
    fixture,
    fresh,
    message,
    named,
    stepAll,
    versionName,
    versions,
  )
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Engine (Engine, step)
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Output (Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties (..))
import Network.MQTT.Property (MessageExpiryInterval (..), ReceiveMaximum (..))
import Network.MQTT.Topic (Topic)

benchmarks :: Benchmark
benchmarks =
  bgroup
    "Engine"
    [ bgroup "handshake" (map handshake versions),
      bgroup "publish" (map outboundFlows versions),
      bgroup "inbound" (map inboundFlows versions),
      bgroup "inflight" (map inflight [1, 100, 1000, 10000]),
      bgroup "tick" (map waiting [1, 100, 1000, 10000])
    ]

-- Flows -----------------------------------------------------------------------

handshake :: ProtocolVersion -> Benchmark
handshake version =
  flow
    (versionName version)
    (fresh version)
    [Command (CmdConnect (RequestId 0) (connectFor version)), Received (ConnAckPacket (connAckFor version))]

-- | A publish from the connected client, through to its last
-- acknowledgement.
outboundFlows :: ProtocolVersion -> Benchmark
outboundFlows version =
  bgroup
    (versionName version)
    [ flow "qos0" engine [publishing AtMostOnce],
      flow "qos1" engine [publishing AtLeastOnce, Received (PubAckPacket (ackOf 1))],
      flow "qos2" engine [publishing ExactlyOnce, Received (PubRecPacket (ackOf 1)), Received (PubCompPacket (ackOf 1))]
    ]
  where
    engine :: Engine
    engine = connected version

    publishing :: QoS -> Input
    publishing qos = Command (CmdPublish (RequestId 1) (message qos "21.5"))

-- | A publish from the server, through to the client's last acknowledgement.
inboundFlows :: ProtocolVersion -> Benchmark
inboundFlows version =
  bgroup
    (versionName version)
    [ flow "qos0" engine [Received (inbound AtMostOnce)],
      flow "qos1" engine [Received (inbound AtLeastOnce), Enqueued (PacketId 1)],
      flow "qos2" engine [Received (inbound ExactlyOnce), Enqueued (PacketId 1), Received (PubRelPacket (ackOf 1))]
    ]
  where
    engine :: Engine
    engine = connected version

    inbound :: QoS -> Packet
    inbound qos =
      PublishPacket (Publish False (PacketId 1 <$ guard (qos /= AtMostOnce)) (named (message qos "21.5")))

-- | The inputs, run from this engine.
flow :: String -> Engine -> [Input] -> Benchmark
flow name engine inputs = fixture name (checked name engine inputs `seq` (engine, inputs)) (nf (uncurry stepAll))

-- Scaling ---------------------------------------------------------------------

-- | A connected 5.0 engine with this many QoS 1 publishes in flight, and one
-- PUBACK, the last or the first, or one more publish. 'force' is the cost of
-- forcing the engine alone, which every other result includes.
inflight :: Int -> Benchmark
inflight n =
  env (pure engine) \e ->
    bgroup
      (show n)
      [ fixture "force" e (nf id),
        stepping "ack last" e (Received (PubAckPacket (ackOf (fromIntegral n)))),
        stepping "ack first" e (Received (PubAckPacket (ackOf 1))),
        stepping "publish" e (Command (CmdPublish (RequestId (fromIntegral n + 1)) (message AtLeastOnce "21.5")))
      ]
  where
    engine :: Engine
    engine =
      fst (checked "inflight" (connected MQTT50) [Command (CmdPublish (RequestId (fromIntegral i)) (message AtLeastOnce "21.5")) | i <- [1 .. n]])

-- | A connected 5.0 engine whose server allows one publish in flight, so
-- this many more wait, each with a Message Expiry Interval of 60 seconds. A
-- tick before any expires, and one after all have.
waiting :: Int -> Benchmark
waiting n =
  env (pure engine) \e ->
    bgroup
      (show n)
      [ fixture "force" e (nf id),
        steppingAt "keep" (MonoTime 1_000_000_000) e Tick,
        steppingAt "expire" (MonoTime 61_000_000_000) e Tick
      ]
  where
    engine :: Engine
    engine =
      fst (checked "tick" (connectedBy MQTT50 limited) [Command (CmdPublish (RequestId (fromIntegral i)) expiring) | i <- [0 .. n]])

    limited :: ConnAck
    limited = (connAckFor MQTT50) {connAckProperties = def {ConnAck.propReceiveMaximum = ReceiveMaximum 1}}

    expiring :: Message Topic PublishProperties
    expiring = (message AtLeastOnce "21.5") {messageProperties = def {propMessageExpiryInterval = MessageExpiryInterval 60}}

-- | One step of this input at time 0 from the engine.
stepping :: String -> Engine -> Input -> Benchmark
stepping name = steppingAt name (MonoTime 0)

steppingAt :: String -> MonoTime -> Engine -> Input -> Benchmark
steppingAt name now engine input = fixture name (settled name (stepped (engine, input)) `seq` (engine, input)) (nf stepped)
  where
    stepped :: (Engine, Input) -> (Engine, [Output])
    stepped (before, next) = step benchConfig now next before

-- Fixtures --------------------------------------------------------------------

-- | 'stepAll', which must not close the connection.
checked :: String -> Engine -> [Input] -> (Engine, [Output])
checked name engine = settled name . stepAll engine

-- | The result of steps that must not close the connection.
settled :: String -> (Engine, [Output]) -> (Engine, [Output])
settled name result@(_, outputs)
  | any closes outputs = error (name <> ": the engine closed the connection: " <> show outputs)
  | otherwise = result
  where
    closes :: Output -> Bool
    closes (Close _) = True
    closes _ = False
