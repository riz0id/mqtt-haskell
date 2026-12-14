{-# LANGUAGE OverloadedStrings #-}

-- | Benchmarks for "Network.MQTT.Client" over 'loopback': the whole
-- connection, and a publish or a receive through the engine and its threads.
module MQTT.Client
  ( benchmarks,
  )
where

import Control.DeepSeq (NFData (..), rwhnf)
import Control.Monad (void)
import Criterion.Main (Benchmark, Benchmarkable, bench, bgroup,
                       perBatchEnvWithCleanup, whnfIO)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Int (Int64)

import Bench.Fixtures (encoded, message, publishWith)
import Bench.Transport (loopback)
import Network.MQTT.Client (Client, connect, disconnect, publish, receive)
import Network.MQTT.Client.ConnectOptions (connectOptions)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Publish (Publish (..))

benchmarks :: Benchmark
benchmarks =
  bgroup
    "Client"
    [ bench "connect" (whnfIO (opened ByteString.empty >>= disconnect . connectionClient)),
      bgroup "publish" [bench (qosName qos) (connectedFor (const ByteString.empty) (\c -> publish (connectionClient c) (message qos "21.5"))) | qos <- [minBound .. maxBound]],
      bgroup "receive" [bench (qosName qos) (connectedFor (inbound qos) received) | qos <- [AtMostOnce, AtLeastOnce]]
    ]
  where
    -- A connection for each batch, whose server holds back what it sends
    -- for a batch of this size until it is released.
    connectedFor :: NFData a => (Int64 -> ByteString) -> (Connection -> IO a) -> Benchmarkable
    connectedFor sent = perBatchEnvWithCleanup (opened . sent) (const (disconnect . connectionClient))

    -- The first receive of a batch releases the server's publishes, so the
    -- whole of their way to the application is measured.
    received :: Connection -> IO ()
    received c = connectionRelease c >> void (receive (connectionClient c))

-- | A client, and the action that releases what its server holds back.
data Connection = Connection
  { connectionClient  :: Client,
    connectionRelease :: IO ()
  }

-- | The fields hold STM variables and an action, which have no normal form
-- beyond WHNF.
instance NFData Connection where
  rnf = rwhnf

-- | A client connected over 'loopback' on 5.0, whose server holds back these
-- bytes.
opened :: ByteString -> IO Connection
opened sent = do
  (transport, release) <- loopback MQTT50 sent
  result <- connect (connectOptions MQTT50 "bench" transport)
  either (error . show) (\(client, _) -> pure (Connection client release)) result

-- | This many PUBLISH packets from the server at this QoS, each with its own
-- packet identifier.
inbound :: QoS -> Int64 -> ByteString
inbound qos n = ByteString.concat [encoded MQTT50 (publishOf i) | i <- [0 .. n - 1]]
  where
    publishOf :: Int64 -> Packet
    publishOf i = case publishWith (message qos "21.5") of
      PublishPacket p | qos /= AtMostOnce -> PublishPacket p {publishPacketId = Just (PacketId (fromIntegral (i `mod` 65535 + 1)))}
      packet -> packet

qosName :: QoS -> String
qosName AtMostOnce  = "qos0"
qosName AtLeastOnce = "qos1"
qosName ExactlyOnce = "qos2"
