{-# LANGUAGE OverloadedStrings #-}

-- | Benchmarks for "Network.MQTT.Client" over 'loopback': the whole
-- connection, and a publish or a receive through the engine and its threads.
-- Also the writer's batches, concatenated or filled into its buffer.
module MQTT.Client
  ( benchmarks,
  )
where

import Control.DeepSeq (NFData (..), rwhnf)
import Control.Monad (void)
import Criterion.Main (Benchmark, Benchmarkable, bench, bgroup, env, nf,
                       perBatchEnvWithCleanup, whnfIO)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Int (Int64)

import Bench.Fixtures (encoded, expect, fixture, message, publishOf,
                       publishWith)
import Bench.Transport (loopback)
import Network.MQTT.Client (Client, connect, disconnect, publish, receive)
import Network.MQTT.Client.ConnectOptions (connectOptions)
import Network.MQTT.Client.WriteBuffer (WriteBuffer, fillWriteBuffer,
                                        newWriteBuffer)
import Network.MQTT.Codec (encodeFrame)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Publish (Publish (..))

benchmarks :: Benchmark
benchmarks =
  bgroup
    "Client"
    [ bench "connect" (whnfIO (opened ByteString.empty >>= disconnect . connectionClient)),
      bgroup "publish" [bench (qosName qos) (connectedFor (const ByteString.empty) (\c -> publish (connectionClient c) (message qos "21.5"))) | qos <- [minBound .. maxBound]],
      bgroup "receive" [bench (qosName qos) (connectedFor (inbound qos) received) | qos <- [AtMostOnce, AtLeastOnce]],
      bgroup "batch" [bgroup name (map (batch size) [1, 10, 100]) | (name, size) <- [("4B", 4), ("4KiB", 4096)]]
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
inbound qos n = ByteString.concat [encoded MQTT50 (publishAt i) | i <- [0 .. n - 1]]
  where
    publishAt :: Int64 -> Packet
    publishAt i = case publishWith (message qos "21.5") of
      PublishPacket p | qos /= AtMostOnce -> PublishPacket p {publishPacketId = Just (PacketId (fromIntegral (i `mod` 65535 + 1)))}
      packet -> packet

-- | This many PUBLISH packets on 5.0 with payloads of this size, as the
-- writer's chunks: concatenated, or filled into a buffer that every run
-- reuses.
batch :: Int -> Int -> Benchmark
batch size n =
  bgroup
    (show n)
    [ fixture "concat" chunks (nf ByteString.concat),
      env (Filling chunks <$> newWriteBuffer) \filling ->
        bench "buffer" (whnfIO (fillWriteBuffer (fillingBuffer filling) (fillingChunks filling)))
    ]
  where
    chunks :: [ByteString]
    chunks = concat (replicate n (expect "encodeFrame" (encodeFrame MQTT50 (publishOf size))))

-- | The chunks of a batch, and the buffer they are filled into.
data Filling = Filling
  { fillingChunks :: [ByteString],
    fillingBuffer :: WriteBuffer
  }

-- | The buffer holds an 'Data.IORef.IORef', which has no normal form beyond
-- WHNF.
instance NFData Filling where
  rnf filling = rnf (fillingChunks filling)

qosName :: QoS -> String
qosName AtMostOnce  = "qos0"
qosName AtLeastOnce = "qos1"
qosName ExactlyOnce = "qos2"
