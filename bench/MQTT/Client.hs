{-# LANGUAGE OverloadedStrings #-}

-- | Benchmarks for "Network.MQTT.Client" over 'loopback': the whole
-- connection, and a publish or a receive through the engine and its threads,
-- with bursts of publishes and publishes of a large UTF-8 payload.
-- Also the writer's batches, concatenated or filled into its buffer.
module MQTT.Client
  ( benchmarks,
  )
where

import Control.Concurrent.Async (forConcurrently_)
import Control.DeepSeq (NFData (..), rwhnf)
import Control.Monad (void)
import Criterion.Main (Benchmark, Benchmarkable, bench, bgroup, env, nf,
                       perBatchEnvWithCleanup, perRunEnvWithCleanup, whnfIO)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Int (Int64)
import Data.Text qualified as Text
import Data.Text.Encoding qualified as Text

import Bench.Fixtures (encoded, expect, fixture, message, publishOf,
                       publishWith)
import Bench.Transport (loopback)
import Network.MQTT.Client (Client, connect, disconnect, publish, receive)
import Network.MQTT.Client.ConnectOptions (connectOptions)
import Network.MQTT.Client.WriteBuffer (WriteBuffer, fillWriteBuffer,
                                        newWriteBuffer)
import Network.MQTT.Codec (Encoding (..), encodeFrame, encodingToByteString)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties (..))
import Network.MQTT.Topic (Topic)

benchmarks :: Benchmark
benchmarks =
  bgroup
    "Client"
    [ bench "connect" (whnfIO (opened ByteString.empty >>= disconnect . connectionClient)),
      bgroup
        "publish"
        ( [bench (qosName qos) (connectedFor (const ByteString.empty) (\c -> publish (connectionClient c) (message qos "21.5"))) | qos <- [minBound .. maxBound]]
            ++ [ bgroup "burst" [bench (qosName qos) (connectedFor (const ByteString.empty) (burst qos)) | qos <- [AtMostOnce, AtLeastOnce]],
                 bgroup "utf8" [bench name (connectedFor (const ByteString.empty) (\c -> publish (connectionClient c) (utf8Message marked))) | (name, marked) <- [("marked", True), ("unmarked", False)]]
               ]
        ),
      bgroup
        "receive"
        ( [bench (qosName qos) (connectedFor (inbound (message qos "21.5")) received) | qos <- [AtMostOnce, AtLeastOnce]]
            ++ [bgroup "qos0" [bench name (connectedOnce (inbound (message AtMostOnce (Payload (ByteString.replicate size 0x61))) 1) received) | (name, size) <- [("64KiB", 65536), ("4MiB", 4194304)]]]
        ),
      bgroup "batch" [bgroup name (map (batch size) [1, 10, 100]) | (name, size) <- [("4B", 4), ("4KiB", 4096)]]
    ]
  where
    -- A connection for each batch, whose server holds back what it sends
    -- for a batch of this size until it is released.
    connectedFor :: NFData a => (Int64 -> ByteString) -> (Connection -> IO a) -> Benchmarkable
    connectedFor sent = perBatchEnvWithCleanup (opened . sent) (const (disconnect . connectionClient))

    -- A connection for each run, whose server holds back these bytes: a batch
    -- of long frames would hold every one of them in memory at once.
    connectedOnce :: NFData a => ByteString -> (Connection -> IO a) -> Benchmarkable
    connectedOnce sent = perRunEnvWithCleanup (opened sent) (disconnect . connectionClient)

    -- A hundred publishes at this QoS from threads of their own, at once.
    burst :: QoS -> Connection -> IO ()
    burst qos c = forConcurrently_ [1 .. 100 :: Int] \_ -> publish (connectionClient c) (message qos "21.5")

    -- The first receive of a batch releases the server's publishes, so the
    -- whole of their way to the application is measured.
    received :: Connection -> IO ()
    received c = connectionRelease c >> void (receive (connectionClient c))

-- | A QoS 1 message of 1 MiB of mixed multi-byte text, marked as UTF-8 or
-- not.
utf8Message :: Bool -> Message Topic PublishProperties
utf8Message marked =
  m {messageProperties = (messageProperties m) {propPayloadFormatIndicator = marked}}
  where
    m :: Message Topic PublishProperties
    m = message AtLeastOnce (Payload utf8Payload)

utf8Payload :: ByteString
utf8Payload = Text.encodeUtf8 (Text.replicate (1048576 `div` 6) "a\233\8364")
{-# NOINLINE utf8Payload #-}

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

-- | This many PUBLISH packets of the message from the server, each with its
-- own packet identifier.
inbound :: Message Topic PublishProperties -> Int64 -> ByteString
inbound m n = ByteString.concat [encoded MQTT50 (publishAt i) | i <- [0 .. n - 1]]
  where
    publishAt :: Int64 -> Packet
    publishAt i = case publishWith m of
      PublishPacket p | messageQoS m /= AtMostOnce -> PublishPacket p {publishPacketId = Just (PacketId (fromIntegral (i `mod` 65535 + 1)))}
      packet -> packet

-- | This many PUBLISH packets on 5.0 with payloads of this size, as the
-- writer's chunks: concatenated, or filled into a buffer that every run
-- reuses.
batch :: Int -> Int -> Benchmark
batch size n =
  bgroup
    (show n)
    [ bench "bytes" (nf encodingToByteString chunks),
      env (Filling chunks <$> newWriteBuffer) \filling ->
        bench "buffer" (whnfIO (fillWriteBuffer (fillingBuffer filling) (fillingEncoding filling)))
    ]
  where
    chunks :: Encoding
    chunks = mconcat (replicate n (expect "encodeFrame" (encodeFrame MQTT50 (publishOf size))))

-- | The encoding of a batch, and the buffer it is filled into.
data Filling = Filling
  { fillingEncoding :: Encoding,
    fillingBuffer   :: WriteBuffer
  }

-- | The buffer holds an 'Data.IORef.IORef', which has no normal form beyond
-- WHNF.
instance NFData Filling where
  rnf filling = encodingLength (fillingEncoding filling) `seq` ()

qosName :: QoS -> String
qosName AtMostOnce  = "qos0"
qosName AtLeastOnce = "qos1"
qosName ExactlyOnce = "qos2"
