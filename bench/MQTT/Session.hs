{-# LANGUAGE OverloadedStrings #-}

-- | Benchmarks for "Network.MQTT.Session": snapshots encoded and decoded as
-- the number of saved flows grows.
module MQTT.Session
  ( benchmarks,
  )
where

import Criterion.Main (Benchmark, bgroup, nf)
import Data.ByteString (ByteString)
import Data.Maybe (fromMaybe)
import Data.Word (Word16, Word64)

import Bench.Fixtures (fixture, message)
import Network.MQTT.Core (ClientId (..), PacketId (..), ProtocolVersion (..),
                          QoS (..))
import Network.MQTT.Engine (PublishWait (..), SavedFlow (..), Snapshot (..))
import Network.MQTT.Property (SessionExpiryInterval (..))
import Network.MQTT.Session (decodeSnapshot, encodeSnapshot)

benchmarks :: Benchmark
benchmarks =
  bgroup
    "Session"
    [ bgroup "encode" [fixture (show n) (snapshotOf n) (nf (encodeSnapshot now MQTT50)) | n <- counts],
      bgroup "decode" [fixture (show n) (snapshotBytes n) (nf (decodeSnapshot now MQTT50)) | n <- counts]
    ]
  where
    counts :: [Int]
    counts = [0, 10, 100, 1000]

    snapshotBytes :: Int -> ByteString
    snapshotBytes n = fromMaybe (error "encodeSnapshot") (encodeSnapshot now MQTT50 (snapshotOf n))

-- | The time every snapshot is saved and read at, so none expires.
now :: Word64
now = 1_700_000_000

-- | A snapshot with this many flows: every fourth a PUBREL, the others a QoS 1
-- PUBLISH waiting for its PUBACK.
snapshotOf :: Int -> Snapshot
snapshotOf n =
  Snapshot
    { snapshotClientId = ClientId "bench",
      snapshotExpiry = SessionExpiryInterval 3600,
      snapshotFlows = map flowOf [1 .. fromIntegral n],
      snapshotInbound = []
    }
  where
    flowOf :: Word16 -> SavedFlow
    flowOf i
      | i `mod` 4 == 0 = SavedRelease (PacketId i)
      | otherwise = SavedPublish AwaitingAck (PacketId i) (message AtLeastOnce "21.5")
