-- | Benchmarks for "Network.MQTT.Codec": every packet type on both versions,
-- PUBLISH packets as the payload and the user properties grow, and a stream
-- of frames decoded as the reader thread decodes it.
module MQTT.Codec
  ( benchmarks,
  )
where

import Criterion.Main (Benchmark, bgroup, nf)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString

import Bench.Fixtures (encoded, fixture, packets, publishOf,
                       publishWithUserProps, versionName, versions)
import Network.MQTT.Codec (EncodeError, Parsed (..), decodePacket, encodeFrame,
                           encodePacket, encodedLength, encodingToByteString,
                           frameSize)
import Network.MQTT.Core (ProtocolVersion (..))
import Network.MQTT.Packet (Packet)

benchmarks :: Benchmark
benchmarks =
  bgroup
    "Codec"
    [ bgroup "encode" (map encodeAll versions),
      bgroup "decode" (map decodeAll versions),
      bgroup "encodedLength" (map lengths versions),
      payload,
      properties,
      stream
    ]

-- Packets ---------------------------------------------------------------------

encodeAll :: ProtocolVersion -> Benchmark
encodeAll version =
  bgroup (versionName version) [fixture name packet (nf (encodePacket version)) | (name, packet) <- packets version]

decodeAll :: ProtocolVersion -> Benchmark
decodeAll version =
  bgroup (versionName version) [fixture name (encoded version packet) (nf (decodePacket version)) | (name, packet) <- packets version]

-- | 'encodedLength' next to the encoders it shares its work with.
lengths :: ProtocolVersion -> Benchmark
lengths version =
  bgroup
    (versionName version)
    [ fixture "encodedLength" packet (nf (encodedLength version)),
      fixture "encodeFrame" packet (nf (fmap encodingToByteString . encodeFrame @(Either EncodeError) version)),
      fixture "encodePacket" packet (nf (encodePacket version))
    ]
  where
    packet :: Packet
    packet = publishOf 1024

-- Scaling ---------------------------------------------------------------------

-- | A QoS 1 PUBLISH as its payload grows.
payload :: Benchmark
payload =
  bgroup
    "payload"
    [ bgroup "encode" [fixture name (publishOf size) (nf (encodePacket MQTT50)) | (name, size) <- sizes],
      bgroup "decode" [fixture name (encoded MQTT50 (publishOf size)) (nf (decodePacket MQTT50)) | (name, size) <- sizes]
    ]
  where
    sizes :: [(String, Int)]
    sizes = [("0B", 0), ("64B", 64), ("1KiB", 1024), ("64KiB", 65536), ("1MiB", 1048576)]

-- | A QoS 1 PUBLISH on 5.0 as its user properties grow.
properties :: Benchmark
properties =
  bgroup
    "properties"
    [ bgroup "encode" [fixture (show n) (publishWithUserProps n) (nf (encodePacket MQTT50)) | n <- counts],
      bgroup "decode" [fixture (show n) (encoded MQTT50 (publishWithUserProps n)) (nf (decodePacket MQTT50)) | n <- counts]
    ]
  where
    counts :: [Int]
    counts = [0, 1, 10, 100]

-- Framing ---------------------------------------------------------------------

-- | A buffer of frames back to back, decoded one after another; the length
-- of a frame from its header; and a frame that is one byte short.
stream :: Benchmark
stream =
  bgroup
    "stream"
    ( [fixture (show n) (ByteString.concat (replicate n frame)) (nf (frames MQTT50)) | n <- [1, 100, 1000 :: Int]]
        <> [ fixture "frameSize" frame (nf frameSize),
             fixture "NeedMore" (ByteString.init frame) (nf (decodePacket MQTT50))
           ]
    )
  where
    frame :: ByteString
    frame = encoded MQTT50 (publishOf 64)

-- | Every packet at the front of the buffer.
frames :: ProtocolVersion -> ByteString -> [Packet]
frames version bytes =
  case decodePacket version bytes of
    Decoded packet rest -> packet : frames version rest
    _                   -> []
