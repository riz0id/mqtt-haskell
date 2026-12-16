{-# LANGUAGE OverloadedStrings #-}

-- | Benchmarks for "Network.MQTT.Codec.Primitive": Variable Byte Integers of
-- each length, and UTF-8 strings and binary data as they grow.
module MQTT.Codec.Primitive
  ( benchmarks,
  )
where

import Criterion.Main (Benchmark, bgroup, nf)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as Text

import Bench.Fixtures (expect, fixture)
import Network.MQTT.Codec (EncodeError, encodingToByteString)
import Network.MQTT.Codec.Primitive (decodeVarInt, encodeBinary, encodeVarInt,
                                     encodeWord16, maxVarInt, parseBinary,
                                     parseString, parsedWith, putString)

benchmarks :: Benchmark
benchmarks =
  bgroup
    "Primitive"
    [ varInt,
      string,
      binary,
      fixture "encodeWord16" 0xBEEF (nf encodeWord16)
    ]

-- | One Variable Byte Integer of each length, from one byte to four.
varInt :: Benchmark
varInt =
  bgroup
    "varInt"
    [ bgroup "encode" [fixture name n (nf (encodeVarInt @Maybe)) | (name, n) <- values],
      bgroup "decode" [fixture name (varIntBytes n) (nf decodeVarInt) | (name, n) <- values]
    ]
  where
    values :: [(String, Int)]
    values = [("1B", 0), ("2B", 128), ("3B", 16384), ("4B", maxVarInt)]

    varIntBytes :: Int -> ByteString
    varIntBytes n = fromMaybe (error "encodeVarInt") (encodeVarInt n)

-- | ASCII text, and text of two-byte characters, of each size in bytes.
string :: Benchmark
string =
  bgroup
    "string"
    [ bgroup "encode" [fixture name text (nf (fmap encodingToByteString . putString @(Either EncodeError) "bench")) | (name, text) <- texts],
      bgroup "decode" [fixture name (expect name (encodingToByteString <$> putString "bench" text)) (nf (parsedWith parseString)) | (name, text) <- texts]
    ]
  where
    texts :: [(String, Text)]
    texts =
      [("ascii/" <> sizeName size, Text.replicate size "a") | size <- sizes]
        <> [("utf8/" <> sizeName size, Text.replicate (size `div` 2) "é") | size <- sizes]

binary :: Benchmark
binary =
  bgroup
    "binary"
    [ bgroup "encode" [fixture (sizeName size) (bytesOf size) (nf (encodeBinary @Maybe)) | size <- sizes],
      bgroup "decode" [fixture (sizeName size) (binaryBytes size) (nf (parsedWith parseBinary)) | size <- sizes]
    ]
  where
    bytesOf :: Int -> ByteString
    bytesOf size = ByteString.replicate size 0x61

    binaryBytes :: Int -> ByteString
    binaryBytes size = fromMaybe (error "encodeBinary") (encodeBinary (bytesOf size))

sizes :: [Int]
sizes = [8, 256, 16384]

sizeName :: Int -> String
sizeName size = show size <> "B"
