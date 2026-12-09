-- | Variable Byte Integer vectors (v5 §1.5.5, Table 1-1; v3 §2.2.3).
module Codec.VarInt
  ( tests,
  )
where

import Data.Word (Word8)
import Test.Tasty (TestTree, testGroup)

import Codec.Gen (bytes, eq)
import Network.MQTT.Codec.Error (ErrorClass (..), DecodeError (..))
import Network.MQTT.Codec.Primitive
  ( Parsed (..),
    decodeVarInt,
    encodeVarInt,
  )

-- Table 1-1: the smallest and largest value of each encoded size.
vectors :: [(Int, [Word8])]
vectors =
  [ (0, [0x00]),
    (127, [0x7F]),
    (128, [0x80, 0x01]),
    (16383, [0xFF, 0x7F]),
    (16384, [0x80, 0x80, 0x01]),
    (2097151, [0xFF, 0xFF, 0x7F]),
    (2097152, [0x80, 0x80, 0x80, 0x01]),
    (268435455, [0xFF, 0xFF, 0xFF, 0x7F])
  ]

tests :: TestTree
tests =
  testGroup
    "Variable Byte Integer"
    ( concat
        [ [ eq ("encode " ++ show n) (encodeVarInt n) (Just (bytes bs)),
            eq ("decode " ++ show n) (decodeVarInt (bytes bs)) (Decoded n mempty),
            eq ("decode " ++ show n ++ " keeps the rest") (decodeVarInt (bytes (bs ++ [0xAA]))) (Decoded n (bytes [0xAA]))
          ]
        | (n, bs) <- vectors
        ]
        ++ [ eq "encode 268435456 is Nothing" (encodeVarInt 268435456) Nothing,
             eq "encode -1 is Nothing" (encodeVarInt (-1)) Nothing,
             eq "empty buffer is NeedMore" (decodeVarInt mempty) NeedMore,
             eq "open continuation is NeedMore" (decodeVarInt (bytes [0x80, 0x80])) NeedMore,
             -- [MQTT-1.5.5-1] and implementation-plan §8: non-minimal is Malformed.
             eq "0x80 0x00 is Malformed" (malformedOf (decodeVarInt (bytes [0x80, 0x00]))) (Just MalformedPacket),
             eq "0xFF 0x00 is Malformed" (malformedOf (decodeVarInt (bytes [0xFF, 0x00]))) (Just MalformedPacket),
             eq "0x80 0x80 0x80 0x00 is Malformed" (malformedOf (decodeVarInt (bytes [0x80, 0x80, 0x80, 0x00]))) (Just MalformedPacket),
             -- v5 §1.5.5: at most four bytes.
             eq "five-byte encoding is Malformed" (malformedOf (decodeVarInt (bytes [0x80, 0x80, 0x80, 0x80, 0x01]))) (Just MalformedPacket)
           ]
    )
  where
    malformedOf (DecodeFailed e) = Just (decodeErrorClass e)
    malformedOf _ = Nothing
