{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Codec.Primitive".
module MQTT.Codec.Primitive
  ( tests,
    -- * Properties
    prop_varIntRoundTrip,
    prop_varIntLength,
    prop_varIntOutOfRange,
    prop_varIntPrefix,
    prop_varIntNonMinimal,
    prop_varIntTooLong,
    prop_varIntVectors,
    prop_fixedRoundTrip,
    prop_stringRoundTrip,
    prop_stringInvalid,
    prop_stringLimits,
    prop_binaryRoundTrip,
    prop_stringPairRoundTrip,
    prop_putAgrees,
  )
where

import Control.Monad (forM_)
import Data.Bits ((.|.))
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Text qualified as Text
import Data.Text.Encoding qualified as Text
import Data.Word (Word8)
import Hedgehog (Gen, Property, annotate, cover, evalMaybe, forAll, property,
                 withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Codec.Encoding (Encoding, encodingLength, encodingToByteString)
import Network.MQTT.Codec.Error (EncodeError, decodeErrorReason)
import Network.MQTT.Codec.Primitive
import Network.MQTT.ReasonCode (ReasonCode (..))
import Test.Gen.Core (genBytes, genSmallBytes, genSmallText, genText)
import Test.Tree (example, hex, prop, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Primitive"
    [ prop "varIntRoundTrip" prop_varIntRoundTrip,
      prop "varIntLength" prop_varIntLength,
      prop "varIntOutOfRange" prop_varIntOutOfRange,
      prop "varIntPrefix" prop_varIntPrefix,
      prop "varIntNonMinimal" prop_varIntNonMinimal,
      prop "varIntTooLong" prop_varIntTooLong,
      example "varIntVectors" prop_varIntVectors,
      prop "fixedRoundTrip" prop_fixedRoundTrip,
      prop "stringRoundTrip" prop_stringRoundTrip,
      prop "stringInvalid" prop_stringInvalid,
      example "stringLimits" prop_stringLimits,
      prop "binaryRoundTrip" prop_binaryRoundTrip,
      prop "stringPairRoundTrip" prop_stringPairRoundTrip,
      prop "putAgrees" prop_putAgrees
    ]

-- | A Variable Byte Integer, spread so every encoded length occurs, with the
-- thresholds of v5 Table 1-1 and their neighbours.
genVarInt :: Gen Int
genVarInt =
  Gen.frequency
    [ (4, Gen.int (Range.exponential 0 maxVarInt)),
      (1, Gen.element [0, 127, 128, 16383, 16384, 2097151, 2097152, maxVarInt])
    ]

-- | The encoded length of a Variable Byte Integer by v5 Table 1-1.
varIntLength :: Int -> Int
varIntLength n
  | n < 128 = 1
  | n < 16384 = 2
  | n < 2097152 = 3
  | otherwise = 4

-- | Decoding leaves the bytes after the value.
decodes :: Parser a -> ByteString -> ByteString -> Parsed a
decodes parser encoded rest = parsedWith parser (encoded <> rest)

reasonOf :: Parsed a -> Maybe ReasonCode
reasonOf (DecodeFailed e) = Just (decodeErrorReason e)
reasonOf _                = Nothing

--------------------------------------------------------------------------------

prop_varIntRoundTrip :: Property
prop_varIntRoundTrip = withTests 1000 $ property do
  n <- forAll genVarInt
  rest <- forAll genSmallBytes
  cover 10 "4 bytes" (varIntLength n == 4)
  encoded <- evalMaybe (encodeVarInt n)
  annotate (hex encoded)
  decodeVarInt (encoded <> rest) === Decoded n rest
  decodes parseVarInt encoded rest === Decoded n rest

-- | The fewest bytes are used (v5 [MQTT-1.5.5-1]).
prop_varIntLength :: Property
prop_varIntLength = withTests 1000 $ property do
  spec "MQTT-1.5.5-1"
  n <- forAll genVarInt
  fmap ByteString.length (encodeVarInt n) === Just (varIntLength n)

prop_varIntOutOfRange :: Property
prop_varIntOutOfRange = withTests 1000 $ property do
  n <- forAll (Gen.choice [Gen.int (Range.exponential (-1) minBound), Gen.int (Range.exponential (maxVarInt + 1) maxBound)])
  encodeVarInt n === (Nothing :: Maybe ByteString)

-- | Every proper prefix of an encoding asks for more bytes.
prop_varIntPrefix :: Property
prop_varIntPrefix = withTests 1000 $ property do
  encoded <- evalMaybe . encodeVarInt =<< forAll genVarInt
  k <- forAll (Gen.int (Range.constant 0 (ByteString.length encoded - 1)))
  decodeVarInt (ByteString.take k encoded) === NeedMore

-- | A value with a needless trailing zero byte is Malformed (v5
-- [MQTT-1.5.5-1]; implementation-plan §8).
prop_varIntNonMinimal :: Property
prop_varIntNonMinimal = withTests 1000 $ property do
  spec "MQTT-1.5.5-1"
  n <- forAll (Gen.int (Range.exponential 0 2097151))
  encoded <- evalMaybe (encodeVarInt n)
  let padded = ByteString.snoc (continue encoded) 0x00
  annotate (hex padded)
  reasonOf (decodeVarInt padded) === Just ReasonMalformedPacket
  where
    continue :: ByteString -> ByteString
    continue bs = ByteString.snoc (ByteString.init bs) (ByteString.last bs .|. 0x80)

-- | At most four bytes (v5 §1.5.5).
prop_varIntTooLong :: Property
prop_varIntTooLong = withTests 1000 $ property do
  prefix <- forAll (Gen.list (Range.singleton 4) (Gen.word8 (Range.constant 0x80 0xFF)))
  rest <- forAll genSmallBytes
  reasonOf (decodeVarInt (ByteString.pack prefix <> rest)) === Just ReasonMalformedPacket

-- | v5 Table 1-1: the smallest and largest value of each length.
prop_varIntVectors :: Property
prop_varIntVectors = property do
  spec "v5 §1.5.5 Table 1-1"
  forM_ table \(n, bs) -> do
    annotate (show n)
    encodeVarInt n === Just (ByteString.pack bs)
    decodeVarInt (ByteString.pack bs) === Decoded n mempty
  where
    table :: [(Int, [Word8])]
    table =
      [ (0, [0x00]),
        (127, [0x7F]),
        (128, [0x80, 0x01]),
        (16383, [0xFF, 0x7F]),
        (16384, [0x80, 0x80, 0x01]),
        (2097151, [0xFF, 0xFF, 0x7F]),
        (2097152, [0x80, 0x80, 0x80, 0x01]),
        (268435455, [0xFF, 0xFF, 0xFF, 0x7F])
      ]

-- | Two and four byte integers are big-endian (v5 §1.5.2, §1.5.3).
prop_fixedRoundTrip :: Property
prop_fixedRoundTrip = withTests 1000 $ property do
  w16 <- forAll (Gen.word16 (Range.exponential 0 maxBound))
  w32 <- forAll (Gen.word32 (Range.exponential 0 maxBound))
  rest <- forAll genSmallBytes
  decodes parseWord16 (encodeWord16 w16) rest === Decoded w16 rest
  decodes parseWord32 (encodeWord32 w32) rest === Decoded w32 rest
  ByteString.unpack (encodeWord16 w16) === [fromIntegral (w16 `div` 256), fromIntegral w16]
  decodes parseWord8 (ByteString.singleton (fromIntegral w16)) rest === Decoded (fromIntegral w16) rest

prop_stringRoundTrip :: Property
prop_stringRoundTrip = withTests 1000 $ property do
  t <- forAll (genText (Range.linear 0 40))
  rest <- forAll genSmallBytes
  encoded <- evalMaybe (encodeString t)
  ByteString.length encoded === 2 + ByteString.length (Text.encodeUtf8 t)
  decodes parseString encoded rest === Decoded t rest

-- | Bytes that are not UTF-8, or that hold U+0000, are Malformed (v5
-- [MQTT-1.5.4-1], [MQTT-1.5.4-2]).
prop_stringInvalid :: Property
prop_stringInvalid = withTests 1000 $ property do
  spec "MQTT-1.5.4-1, MQTT-1.5.4-2"
  before <- forAll genSmallText
  bad <- forAll (Gen.element [[0xC3, 0x28], [0xC0, 0xAF], [0xED, 0xA0, 0x80], [0x80], [0xFF], [0x00]])
  after <- forAll genSmallText
  let raw = Text.encodeUtf8 before <> ByteString.pack bad <> Text.encodeUtf8 after
  encoded <- evalMaybe (encodeBinary raw)
  reasonOf (parsedWith parseString encoded) === Just ReasonMalformedPacket

-- | At most 65,535 bytes, and no U+0000 (v5 [MQTT-1.5.4-2], [MQTT-1.5.4-3]).
prop_stringLimits :: Property
prop_stringLimits = property do
  fmap ByteString.length (encodeString (Text.replicate 65535 (Text.singleton 'a'))) === Just 65537
  encodeString (Text.replicate 65536 (Text.singleton 'a')) === Nothing
  encodeString (Text.replicate 32768 (Text.singleton '\233')) === Nothing
  encodeString (Text.pack "a\0b") === Nothing
  fmap ByteString.length (encodeBinary (ByteString.replicate 65535 0)) === Just 65537
  encodeBinary (ByteString.replicate 65536 0) === Nothing

prop_binaryRoundTrip :: Property
prop_binaryRoundTrip = withTests 1000 $ property do
  b <- forAll (genBytes (Range.linear 0 300))
  rest <- forAll genSmallBytes
  encoded <- evalMaybe (encodeBinary b)
  decodes parseBinary encoded rest === Decoded b rest
  parsedWith parseBinary (ByteString.take (ByteString.length encoded - 1) encoded) === NeedMore

-- | The 'put' functions and 'putVarInt' build the bytes of their 'encode'
-- functions, and their lengths are the lengths of those bytes.
prop_putAgrees :: Property
prop_putAgrees = withTests 1000 $ property do
  n <- forAll (Gen.int (Range.linear (-1) (maxVarInt + 1)))
  t <- forAll genSmallText
  fmap encodingToByteString (putVarInt n :: Maybe Encoding) === (encodeVarInt n :: Maybe ByteString)
  fmap encodingLength (putVarInt n :: Maybe Encoding) === fmap ByteString.length (encodeVarInt n :: Maybe ByteString)
  built (putString "field" t) === encodeString t
  fmap encodingLength (built' (putString "field" t)) === fmap ByteString.length (encodeString t)
  built (putBinary "field" (Text.encodeUtf8 t)) === encodeBinary (Text.encodeUtf8 t)
  where
    built :: Either EncodeError Encoding -> Maybe ByteString
    built = either (const Nothing) (Just . encodingToByteString)

    built' :: Either EncodeError Encoding -> Maybe Encoding
    built' = either (const Nothing) Just

prop_stringPairRoundTrip :: Property
prop_stringPairRoundTrip = withTests 1000 $ property do
  pair <- forAll ((,) <$> genSmallText <*> genSmallText)
  rest <- forAll genSmallBytes
  encoded <- evalMaybe (encodeStringPair pair)
  decodes parseStringPair encoded rest === Decoded pair rest
  encodeStringPair (fst pair, Text.pack "\0") === Nothing
