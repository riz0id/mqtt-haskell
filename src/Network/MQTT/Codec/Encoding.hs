-- | An encoded value: its length, known before any byte is built, and the
-- builder of its bytes, run only when they are written.
module Network.MQTT.Codec.Encoding
  ( Encoding (..),
    encodingToByteString,
    byteE,
    word16E,
    word32E,
    bytesE,
    utf8E
  )
where

import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.ByteString.Builder (Builder)
import Data.ByteString.Builder qualified as Builder
import Data.ByteString.Builder.Extra (toLazyByteStringWith, untrimmedStrategy)
import Data.ByteString.Lazy qualified as Lazy
import Data.Text (Text)
import Data.Text.Encoding qualified as Text
import Data.Text.Foreign (lengthWord8)
import Data.Word (Word16, Word32, Word8)

-- | The length of some bytes, and a builder of them.
data Encoding = Encoding
  { encodingLength :: {-# UNPACK #-} !Int
  , encodingBytes  :: Builder
  }

instance Semigroup Encoding where
  Encoding n b <> Encoding m c = Encoding (n + m) (b <> c)

instance Monoid Encoding where
  mempty = Encoding 0 mempty

-- | The bytes, built into one strict buffer of the length they are known to
-- have.
encodingToByteString :: Encoding -> ByteString
encodingToByteString e =
  Lazy.toStrict (toLazyByteStringWith (untrimmedStrategy n n) Lazy.empty (encodingBytes e))
  where
    n :: Int
    n = encodingLength e

-- | One byte.
byteE :: Word8 -> Encoding
byteE b = Encoding 1 (Builder.word8 b)

-- | Two bytes, big-endian.
word16E :: Word16 -> Encoding
word16E n = Encoding 2 (Builder.word16BE n)

-- | Four bytes, big-endian.
word32E :: Word32 -> Encoding
word32E n = Encoding 4 (Builder.word32BE n)

-- | The bytes as they are.
bytesE :: ByteString -> Encoding
bytesE b = Encoding (ByteString.length b) (Builder.byteString b)

-- | The UTF-8 bytes of a text, without a length prefix.
utf8E :: Text -> Encoding
utf8E t = Encoding (lengthWord8 t) (Text.encodeUtf8Builder t)
