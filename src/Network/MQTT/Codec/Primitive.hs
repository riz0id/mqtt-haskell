module Network.MQTT.Codec.Primitive
  ( -- * Parsed
    Parsed (..),
    -- * Parser
    Parser,
    parsedWith,
    parseWhole,
    -- * Fixed-width integers
    parseWord8,
    parseWord16,
    parseWord32,
    encodeWord16,
    encodeWord32,
    -- * Variable Byte Integer
    maxVarInt,
    encodeVarInt,
    decodeVarInt,
    parseVarInt,
    -- * Remaining Length
    encodeRemainingLength,
    decodeRemainingLength,
    parseRemainingLength,
    -- * UTF-8 string
    encodeString,
    decodeString,
    parseString,
    -- * Binary data
    encodeBinary,
    decodeBinary,
    parseBinary,
    -- * String pair
    encodeStringPair,
    decodeStringPair,
    parseStringPair
  )
where

import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Except (ExceptT, runExceptT)
import Data.Attoparsec.Binary (anyWord16be, anyWord32be)
import Data.Attoparsec.ByteString qualified as AP
import Data.Bits (shiftL, shiftR, (.&.), (.|.))
import Data.ByteString (ByteString)
import qualified Data.ByteString as ByteString
import Data.List (intercalate)
import Data.Text (Text)
import qualified Data.Text as Text
import qualified Data.Text.Encoding as Text
import Data.Word (Word16, Word32, Word8)

import Network.MQTT.Codec.Error
  ( DecodeError (..),
    ErrorClass (..)
  )

-- Parsed ----------------------------------------------------------------------

-- | Result of decoding one value from the front of a buffer.
data Parsed a
  = Incomplete
    -- ^ the buffer ends inside the value; supply more bytes and retry
  | Failed DecodeError
    -- ^ the bytes cannot be a valid value
  | Done a ByteString
    -- ^ the value, and the bytes after it
  deriving stock (Eq, Show)

-- Parser ----------------------------------------------------------------------

-- | A decoder over bytes, built on attoparsec. A specification error is a
-- 'Left' that ends the decode at once, so the two error classes stay apart. A
-- failure inside attoparsec, from 'fail' or from a bad byte, is Malformed
-- Packet.
type Parser = ExceptT DecodeError AP.Parser

-- | Run a decoder on the front of a buffer. A buffer that ends inside the
-- value is 'Incomplete'.
parsedWith :: Parser a -> ByteString -> Parsed a
parsedWith p bs = case AP.parse (runExceptT p) bs of
  AP.Partial _ -> Incomplete
  AP.Fail _ ctx msg -> Failed (attoFailure ctx msg)
  AP.Done _ (Left e) -> Failed e
  AP.Done rest (Right a) -> Done a rest

-- | Run a decoder over a buffer that holds exactly one value. A buffer that
-- ends inside the value, or has bytes left over, is Malformed Packet.
parseWhole :: Parser a -> ByteString -> Either DecodeError a
parseWhole p bs = case AP.parseOnly (runExceptT (p <* lift AP.endOfInput)) bs of
  Left msg -> Left (DecodeError MalformedPacket (Text.pack msg))
  Right r -> r

-- The error for an attoparsec failure: its labels, then its message.
attoFailure :: [String] -> String -> DecodeError
attoFailure ctx msg =
  DecodeError MalformedPacket (Text.pack (intercalate " > " (ctx ++ [msg])))

-- Fixed-width integers --------------------------------------------------------

-- | One byte.
parseWord8 :: Parser Word8
parseWord8 = lift AP.anyWord8

-- | Two bytes, big-endian.
parseWord16 :: Parser Word16
parseWord16 = lift anyWord16be

-- | Four bytes, big-endian.
parseWord32 :: Parser Word32
parseWord32 = lift anyWord32be

-- | Two bytes, big-endian.
encodeWord16 :: Word16 -> ByteString
encodeWord16 n = ByteString.pack [fromIntegral (n `shiftR` 8), fromIntegral n]

-- | Four bytes, big-endian.
encodeWord32 :: Word32 -> ByteString
encodeWord32 n = encodeWord16 (fromIntegral (n `shiftR` 16)) <> encodeWord16 (fromIntegral n)

-- Variable Byte Integer -------------------------------------------------------

-- | Largest value a Variable Byte Integer can carry, 268,435,455
-- (v5 §1.5.5; v3 §2.2.3).
maxVarInt :: Int
maxVarInt = 268435455

-- | Encode a Variable Byte Integer in the fewest bytes (v5 §1.5.5,
-- [MQTT-1.5.5-1]). 'Nothing' if the value is negative or above 'maxVarInt'.
encodeVarInt :: Int -> Maybe ByteString
encodeVarInt n
  | n < 0 || n > maxVarInt = Nothing
  | otherwise = Just (ByteString.pack (go n))
  where
    go x
      | x' == 0 = [fromIntegral low]
      | otherwise = fromIntegral (low .|. 0x80) : go x'
      where
        low = x .&. 0x7F
        x' = x `shiftR` 7

-- | Decode a Variable Byte Integer from the front of a buffer. Returns
-- 'Incomplete' while the continuation chain is still open and shorter than four
-- bytes. A fourth byte with the continuation bit set is Malformed Packet
-- (v5 §1.5.5). A non-minimal encoding, such as @0x80 0x00@, is Malformed Packet
-- (implementation-plan §8; v5 [MQTT-1.5.5-1]).
decodeVarInt :: ByteString -> Parsed Int
decodeVarInt = parsedWith parseVarInt

-- | A Variable Byte Integer, read by 'decodeVarInt'.
parseVarInt :: Parser Int
parseVarInt = go 0 0
  where
    go :: Int -> Int -> Parser Int
    go !acc !count = do
      b <- parseWord8
      let acc' = acc .|. (fromIntegral (b .&. 0x7F) `shiftL` (7 * count))
      if b .&. 0x80 == 0
        then
          if b == 0 && count > 0
            then fail "non-minimal Variable Byte Integer"
            else pure acc'
        else
          if count == 3
            then fail "Variable Byte Integer longer than four bytes"
            else go acc' (count + 1)

-- Remaining Length ------------------------------------------------------------

-- | Encode a fixed-header Remaining Length, one to four bytes
-- (v3 §2.2.3; v5 §2.1.4). 'Nothing' if above 268,435,455.
encodeRemainingLength :: Int -> Maybe ByteString
encodeRemainingLength = encodeVarInt

-- | Decode a fixed-header Remaining Length. Same rules and results as
-- 'decodeVarInt'.
decodeRemainingLength :: ByteString -> Parsed Int
decodeRemainingLength = decodeVarInt

-- | A fixed-header Remaining Length, read by 'decodeRemainingLength'.
parseRemainingLength :: Parser Int
parseRemainingLength = parseVarInt

-- UTF-8 string ----------------------------------------------------------------

-- | Encode a UTF-8 string with a two-byte big-endian length prefix
-- (v5 §1.5.4; v3 §1.5.3). 'Nothing' if the encoding exceeds 65,535 bytes
-- ([MQTT-1.5.4-3] in v5) or the text contains U+0000 ([MQTT-1.5.4-2] in v5).
encodeString :: Text -> Maybe ByteString
encodeString t
  | Text.any (== '\0') t = Nothing
  | otherwise = encodeBinary (Text.encodeUtf8 t)

-- | Decode a length-prefixed UTF-8 string. Invalid UTF-8, including surrogate
-- code points, is Malformed Packet ([MQTT-1.5.4-1] in v5; [MQTT-1.5.3-1] in
-- v3). U+0000 is Malformed Packet ([MQTT-1.5.4-2]; [MQTT-1.5.3-2]). Other
-- control characters and non-characters are accepted (implementation-plan §8).
decodeString :: ByteString -> Parsed Text
decodeString = parsedWith parseString

-- | A length-prefixed UTF-8 string, read by 'decodeString'.
parseString :: Parser Text
parseString = do
  raw <- parseBinary
  case Text.decodeUtf8' raw of
    Left _ -> fail "invalid UTF-8 in string"
    Right t
      | Text.any (== '\0') t -> fail "U+0000 in string"
      | otherwise -> pure t

-- Binary data -----------------------------------------------------------------

-- | Encode binary data with a two-byte big-endian length prefix
-- (v5 §1.5.6). 'Nothing' if longer than 65,535 bytes.
encodeBinary :: ByteString -> Maybe ByteString
encodeBinary b
  | n > 65535 = Nothing
  | otherwise =
      Just
        ( ByteString.cons
            (fromIntegral (n `shiftR` 8))
            (ByteString.cons (fromIntegral n) b)
        )
  where
    n = ByteString.length b

-- | Decode length-prefixed binary data. 'Incomplete' if the prefix or the data
-- is cut short.
decodeBinary :: ByteString -> Parsed ByteString
decodeBinary = parsedWith parseBinary

-- | Length-prefixed binary data, read by 'decodeBinary'.
parseBinary :: Parser ByteString
parseBinary = do
  n <- parseWord16
  lift (AP.take (fromIntegral n))

-- String pair -----------------------------------------------------------------

-- | Encode a UTF-8 string pair: name then value, each as 'encodeString'
-- (v5 §1.5.7). 'Nothing' if either string cannot be encoded.
encodeStringPair :: (Text, Text) -> Maybe ByteString
encodeStringPair (k, v) = do
  k' <- encodeString k
  v' <- encodeString v
  Just (k' <> v')

-- | Decode a UTF-8 string pair. Errors are those of 'decodeString'.
decodeStringPair :: ByteString -> Parsed (Text, Text)
decodeStringPair = parsedWith parseStringPair

-- | A UTF-8 string pair, read by 'decodeStringPair'.
parseStringPair :: Parser (Text, Text)
parseStringPair = (,) <$> parseString <*> parseString
