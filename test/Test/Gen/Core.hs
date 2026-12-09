-- | Generators for "Network.MQTT.Core" and the text and bytes the codec
-- carries.
module Test.Gen.Core
  ( -- * Enumerations
    enumerated,
    boundedWord,
    genAround,
    -- * Core types
    genVersion,
    genQoS,
    genPacketId,
    genClientId,
    -- * Text and bytes
    genChar,
    genText,
    genSmallText,
    genBytes,
    genSmallBytes,
    genUserProperties,
  )
where

import Data.ByteString (ByteString)
import Data.Text (Text)
import Hedgehog (Gen)
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range (Range)
import Hedgehog.Range qualified as Range

import Network.MQTT.Core (ClientId (..), PacketId, ProtocolVersion, QoS)

--------------------------------------------------------------------------------

-- | Every value of a small enumeration, shrinking to 'minBound'.
enumerated :: (Bounded a, Enum a) => Gen a
enumerated = Gen.enumBounded

-- | A value of a wide bounded type: spread exponentially from 'minBound', so
-- every magnitude occurs, or one of the values next to the bounds. Shrinks
-- towards 'minBound'.
boundedWord :: forall a. (Bounded a, Enum a) => Gen a
boundedWord =
  Gen.frequency
    [ (5, toEnum <$> Gen.int (Range.exponentialFrom lo lo hi)),
      (1, toEnum <$> Gen.element [lo, lo + 1, hi - 1, hi])
    ]
  where
    lo, hi :: Int
    lo = fromEnum (minBound :: a)
    hi = fromEnum (maxBound :: a)

-- | An integer near one of the given values, or anywhere in a wide range, so
-- the edges of a smart constructor's domain are tried every run.
genAround :: [Integer] -> Gen Integer
genAround edges =
  Gen.choice
    [ (+) <$> Gen.element edges <*> Gen.integral (Range.linearFrom 0 (-2) 2),
      Gen.integral (Range.exponentialFrom 0 (-(2 ^ (40 :: Int))) (2 ^ (40 :: Int)))
    ]

genVersion :: Gen ProtocolVersion
genVersion = enumerated

genQoS :: Gen QoS
genQoS = enumerated

genPacketId :: Gen PacketId
genPacketId = boundedWord

genClientId :: Gen ClientId
genClientId = ClientId <$> genSmallText

-- | A character other than U+0000, from each UTF-8 length class.
genChar :: Gen Char
genChar =
  Gen.frequency
    [ (8, Gen.alphaNum),
      (2, Gen.enum '\x01' '\x7f'),
      (1, Gen.enum '\x80' '\x7ff'),
      (1, Gen.enum '\x800' '\xd7ff'),
      (1, Gen.enum '\xe000' '\xffff'),
      (1, Gen.enum '\x10000' '\x10ffff')
    ]

-- | Text with no U+0000, so the codec can carry it.
genText :: Range Int -> Gen Text
genText range = Gen.text range genChar

genSmallText :: Gen Text
genSmallText = genText (Range.linear 0 6)

genBytes :: Range Int -> Gen ByteString
genBytes = Gen.bytes

genSmallBytes :: Gen ByteString
genSmallBytes = genBytes (Range.linear 0 8)

genUserProperties :: Gen [(Text, Text)]
genUserProperties = Gen.list (Range.linear 0 3) ((,) <$> genSmallText <*> genSmallText)
