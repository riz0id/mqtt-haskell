-- | Round trips and one-byte-at-a-time equivalence.
module Codec.RoundTrip
  ( tests,
  )
where

import qualified Data.ByteString as ByteString
import Test.QuickCheck
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

import Codec.Gen (Versioned (..), genPacket)
import Network.MQTT.Codec
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))

roundTrip :: ProtocolVersion -> Property
roundTrip v = forAll (genPacket v) $ \p -> case encodePacket v p of
  Left e -> counterexample ("encode failed: " ++ show e) False
  Right bs -> decodePacket v bs === Decoded p ByteString.empty

-- Every proper prefix needs more bytes; the full bytes decode, leaving the
-- trailing bytes untouched.
prefixes :: ProtocolVersion -> Property
prefixes v = forAll (genPacket v) $ \p -> case encodePacket v p of
  Left e -> counterexample ("encode failed: " ++ show e) False
  Right bs ->
    conjoin
      [ counterexample ("prefix of length " ++ show n) (decodePacket v (ByteString.take n bs) === NeedMore)
      | n <- [0 .. ByteString.length bs - 1]
      ]
      .&&. decodePacket v bs === Decoded p ByteString.empty
      .&&. forAll (ByteString.pack <$> listOf arbitrary) (\extra -> decodePacket v (bs <> extra) === Decoded p extra)

tests :: TestTree
tests =
  testGroup
    "Properties"
    [ testProperty "round trip, 3.1.1" (roundTrip MQTT311),
      testProperty "round trip, 5.0" (roundTrip MQTT50),
      testProperty "round trip, either version" $ \(Versioned v p) ->
        fmap (decodePacket v) (encodePacket v p) === Right (Decoded p ByteString.empty),
      testProperty "one byte at a time, 3.1.1" (prefixes MQTT311),
      testProperty "one byte at a time, 5.0" (prefixes MQTT50)
    ]
