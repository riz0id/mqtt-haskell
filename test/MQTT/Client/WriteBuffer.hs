-- | Tests for "Network.MQTT.Client.WriteBuffer": the buffer the writer
-- reuses for every batch.
module MQTT.Client.WriteBuffer
  ( tests,
    -- * Properties
    prop_fillIsConcat,
    prop_reusesBuffer,
  )
where

import Control.Exception (evaluate)
import Control.Monad (forM, (<=<))
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.ByteString.Builder.Extra (smallChunkSize)
import Data.ByteString.Internal (toForeignPtr0)
import Hedgehog (Gen, Property, evalIO, forAll, property, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Client.WriteBuffer (fillWriteBuffer, newWriteBuffer)
import Network.MQTT.Codec.Encoding (bytesE)
import Test.Tree (example, prop)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "WriteBuffer"
    [ prop "fillIsConcat" prop_fillIsConcat,
      example "reusesBuffer" prop_reusesBuffer
    ]

--------------------------------------------------------------------------------

-- | Batches filled one after another into one buffer, which grows when one
-- does not fit, each come out as their chunks concatenated. Each is copied
-- before the next fill overwrites it.
prop_fillIsConcat :: Property
prop_fillIsConcat = property do
  batches <- forAll (Gen.list (Range.linear 1 8) (Gen.list (Range.linear 0 6) chunk))
  filled <- evalIO do
    buffer <- newWriteBuffer
    forM batches (evaluate . ByteString.copy <=< fillWriteBuffer buffer . foldMap bytesE)
  filled === map ByteString.concat batches
  where
    chunk :: Gen ByteString
    chunk = Gen.bytes (Range.exponential 0 (3 * smallChunkSize))

-- | A batch that fits after a larger one is written into the same memory.
prop_reusesBuffer :: Property
prop_reusesBuffer = property do
  (larger, smaller) <- evalIO do
    buffer <- newWriteBuffer
    larger <- fst . toForeignPtr0 <$> fillWriteBuffer buffer (bytesE (ByteString.replicate (2 * smallChunkSize) 1))
    smaller <- fst . toForeignPtr0 <$> fillWriteBuffer buffer (bytesE (ByteString.replicate 10 2))
    pure (larger, smaller)
  larger === smaller
