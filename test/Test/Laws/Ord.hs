module Test.Laws.Ord
  ( -- * Properties
    antisymmetric,
    total,
    -- * Tests
    totalOrder,
  )
where

import Control.Monad (when)
import Hedgehog qualified
import Hedgehog.Gen qualified as Gen
import Test.Laws.Eq (reflexive, transitive)
import Test.Tasty (TestName, TestTree, testGroup)
import Test.Tasty.Hedgehog (testProperty)

--------------------------------------------------------------------------------

antisymmetric ::
  (Show a, Eq a) => (a -> a -> Bool) -> Hedgehog.Gen a -> Hedgehog.Property
antisymmetric rel gen = Hedgehog.property do
  a <- Hedgehog.forAll gen
  b <- Hedgehog.forAll (Gen.choice [gen, pure a])
  when (rel a b && rel b a) (a Hedgehog.=== b)

total :: Show a => (a -> a -> Bool) -> Hedgehog.Gen a -> Hedgehog.Property
total rel gen = Hedgehog.property do
  a <- Hedgehog.forAll gen
  b <- Hedgehog.forAll (Gen.choice [gen, pure a])
  (rel a b || rel b a) Hedgehog.=== True

totalOrder ::
  (Show a, Eq a) => TestName -> (a -> a -> Bool) -> Hedgehog.Gen a -> TestTree
totalOrder name rel gen =
  testGroup
    name
    [ testProperty "reflexive" (reflexive rel gen),
      testProperty "antisymmetric" (antisymmetric rel gen),
      testProperty "transitive" (transitive rel gen),
      testProperty "total" (total rel gen)
    ]
