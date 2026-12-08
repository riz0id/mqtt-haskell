module Test.Laws.Eq
  ( -- * Properties
    reflexive,
    symmetric,
    transitive,
    -- * Tests
    equivalence,
  )
where

import Control.Monad (when)
import Hedgehog qualified
import Hedgehog.Gen qualified as Gen
import Test.Tasty (TestName, TestTree, testGroup)
import Test.Tasty.Hedgehog (testProperty)

--------------------------------------------------------------------------------

reflexive :: Show a => (a -> a -> Bool) -> Hedgehog.Gen a -> Hedgehog.Property
reflexive rel gen = Hedgehog.property do
  a <- Hedgehog.forAll gen
  rel a a Hedgehog.=== True

symmetric :: Show a => (a -> a -> Bool) -> Hedgehog.Gen a -> Hedgehog.Property
symmetric rel gen = Hedgehog.property do
  a <- Hedgehog.forAll gen
  b <- Hedgehog.forAll gen
  rel a b Hedgehog.=== rel b a

-- | Copies of earlier values make related pairs common, so the premise of
-- transitivity holds often enough to be tested.
transitive :: Show a => (a -> a -> Bool) -> Hedgehog.Gen a -> Hedgehog.Property
transitive rel gen = Hedgehog.property do
  a <- Hedgehog.forAll gen
  b <- Hedgehog.forAll (Gen.choice [gen, pure a])
  c <- Hedgehog.forAll (Gen.choice [gen, pure a, pure b])
  when (rel a b && rel b c) (rel a c Hedgehog.=== True)

equivalence ::
  Show a => TestName -> (a -> a -> Bool) -> Hedgehog.Gen a -> TestTree
equivalence name rel gen =
  testGroup
    name
    [ testProperty "reflexive" (reflexive rel gen),
      testProperty "symmetric" (symmetric rel gen),
      testProperty "transitive" (transitive rel gen)
    ]
