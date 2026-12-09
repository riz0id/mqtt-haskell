module Test.Laws.Bounded
  ( -- * Properties
    lowerBound,
    upperBound,
    -- * Tests
    bounds,
  )
where

import Hedgehog qualified
import Test.Tasty (TestName, TestTree, testGroup)
import Test.Tasty.Hedgehog (testProperty)

--------------------------------------------------------------------------------

lowerBound ::
  (Show a, Bounded a) => (a -> a -> Bool) -> Hedgehog.Gen a -> Hedgehog.Property
lowerBound rel gen = Hedgehog.property do
  a <- Hedgehog.forAll gen
  rel minBound a Hedgehog.=== True

upperBound ::
  (Show a, Bounded a) => (a -> a -> Bool) -> Hedgehog.Gen a -> Hedgehog.Property
upperBound rel gen = Hedgehog.property do
  a <- Hedgehog.forAll gen
  rel a maxBound Hedgehog.=== True

bounds ::
  (Show a, Bounded a) => TestName -> (a -> a -> Bool) -> Hedgehog.Gen a -> TestTree
bounds name rel gen =
  testGroup
    name
    [ testProperty "minBound is least" (lowerBound rel gen),
      testProperty "maxBound is greatest" (upperBound rel gen)
    ]
