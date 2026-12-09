module Test.Laws.Bounded
  ( -- * Properties
    lowerBound,
    upperBound,
    -- * Tests
    bounds,
  )
where

import Test.QuickCheck (Gen, Property, forAll)
import Test.Tasty (TestName, TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

--------------------------------------------------------------------------------

lowerBound :: (Show a, Bounded a) => (a -> a -> Bool) -> Gen a -> Property
lowerBound rel gen = forAll gen (rel minBound)

upperBound :: (Show a, Bounded a) => (a -> a -> Bool) -> Gen a -> Property
upperBound rel gen = forAll gen (`rel` maxBound)

bounds :: (Show a, Bounded a) => TestName -> (a -> a -> Bool) -> Gen a -> TestTree
bounds name rel gen =
  testGroup
    name
    [ testProperty "minBound is least" (lowerBound rel gen),
      testProperty "maxBound is greatest" (upperBound rel gen)
    ]
