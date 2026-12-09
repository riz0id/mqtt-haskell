module Test.Laws.Ord
  ( -- * Properties
    antisymmetric,
    total,
    -- * Tests
    totalOrder,
  )
where

import Test.Laws.Eq (reflexive, transitive)
import Test.QuickCheck (Gen, Property, forAll, oneof)
import Test.Tasty (TestName, TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

--------------------------------------------------------------------------------

antisymmetric :: (Show a, Eq a) => (a -> a -> Bool) -> Gen a -> Property
antisymmetric rel gen =
  forAll gen \a ->
    forAll (oneof [gen, pure a]) \b ->
      not (rel a b && rel b a) || a == b

total :: Show a => (a -> a -> Bool) -> Gen a -> Property
total rel gen =
  forAll gen \a ->
    forAll (oneof [gen, pure a]) \b ->
      rel a b || rel b a

totalOrder :: (Show a, Eq a) => TestName -> (a -> a -> Bool) -> Gen a -> TestTree
totalOrder name rel gen =
  testGroup
    name
    [ testProperty "reflexive" (reflexive rel gen),
      testProperty "antisymmetric" (antisymmetric rel gen),
      testProperty "transitive" (transitive rel gen),
      testProperty "total" (total rel gen)
    ]
