module Test.Laws.Eq
  ( -- * Properties
    reflexive,
    symmetric,
    transitive,
    -- * Tests
    equivalence,
  )
where

import Test.QuickCheck (Gen, Property, forAll, oneof, (===))
import Test.Tasty (TestName, TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

--------------------------------------------------------------------------------

reflexive :: Show a => (a -> a -> Bool) -> Gen a -> Property
reflexive rel gen = forAll gen \a -> rel a a

symmetric :: Show a => (a -> a -> Bool) -> Gen a -> Property
symmetric rel gen =
  forAll gen \a ->
    forAll gen \b ->
      rel a b === rel b a

-- | Copies of earlier values make related pairs common, so the premise of
-- transitivity holds often enough to be tested.
transitive :: Show a => (a -> a -> Bool) -> Gen a -> Property
transitive rel gen =
  forAll gen \a ->
    forAll (oneof [gen, pure a]) \b ->
      forAll (oneof [gen, pure a, pure b]) \c ->
        not (rel a b && rel b c) || rel a c

equivalence :: Show a => TestName -> (a -> a -> Bool) -> Gen a -> TestTree
equivalence name rel gen =
  testGroup
    name
    [ testProperty "reflexive" (reflexive rel gen),
      testProperty "symmetric" (symmetric rel gen),
      testProperty "transitive" (transitive rel gen)
    ]
