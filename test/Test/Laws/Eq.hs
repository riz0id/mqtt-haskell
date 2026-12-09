module Test.Laws.Eq
  ( -- * Properties
    reflexive,
    transitive,
  )
where

import Test.QuickCheck (Gen, Property, forAll, oneof)

--------------------------------------------------------------------------------

reflexive :: Show a => (a -> a -> Bool) -> Gen a -> Property
reflexive rel gen = forAll gen \a -> rel a a

-- | Copies of earlier values make related pairs common, so the premise of
-- transitivity holds often enough to be tested.
transitive :: Show a => (a -> a -> Bool) -> Gen a -> Property
transitive rel gen =
  forAll gen \a ->
    forAll (oneof [gen, pure a]) \b ->
      forAll (oneof [gen, pure a, pure b]) \c ->
        not (rel a b && rel b c) || rel a c
