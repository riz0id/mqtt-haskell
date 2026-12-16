{- HLINT ignore "Redundant compare" -}
{- HLINT ignore "Use <=" -}

-- | Class laws over a generator, as test groups named after the type.
module Test.Laws
  ( -- * Groups
    laws,
    -- * Laws
    eqLaws,
    ordLaws,
    boundedLaws,
    enumLaws,
    jsonRoundTrip,
  )
where

import Data.Aeson (FromJSON, ToJSON, eitherDecode, encode)
import Hedgehog (Gen, assert, forAll, property, withTests, (/==), (===))
import Hedgehog.Gen qualified as Gen
import Test.Tasty (TestName, TestTree, testGroup)

import Test.Tree (law)

--------------------------------------------------------------------------------

-- | The Eq, Ord, Bounded and Enum laws for one type.
laws :: (Bounded a, Enum a, Ord a, Show a) => TestName -> Gen a -> TestTree
laws name gen = testGroup name (eqLaws gen <> ordLaws gen <> boundedLaws gen <> enumLaws gen)

-- | A value survives encoding to JSON and decoding back.
jsonRoundTrip :: (Eq a, Show a, ToJSON a, FromJSON a) => TestName -> Gen a -> TestTree
jsonRoundTrip name gen = law name $ withTests 1000 $ property do
  a <- forAll gen
  eitherDecode (encode a) === Right a

-- | A second value equal to the first about half the time, so the premises
-- of the laws hold often enough to be tested. It shrinks to the equal value.
near :: a -> Gen a -> Gen a
near a gen = Gen.choice [pure a, gen]

--------------------------------------------------------------------------------

eqLaws :: (Eq a, Show a) => Gen a -> [TestTree]
eqLaws gen =
  [ law "reflexive" $ withTests 1000 $ property do
      a <- forAll gen
      assert (a == a),
    law "symmetric" $ withTests 1000 $ property do
      a <- forAll gen
      b <- forAll (near a gen)
      (a == b) === (b == a),
    law "transitive" $ withTests 1000 $ property do
      a <- forAll gen
      b <- forAll (near a gen)
      c <- forAll (Gen.choice [pure a, pure b, gen])
      assert (not (a == b && b == c) || a == c)
  ]

ordLaws :: (Ord a, Show a) => Gen a -> [TestTree]
ordLaws gen =
  [ law "antisymmetric" $ withTests 1000 $ property do
      a <- forAll gen
      b <- forAll (near a gen)
      assert (not (a <= b && b <= a) || a == b),
    law "total" $ withTests 1000 $ property do
      a <- forAll gen
      b <- forAll gen
      assert (a <= b || b <= a),
    law "orderTransitive" $ withTests 1000 $ property do
      a <- forAll gen
      b <- forAll (near a gen)
      c <- forAll (Gen.choice [pure a, pure b, gen])
      assert (not (a <= b && b <= c) || a <= c),
    law "compareAgrees" $ withTests 1000 $ property do
      a <- forAll gen
      b <- forAll (near a gen)
      (compare a b == EQ) === (a == b)
      (compare a b /= GT) === (a <= b)
  ]

boundedLaws :: (Bounded a, Ord a, Show a) => Gen a -> [TestTree]
boundedLaws gen =
  [ law "withinBounds" $ withTests 1000 $ property do
      a <- forAll gen
      assert (minBound <= a)
      assert (a <= maxBound)
  ]

-- | 'fromEnum' is injective and agrees with the order, 'succ' steps by one,
-- and enumerations stop at 'maxBound'.
enumLaws :: forall a. (Bounded a, Enum a, Ord a, Show a) => Gen a -> [TestTree]
enumLaws gen =
  [ law "enumRoundTrip" $ withTests 1000 $ property do
      a <- forAll gen
      toEnum (fromEnum a) === a,
    law "enumOrder" $ withTests 1000 $ property do
      a <- forAll gen
      b <- forAll (near a gen)
      compare (fromEnum a) (fromEnum b) === compare a b,
    law "succStep" $ withTests 1000 $ property do
      a <- forAll gen
      if a == maxBound
        then pure ()
        else do
          fromEnum (succ a) === fromEnum a + 1
          pred (succ a) === a,
    law "enumFromStops" $ withTests 1 $ property do
      [pred greatest ..] === [pred greatest, greatest]
      [pred greatest, greatest ..] === [pred greatest, greatest]
      [greatest ..] === [greatest]
      take 2 [minBound, succ minBound ..] === [minBound, succ (minBound :: a)]
      greatest /== minBound
  ]
  where
    greatest :: a
    greatest = maxBound
