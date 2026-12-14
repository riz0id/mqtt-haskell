-- | Building the test tree: named properties, one-off examples, and the
-- dependencies between tests.
module Test.Tree
  ( -- * Leaves
    prop,
    propAt,
    law,
    example,
    exampleAt,
    -- * Dependencies
    stages,
    requires,
    -- * Failure reports
    spec,
    hex,
  )
where

import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.List (intercalate)
import Data.String (fromString)
import Data.Word (Word8)
import Hedgehog (MonadTest, Property, PropertyName, footnote, withTests)
import Numeric (showHex)
import Test.Tasty (DependencyType (..), TestName, TestTree, after,
                   dependentTestGroup, localOption)
import Test.Tasty.Hedgehog (HedgehogTestLimit (..), testPropertyNamed)

--------------------------------------------------------------------------------

-- | A property leaf. The leaf name is the property's binding without its
-- @prop_@ prefix, so hedgehog's replay hint names a binding that exists.
prop :: TestName -> Property -> TestTree
prop name = testPropertyNamed name (fromString ("prop_" <> name))

-- | A property leaf whose binding takes an argument, such as the protocol
-- version, so that one binding serves a leaf in each of several groups.
propAt :: Show a => a -> TestName -> Property -> TestTree
propAt argument name = testPropertyNamed name (fromString ("(prop_" <> name <> " " <> show argument <> ")"))

-- | A law leaf from "Test.Laws", whose property is named by the law.
law :: TestName -> Property -> TestTree
law name = testPropertyNamed name (fromString ("Test.Laws." <> name) :: PropertyName)

-- | A one-off check. It runs once whatever @--hedgehog-tests@ says, so a deep
-- fuzzing run does not repeat it.
example :: TestName -> Property -> TestTree
example name = once (prop name)

-- | 'example' for a binding that takes an argument, as 'propAt'.
exampleAt :: Show a => a -> TestName -> Property -> TestTree
exampleAt argument name = once (propAt argument name)

once :: (Property -> TestTree) -> Property -> TestTree
once leaf = localOption (HedgehogTestLimit (Just 1)) . leaf . withTests 1

-- | A group whose members run in order, each only if the ones before it
-- passed. Selecting a later member with @-p@ still runs the earlier ones.
stages :: TestName -> [TestTree] -> TestTree
stages name = dependentTestGroup name AllSucceed

-- | The tree runs after the tests at these dot-separated paths, and only if
-- they all passed. A path names a leaf or every test in a group. A path that
-- @-p@ filtered out is no dependency.
requires :: [String] -> TestTree -> TestTree
requires paths = after AllSucceed (intercalate " || " (map under paths))
  where
    under :: String -> String
    under path =
      "($0 == \"" <> path <> "\" || substr($0, 1, " <> show (length path + 1) <> ") == \"" <> path <> ".\")"

-- | Name the specification clause a failure breaks.
spec :: MonadTest m => String -> m ()
spec clause = footnote ("spec: " <> clause)

-- | Bytes as hex, for failure reports.
hex :: ByteString -> String
hex = unwords . map byte . ByteString.unpack
  where
    byte :: Word8 -> String
    byte b = (if b < 16 then ('0' :) else id) (showHex b "")
