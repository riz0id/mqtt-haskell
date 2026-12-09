{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Topic".
module MQTT.Topic
  ( tests,
    -- * Properties
    prop_referenceExamples,
    prop_matchesReference,
    prop_topicNameValid,
    prop_topicNameLength,
    -- * Reference
    refMatches,
  )
where

import Control.Monad (forM_)
import Data.Either (isRight)
import Data.Text (Text)
import Data.Text qualified as Text
import Hedgehog (Property, annotate, cover, forAll, property, withTests, (===))
import Test.Tasty (TestTree)

import Network.MQTT.Subscription (TopicFilter (..))
import Network.MQTT.Topic (TopicName (..), TopicNameError (..), lengthTopicName, matches, mkTopicName)
import Test.Gen.Topic (MatchPair (..), genFilterish, genMatchPair)
import Test.Tree (example, prop, spec, stages)

--------------------------------------------------------------------------------

-- | The spec examples check the reference first; then the library is checked
-- against the reference.
tests :: TestTree
tests =
  stages
    "Topic"
    [ example "referenceExamples" prop_referenceExamples,
      prop "matchesReference" prop_matchesReference,
      prop "topicNameValid" prop_topicNameValid,
      example "topicNameLength" prop_topicNameLength
    ]

-- | A naive matcher written from the spec text: @#@ absorbs the rest, @+@
-- one level, and a wildcard first level never matches a @$@ topic (v5
-- §4.7.1.2, §4.7.1.3, [MQTT-4.7.2-1]).
refMatches :: Text -> Text -> Bool
refMatches filt topic = not (dollar && wildFirst) && ok (levels filt) (levels topic)
  where
    levels :: Text -> [Text]
    levels = Text.splitOn "/"

    dollar :: Bool
    dollar = Text.take 1 topic == "$"

    wildFirst :: Bool
    wildFirst = take 1 (levels filt) `elem` [["+"], ["#"]]

    ok :: [Text] -> [Text] -> Bool
    ok ["#"] _ = True
    ok [] ts = null ts
    ok (f : fs) (x : xs) = (f == "+" || f == x) && ok fs xs
    ok _ [] = False

-- | The examples of v3 §4.7 and v5 §4.7: filter, topic, whether they match.
specExamples :: [(Text, Text, Bool)]
specExamples =
  [ ("sport/#", "sport", True),
    ("sport/#", "sport/", True),
    ("sport/#", "sport/tennis/player1", True),
    ("#", "a/b/c", True),
    ("sport/#", "sports", False),
    ("sport/+", "sport", False),
    ("sport/+", "sport/", True),
    ("sport/+", "sport/tennis", True),
    ("sport/+", "sport/tennis/p1", False),
    ("+/tennis/#", "sport/tennis/p1", True),
    ("+", "a", True),
    ("+", "a/b", False),
    ("+/+", "/finance", True),
    ("/+", "/finance", True),
    ("+", "/finance", False),
    ("a/b", "a/b", True),
    ("A/b", "a/b", False),
    ("#", "$SYS/x", False),
    ("+/x", "$SYS/x", False),
    ("+", "$SYS", False),
    ("$SYS/#", "$SYS/x", True),
    ("$SYS/+", "$SYS/x", True),
    ("a/+", "a/$b", True),
    ("a/#", "a/$b/c", True)
  ]

-- | The reference and the library both give the spec's answer on every spec
-- example.
prop_referenceExamples :: Property
prop_referenceExamples = property do
  spec "v5 §4.7.1.2, §4.7.1.3, MQTT-4.7.2-1"
  forM_ specExamples \(f, t, want) -> do
    annotate (Text.unpack f <> " against " <> Text.unpack t)
    refMatches f t === want
    matches (TopicFilter f) (TopicName t) === want

prop_matchesReference :: Property
prop_matchesReference = withTests 1000 $ property do
  MatchPair f t <- forAll genMatchPair
  let want = refMatches f t
  cover 20 "matches" want
  cover 20 "does not match" (not want)
  cover 5 "$ topic" (Text.take 1 t == "$")
  matches (TopicFilter f) (TopicName t) === want

-- | A topic name is non-empty, has no U+0000 and no wildcard (v5
-- [MQTT-4.7.3-1], [MQTT-4.7.3-2], [MQTT-3.3.2-2]).
prop_topicNameValid :: Property
prop_topicNameValid = withTests 1000 $ property do
  t <- forAll genFilterish
  cover 5 "valid" (isRight (refTopicName t))
  mkTopicName t === (TopicName t <$ refTopicName t)
  where
    refTopicName :: Text -> Either TopicNameError ()
    refTopicName t
      | Text.null t = Left TopicNameEmpty
      | Text.elem '\0' t = Left TopicNameContainsNull
      | Text.any (`elem` ['+', '#']) t = Left TopicNameContainsWildcard
      | otherwise = Right ()

-- | The limit is 65,535 bytes of UTF-8 (v5 [MQTT-4.7.3-3]); the length is in
-- characters.
prop_topicNameLength :: Property
prop_topicNameLength = property do
  fmap lengthTopicName (mkTopicName (Text.replicate 65535 "a")) === Right 65535
  mkTopicName (Text.replicate 65536 "a") === Left (TopicNameTooLong 65536)
  mkTopicName (Text.replicate 32768 "é") === Left (TopicNameTooLong 65536)
  fmap lengthTopicName (mkTopicName (Text.replicate 32767 "é")) === Right 32767
