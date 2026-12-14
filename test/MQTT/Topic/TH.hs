{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes       #-}
{-# LANGUAGE ViewPatterns      #-}

-- | Tests for "Network.MQTT.Topic.TH". The quoted patterns and expressions
-- are compiled here, and checked against the library on generated values.
module MQTT.Topic.TH
  ( tests,
    -- * Properties
    prop_expressionRoundTrip,
    prop_patternMatchesReference,
    prop_hashExpressionRoundTrip,
    prop_hashPatternMatchesReference,
    prop_literalQuote,
  )
where

import Data.Foldable (toList)
import Data.Maybe (isJust)
import Hedgehog (Property, cover, forAll, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Test.Tasty (TestTree)

import Network.MQTT.Topic (Topic, TopicLevel (..), renderTopicName,
                           stripTopicPrefix, topicLevels, (</>))
import Network.MQTT.Topic.TH (topic)
import Test.Gen.Topic (genTopicLevel, genTopicName)
import Test.Tree (example, prop, stages)

--------------------------------------------------------------------------------

-- | The quoted pattern and expression agree with the library's own matching
-- and building.
tests :: TestTree
tests =
  stages
    "Topic.TH"
    [ prop "expressionRoundTrip" prop_expressionRoundTrip,
      prop "patternMatchesReference" prop_patternMatchesReference,
      prop "hashExpressionRoundTrip" prop_hashExpressionRoundTrip,
      prop "hashPatternMatchesReference" prop_hashPatternMatchesReference,
      example "literalQuote" prop_literalQuote
    ]

sensorRoom :: Topic -> Maybe TopicLevel
sensorRoom [topic|sensors/+room/temp|] = Just room
sensorRoom _                           = Nothing

devicePath :: Topic -> Maybe (TopicLevel, [TopicLevel])
devicePath [topic|devices/+dev/#rest|] = Just (dev, rest)
devicePath _                           = Nothing

sensorTopic :: TopicLevel -> Topic
sensorTopic room = [topic|sensors/+room/temp|]

deviceTopic :: TopicLevel -> [TopicLevel] -> Topic
deviceTopic dev rest = [topic|devices/+dev/#rest|]

controlSession :: Topic -> Maybe ([TopicLevel], TopicLevel)
controlSession [topic|#base/session/+sid/control|] = Just (base, sid)
controlSession _                                   = Nothing

controlTopic :: Topic -> TopicLevel -> Topic
controlTopic base sid = [topic|#base/session/+sid/control|]

-- | A name built by the expression is matched by the pattern, and its text is
-- the levels around the hole.
prop_expressionRoundTrip :: Property
prop_expressionRoundTrip = withTests 1000 $ property do
  room <- forAll genTopicLevel
  sensorRoom (sensorTopic room) === Just room
  renderTopicName (sensorTopic room) === "sensors/" <> getTopicLevel room <> "/temp"

-- | The pattern functions give what the library's prefix stripping gives.
prop_patternMatchesReference :: Property
prop_patternMatchesReference = withTests 1000 $ property do
  name <-
    forAll
      ( Gen.choice
          [ genTopicName,
            devicesName <$> genTopicLevel <*> genTopicName,
            sensorsName <$> genTopicLevel <*> Gen.element [TopicLevel "temp", TopicLevel "hum"]
          ]
      )
  cover 10 "devices" (isJust (devicePath name))
  cover 10 "sensors" (isJust (sensorRoom name))
  devicePath name === devicesReference name
  sensorRoom name === sensorsReference name
  where
    devicesName :: TopicLevel -> Topic -> Topic
    devicesName dev rest = ("devices" </> dev) <> rest

    sensorsName :: TopicLevel -> TopicLevel -> Topic
    sensorsName room suffix = ("sensors" </> room) </> suffix

    devicesReference :: Topic -> Maybe (TopicLevel, [TopicLevel])
    devicesReference name = case stripTopicPrefix "devices" name of
      Just (dev : rest) -> Just (dev, rest)
      _                 -> Nothing

    sensorsReference :: Topic -> Maybe TopicLevel
    sensorsReference name = case stripTopicPrefix "sensors" name of
      Just [room, suffix] | getTopicLevel suffix == "temp" -> Just room
      _                                                    -> Nothing

-- | A @#@ in an expression takes a topic name or a list of levels, and the
-- pattern with the same text gives them back as a list.
prop_hashExpressionRoundTrip :: Property
prop_hashExpressionRoundTrip = withTests 1000 $ property do
  base <- forAll genTopicName
  sid <- forAll genTopicLevel
  controlSession (controlTopic base sid) === Just (toList (topicLevels base), sid)
  renderTopicName (controlTopic base sid)
    === renderTopicName base <> "/session/" <> getTopicLevel sid <> "/control"
  dev <- forAll genTopicLevel
  rest <- forAll (Gen.list (Range.linear 0 3) genTopicLevel)
  devicePath (deviceTopic dev rest) === Just (dev, rest)

-- | A pattern with a @#@ before other levels matches the levels after it at
-- the end of the name, and binds the levels before them.
prop_hashPatternMatchesReference :: Property
prop_hashPatternMatchesReference = withTests 1000 $ property do
  name <- forAll (Gen.choice [genTopicName, controlTopic <$> genTopicName <*> genTopicLevel])
  cover 10 "control" (isJust (controlSession name))
  controlSession name === reference name
  where
    reference :: Topic -> Maybe ([TopicLevel], TopicLevel)
    reference name = case reverse (toList (topicLevels name)) of
      control : sid : session : base
        | getTopicLevel control == "control", getTopicLevel session == "session" -> Just (reverse base, sid)
      _ -> Nothing

-- | A literal quote is the topic name of its text.
prop_literalQuote :: Property
prop_literalQuote = property do
  [topic|a/b|] === "a/b"
