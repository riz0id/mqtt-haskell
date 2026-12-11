{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE ViewPatterns #-}

-- | Tests for "Network.MQTT.Topic.TH". The quoted patterns and expressions
-- are compiled here, and checked against the library on generated values.
module MQTT.Topic.TH
  ( tests,
    -- * Properties
    prop_expressionRoundTrip,
    prop_patternMatchesReference,
    prop_literalQuote,
  )
where

import Data.Maybe (isJust)
import Hedgehog (Property, cover, forAll, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Test.Tasty (TestTree)

import Network.MQTT.Topic
  ( TopicLevel (..),
    TopicName,
    renderTopicName,
    stripTopicPrefix,
    (</>),
  )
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
      example "literalQuote" prop_literalQuote
    ]

sensorRoom :: TopicName -> Maybe TopicLevel
sensorRoom [topic|sensors/+room/temp|] = Just room
sensorRoom _ = Nothing

devicePath :: TopicName -> Maybe (TopicLevel, [TopicLevel])
devicePath [topic|devices/+dev/#rest|] = Just (dev, rest)
devicePath _ = Nothing

sensorTopic :: TopicLevel -> TopicName
sensorTopic room = [topic|sensors/+room/temp|]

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
    devicesName :: TopicLevel -> TopicName -> TopicName
    devicesName dev rest = ("devices" </> dev) <> rest

    sensorsName :: TopicLevel -> TopicLevel -> TopicName
    sensorsName room suffix = ("sensors" </> room) </> suffix

    devicesReference :: TopicName -> Maybe (TopicLevel, [TopicLevel])
    devicesReference name = case stripTopicPrefix "devices" name of
      Just (dev : rest) -> Just (dev, rest)
      _ -> Nothing

    sensorsReference :: TopicName -> Maybe TopicLevel
    sensorsReference name = case stripTopicPrefix "sensors" name of
      Just [room, suffix] | getTopicLevel suffix == "temp" -> Just room
      _ -> Nothing

-- | A literal quote is the topic name of its text.
prop_literalQuote :: Property
prop_literalQuote = property do
  [topic|a/b|] === "a/b"
