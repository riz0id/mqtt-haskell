{-# LANGUAGE OverloadedStrings #-}

-- | Generators for topic names, topic filters and subscription filters.
module Test.Gen.Topic
  ( -- * Topic names
    genTopicName,
    genResponseTopic,
    -- * Filters
    genTopicFilter,
    genShareGroup,
    genSubscriptionFilter,
    -- * Matching
    MatchPair (..),
    genMatchPair,
    -- * Validation
    genFilterish,
  )
where

import Data.Text (Text)
import Data.Text qualified as Text
import Hedgehog (Gen)
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range

import Network.MQTT.Core (ProtocolVersion (..))
import Network.MQTT.Subscription (SharedFilter (..), SubscriptionFilter (..), TopicFilter (..))
import Network.MQTT.Topic (TopicName (..))
import Test.Gen.Core (genChar)

--------------------------------------------------------------------------------

-- | A character that can stand in a topic level: not U+0000, @/@, @+@ or @#@,
-- which become @_@.
genLevelChar :: Gen Char
genLevelChar = avoid <$> genChar
  where
    avoid :: Char -> Char
    avoid c
      | c `elem` ['/', '+', '#'] = '_'
      | otherwise = c

-- | One level of a topic, possibly empty.
genLevel :: Gen Text
genLevel = Gen.text (Range.linear 0 4) genLevelChar

-- | Levels joined with @/@; an empty name becomes @a@, since a name has at
-- least one character.
joinLevels :: [Text] -> Text
joinLevels levels = case Text.intercalate "/" levels of
  "" -> "a"
  t -> t

-- | A valid topic name: one to four levels of any characters but @+@, @#@ and
-- U+0000.
genTopicName :: Gen TopicName
genTopicName = TopicName . joinLevels <$> Gen.list (Range.linear 1 4) genLevel

-- | A Response Topic has no wildcards (v5 [MQTT-3.3.2-14]).
genResponseTopic :: Gen Text
genResponseTopic = getTopicName <$> genTopicName

-- | A valid topic filter: levels, some of them @+@, and perhaps a final @#@.
genTopicFilter :: Gen TopicFilter
genTopicFilter = do
  levels <- Gen.list (Range.linear 1 4) (Gen.frequency [(3, genLevel), (1, pure "+")])
  hash <- Gen.bool
  pure (TopicFilter (joinLevels (if hash then init levels <> ["#"] else levels)))

-- | A share name: non-empty, no @/@, @+@, @#@ or U+0000 (v5 §4.8.2).
genShareGroup :: Gen Text
genShareGroup = Gen.text (Range.linear 1 4) genLevelChar

-- | A filter valid for the version: shared ones only in MQTT 5.0. A plain
-- filter never starts with @$share/@, so it renders and parses back as itself.
genSubscriptionFilter :: ProtocolVersion -> Gen SubscriptionFilter
genSubscriptionFilter MQTT311 = PlainFilter <$> genPlainFilter
genSubscriptionFilter MQTT50 =
  Gen.choice
    [ PlainFilter <$> genPlainFilter,
      SharedSubscription <$> (SharedFilter <$> genShareGroup <*> genTopicFilter)
    ]

genPlainFilter :: Gen TopicFilter
genPlainFilter = notShare <$> genTopicFilter
  where
    notShare :: TopicFilter -> TopicFilter
    notShare (TopicFilter t)
      | "$share/" `Text.isPrefixOf` t = TopicFilter ("a" <> t)
      | otherwise = TopicFilter t

--------------------------------------------------------------------------------

-- | A topic and a filter derived from it, so that they match about half the
-- time.
data MatchPair = MatchPair
  { pairFilter :: Text,
    pairTopic :: Text
  }
  deriving stock (Eq, Show)

-- | How a filter level is derived from a topic level.
data Edit
  = Keep
  | Plus
  | Change Text

-- | Levels from a small alphabet, including empty and @$@ levels.
genSmallLevel :: Gen Text
genSmallLevel = Gen.element ["a", "b", "", "sport", "$SYS", "$x"]

-- | A topic, and a filter made from it by replacing levels with @+@ or other
-- levels, cutting it short with @#@, or adding a level. Shrinks towards the
-- filter equal to the topic.
genMatchPair :: Gen MatchPair
genMatchPair = do
  topic <- Gen.list (Range.linear 1 4) genSmallLevel
  edits <- traverse (const genEdit) topic
  hashAt <- Gen.choice [pure Nothing, Just <$> Gen.int (Range.constant 0 (length topic))]
  extra <- Gen.list (Range.constant 0 1) genSmallLevel
  let levels = zipWith apply edits topic
      filt = maybe (levels <> extra) (\k -> take k levels <> ["#"]) hashAt
  pure MatchPair {pairFilter = Text.intercalate "/" filt, pairTopic = Text.intercalate "/" topic}
  where
    genEdit :: Gen Edit
    genEdit = Gen.frequency [(3, pure Keep), (2, pure Plus), (2, Change <$> genSmallLevel)]

    apply :: Edit -> Text -> Text
    apply Keep level = level
    apply Plus _ = "+"
    apply (Change level) _ = level

-- | Text over a tiny alphabet of the characters that decide validity, so that
-- valid and invalid filters, names and shared subscriptions are all common.
genFilterish :: Gen Text
genFilterish = Text.concat <$> Gen.list (Range.linear 0 8) (Gen.element ["a", "/", "+", "#", "$share/", "\0", "é"])
