{-# LANGUAGE OverloadedStrings #-}

-- | Generators for topic names, topic filters and subscription filters.
module Test.Gen.Topic
  ( -- * Topic levels
    genTopicLevel,
    -- * Topic names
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

import Control.DeepSeq (NFData)
import Data.Data (Data)
import Data.List.NonEmpty qualified as NonEmpty
import Data.Text (Text)
import Data.Text qualified as Text
import GHC.Generics (Generic)
import Hedgehog (Gen)
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range

import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Core (ProtocolVersion (..))
import Network.MQTT.Subscription (SharedFilter (..), SubscriptionFilter (..))
import Network.MQTT.Topic (FilterLevel (..), Topic (..), TopicFilter (..),
                           TopicLevel (..), mkTopicFilter, renderTopicFilter)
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

-- | A topic level, possibly empty.
genTopicLevel :: Gen TopicLevel
genTopicLevel = TopicLevel <$> genLevel

-- | A valid topic name: one to four levels of any characters but @+@, @#@ and
-- U+0000. A name that would be a single empty level becomes @a@, since a name
-- has at least one character.
genTopicName :: Gen Topic
genTopicName = do
  levels <- Gen.list (Range.linear 1 4) genLevel
  pure (Topic (NonEmpty.fromList (TopicLevel <$> noLoneEmpty levels)))
  where
    noLoneEmpty :: [Text] -> [Text]
    noLoneEmpty [""]   = ["a"]
    noLoneEmpty levels = levels

-- | A Response Topic has no wildcards (v5 [MQTT-3.3.2-14]).
genResponseTopic :: Gen Topic
genResponseTopic = genTopicName

-- | A valid topic filter: levels, some of them @+@, and perhaps a final @#@.
genTopicFilter :: Gen TopicFilter
genTopicFilter = do
  levels <- Gen.list (Range.linear 1 4) (Gen.frequency [(3, Literal <$> genTopicLevel), (1, pure AnyLevel)])
  hash <- Gen.bool
  pure
    TopicFilter
      { filterLevels = if hash then init levels else lone levels,
        filterMultiLevel = hash
      }
  where
    -- A filter that would be a single empty level is a single @a@ instead,
    -- since a filter has at least one character.
    lone :: [FilterLevel] -> [FilterLevel]
    lone [Literal (TopicLevel "")] = [Literal (TopicLevel "a")]
    lone levels                    = levels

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
    notShare filt
      | "$share/" `Text.isPrefixOf` renderTopicFilter filt =
          either (error . show) id (mkTopicFilter ("a" <> renderTopicFilter filt))
      | otherwise = filt

--------------------------------------------------------------------------------

-- | A topic and a filter derived from it, so that they match about half the
-- time.
data MatchPair = MatchPair
  { pairFilter :: TopicFilter,
    pairTopic  :: Topic
  }
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | How a filter level is derived from a topic level.
data Edit
  = Keep
  | Plus
  | Change Text
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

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
      filt = case hashAt of
        Nothing -> TopicFilter (levels <> (Literal . TopicLevel <$> extra)) False
        Just k -> TopicFilter (take k levels) True
  pure MatchPair {pairFilter = filt, pairTopic = Topic (NonEmpty.fromList (TopicLevel <$> topic))}
  where
    genEdit :: Gen Edit
    genEdit = Gen.frequency [(3, pure Keep), (2, pure Plus), (2, Change <$> genSmallLevel)]

    apply :: Edit -> Text -> FilterLevel
    apply Keep level       = Literal (TopicLevel level)
    apply Plus _           = AnyLevel
    apply (Change level) _ = Literal (TopicLevel level)

-- | Text over a tiny alphabet of the characters that decide validity, so that
-- valid and invalid filters, names and shared subscriptions are all common.
genFilterish :: Gen Text
genFilterish = Text.concat <$> Gen.list (Range.linear 0 8) (Gen.element ["a", "/", "+", "#", "$share/", "\0", "é"])
