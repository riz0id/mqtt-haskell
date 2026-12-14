module Network.MQTT.Topic
  ( -- * TopicLevel
    TopicLevel (..),
    -- ** Basic Operations
    stringToTopicLevel,
    topicLevelToString,
    textToTopicLevel,
    topicLevelToText,
    -- * Topic
    Topic (..),
    -- ** Basic Operations
    mkTopicName,
    renderTopicName,
    childTopic,
    (</>),
    topicLast,
    topicParent,
    exactFilter,
    -- ** Query
    topicNameBytes,
    stripTopicPrefix,
    isDollarTopic,
    -- * TopicFilter
    TopicFilter (..),
    FilterLevel (..),
    -- ** Basic Operations
    mkTopicFilter,
    childFilter,
    renderTopicFilter,
    -- ** Query
    matches,
    -- * WildcardError
    WildcardError (..),
    -- * TopicNameError
    TopicNameError (..),
    -- * TopicFilterError
    TopicFilterError (..)
  )
where

import Control.Monad (when)
import Control.Monad.Except (MonadError (..))

import Data.Coerce (coerce)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NonEmpty
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Foreign (lengthWord8)

import Network.MQTT.Topic.Core (FilterLevel (..), Topic (..), TopicFilter (..),
                                TopicFilterError (..), TopicLevel (..),
                                TopicNameError (..), WildcardError (..),
                                mkTopicFilter, mkTopicName, renderTopicFilter,
                                renderTopicName, textToTopicLevel)

--------------------------------------------------------------------------------

isValidTopicLevelChar :: Char -> Bool
isValidTopicLevelChar c = c == '+' || c == '#'

-- TopicLevel - Basic Operations -----------------------------------------------

-- | Construct a 'TopicLevel' from a 'String' with validation.
--
-- @since 1.0.0

stringToTopicLevel :: MonadError TopicNameError m => String -> m TopicLevel
stringToTopicLevel = textToTopicLevel . Text.pack

-- | Convert the given 'TopicLevel' to a 'String'.
--
-- @since 1.0.0
topicLevelToString :: TopicLevel -> String
topicLevelToString = Text.unpack . topicLevelToText

-- | Convert the given 'TopicLevel' to a 'Text'.
--
-- @since 1.0.0
topicLevelToText :: TopicLevel -> Text
topicLevelToText = coerce

-- Topic - Basic Operations ----------------------------------------------------

infixl 5 </>

-- | Append a 'TopicLevel' to a 'Topic'.
(</>) :: Topic -> TopicLevel -> Topic
parent </> level = parent <> Topic (level :| [])

-- | Append a level to a topic name. The result must still encode to at most
-- 65,535 bytes.
childTopic :: MonadError TopicNameError m => Topic -> TopicLevel -> m Topic
childTopic parent level = do
  when (bytes > 65535) (throwError (TopicNameTooLong bytes))
  pure child
  where
    child :: Topic
    child = parent </> level

    bytes :: Int
    bytes = topicNameBytes child

-- | The last level of a topic name.
--
-- @since 1.0.0
topicLast :: Topic -> TopicLevel
topicLast = NonEmpty.last . topicLevels

-- | The topic name without its last level, or 'Nothing' for a name of one
-- level.
--
-- @since 1.0.0
topicParent :: Topic -> Maybe Topic
topicParent name = Topic <$> NonEmpty.nonEmpty (NonEmpty.init (topicLevels name))

-- | The filter that matches exactly the given topic name, and no other.
exactFilter :: Topic -> TopicFilter
exactFilter name = TopicFilter
  { filterLevels = map Literal (NonEmpty.toList (topicLevels name))
  , filterMultiLevel = False
  }

-- Topic - Query ---------------------------------------------------------------

-- | Strip the levels of the first name from the front of the second, level by
-- level, as 'Data.List.stripPrefix' does. 'Nothing' if the first name is not a
-- prefix of the second; otherwise the levels left over, empty when the names
-- are equal.
stripTopicPrefix :: Topic -> Topic -> Maybe [TopicLevel]
stripTopicPrefix prefix name = go (NonEmpty.toList (topicLevels prefix)) (NonEmpty.toList (topicLevels name))
  where
    go :: [TopicLevel] -> [TopicLevel] -> Maybe [TopicLevel]
    go [] rest = Just rest
    go (p : ps) (r : rs)
      | p == r = go ps rs
    go _ _ = Nothing

-- | The length of the topic name's UTF-8 encoding, in bytes.
topicNameBytes :: Topic -> Int
topicNameBytes = lengthWord8 . renderTopicName

-- | Whether the topic name begins with @$@, which excludes it from matching a
-- filter that begins with a wildcard (v3 §4.7.2; v5 MQTT-4.7.2-1).
isDollarTopic :: Topic -> Bool
isDollarTopic = Text.isPrefixOf (Text.singleton '$') . getTopicLevel . NonEmpty.head . topicLevels

-- TopicFilter - Basic Operations ----------------------------------------------

-- | Append a level to a topic filter. 'Nothing' if the filter ends in @#@,
-- since nothing may follow a multi-level wildcard.
--
-- @since 1.0.0
childFilter :: TopicFilter -> FilterLevel -> Maybe TopicFilter
childFilter filt level
  | filterMultiLevel filt = Nothing
  | otherwise = Just filt {filterLevels = filterLevels filt <> [level]}

-- TopicFilter - Query ---------------------------------------------------------

-- | Whether a topic name matches a topic filter. @+@ matches exactly one
-- level and @#@ matches its parent and any number of child levels, so
-- @sport/#@ matches @sport@ (v3 §4.7.1.2, §4.7.1.3; v5 §4.7.1.2, §4.7.1.3).
-- A filter whose first level is @+@ or @#@ does not match a topic name that
-- begins with @$@ (v3 §4.7.2; v5 MQTT-4.7.2-1).
matches :: TopicFilter -> Topic -> Bool
matches filt name
  | isDollarTopic name && dollarBlocked = False
  | otherwise = go (filterLevels filt) (NonEmpty.toList (topicLevels name))
  where
    dollarBlocked :: Bool
    dollarBlocked = case filterLevels filt of
      AnyLevel : _ -> True
      []           -> filterMultiLevel filt
      _            -> False

    go :: [FilterLevel] -> [TopicLevel] -> Bool
    go [] levels                 = filterMultiLevel filt || null levels
    go _ []                      = False
    go (f : fs) (level : levels) = levelMatches f level && go fs levels

    levelMatches :: FilterLevel -> TopicLevel -> Bool
    levelMatches AnyLevel _               = True
    levelMatches (Literal expected) level = expected == level
