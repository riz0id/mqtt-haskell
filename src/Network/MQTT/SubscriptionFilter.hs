module Network.MQTT.SubscriptionFilter
  ( -- * SubscriptionFilter
    SubscriptionFilter (..),
    -- * SharedFilter
    SharedFilter (..),
    -- ** Basic Operations
    mkSharedFilter,
    -- * SharedFilterError
    SharedFilterError (..),
    -- * TopicFilter
    TopicFilter (..),
    -- ** Basic Operations
    mkTopicFilter,
    -- * TopicFilterError
    TopicFilterError (..)
  )
where

import Data.ByteString qualified as ByteString
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Encoding qualified as Text

-- SubscriptionFilter ----------------------------------------------------------

-- | A filter as it appears in SUBSCRIBE and UNSUBSCRIBE.
data SubscriptionFilter
  = PlainFilter TopicFilter
  | SharedSubscription SharedFilter
  deriving stock (Eq, Ord, Show)

-- SharedFilter ----------------------------------------------------------------

-- | Shared subscription, written @$share/{group}/{filter}@ (v5 §4.8.2).
data SharedFilter = SharedFilter
  { sharedGroup :: Text
    -- ^ the share name; non-empty, with no @/@, @+@ or @#@
  , sharedFilter :: TopicFilter
    -- ^ the filter the group subscribes to
  }
  deriving stock (Eq, Ord, Show)

-- SharedFilter - Basic Operations ---------------------------------------------

-- | Build a shared subscription from a group name and a filter. The group
-- must be non-empty and must not contain @/@, @+@ or @#@ (v5 §4.8.2,
-- MQTT-4.8.2-2). The filter is taken as given.
mkSharedFilter :: Text -> TopicFilter -> Either SharedFilterError SharedFilter
mkSharedFilter group filt
  | Text.null group = Left SharedGroupEmpty
  | Text.any (\c -> c == '/' || c == '+' || c == '#') group =
      Left SharedGroupInvalidChar
  | otherwise = Right (SharedFilter group filt)

-- TopicFilter -----------------------------------------------------------------

-- | Topic filter, which may contain @+@ and @#@ (v3 §4.7.1).
newtype TopicFilter = TopicFilter
  { getTopicFilter :: Text }
  deriving stock (Eq, Ord, Show)

-- TopicFilter - Basic Operations ----------------------------------------------

-- | Validate a topic filter. It must be non-empty, contain no U+0000, and
-- encode to at most 65,535 bytes of UTF-8. @+@ must occupy a whole level, and
-- @#@ must occupy a whole level and be the last one (v3 §4.7.1; v5
-- MQTT-4.7.1-1, MQTT-4.7.1-2, MQTT-4.7.3-1 to MQTT-4.7.3-3).
mkTopicFilter :: Text -> Either TopicFilterError TopicFilter
mkTopicFilter txt
  | Text.null txt = Left TopicFilterEmpty
  | Text.any (== '\0') txt = Left TopicFilterContainsNull
  | n > 65535 = Left (TopicFilterTooLong n)
  | otherwise = go (Text.splitOn (Text.singleton '/') txt)
  where
    n = ByteString.length (Text.encodeUtf8 txt)

    go [] = Right (TopicFilter txt)
    go (level : rest)
      | Text.any (== '+') level && level /= Text.singleton '+' =
          Left TopicFilterPlusNotWholeLevel
      | Text.any (== '#') level && level /= Text.singleton '#' =
          Left TopicFilterHashNotWholeLevel
      | level == Text.singleton '#' && not (null rest) =
          Left TopicFilterHashNotLast
      | otherwise = go rest

-- TopicFilterError ------------------------------------------------------------

-- | The reason a 'Text' is not a valid topic filter.
data TopicFilterError
  = TopicFilterEmpty
    -- ^ the filter has no characters
  | TopicFilterContainsNull
    -- ^ the filter contains U+0000
  | TopicFilterTooLong Int
    -- ^ the UTF-8 encoding is over 65,535 bytes; carries the actual length
  | TopicFilterPlusNotWholeLevel
    -- ^ a @+@ shares a level with other characters
  | TopicFilterHashNotWholeLevel
    -- ^ a @#@ shares a level with other characters
  | TopicFilterHashNotLast
    -- ^ a @#@ level is followed by another level
  deriving stock (Eq, Show)

-- SharedFilterError -----------------------------------------------------------

-- | The reason a group name is not valid in a shared subscription.
data SharedFilterError
  = SharedGroupEmpty
    -- ^ the group name has no characters
  | SharedGroupInvalidChar
    -- ^ the group name contains @/@, @+@ or @#@
  deriving stock (Eq, Show)
