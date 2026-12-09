module Network.MQTT.Subscription
  ( -- * Subscription
    Subscription (..),
    -- * SubscribeOptions
    SubscribeOptions (..),
    -- * RetainHandling
    RetainHandling (..),
    -- * SubscriptionFilter
    SubscriptionFilter (..),
    -- ** Basic Operations
    parseSubscriptionFilter,
    renderSubscriptionFilter,
    sharePrefix,
    -- ** Query
    isShared,
    hasWildcard,
    -- * SubscriptionFilterError
    SubscriptionFilterError (..),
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

import Control.Applicative (optional)
import Control.Monad (when)
import Control.Monad.Except (MonadError (..), liftEither, modifyError)

import Data.Attoparsec.Text qualified as AP
import Data.Bifunctor (first)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Foreign (lengthWord8)

import Network.MQTT.Core (QoS (..))

-- Subscription ----------------------------------------------------------------

-- | One filter with its options, as sent in SUBSCRIBE.
data Subscription = Subscription
  { subscriptionFilter :: SubscriptionFilter
    -- ^ the filter to subscribe to
  , subscriptionOptions :: SubscribeOptions
    -- ^ options for this filter
  }
  deriving stock (Eq, Ord, Show)

-- SubscribeOptions ------------------------------------------------------------

-- | Per-filter subscription options. MQTT 3.1.1 uses only 'subOptMaxQoS'.
data SubscribeOptions = SubscribeOptions
  { subOptMaxQoS :: QoS
    -- ^ highest QoS the client accepts
  , subOptNoLocal :: Bool
    -- ^ do not deliver the client's own publishes (MQTT 5.0)
  , subOptRetainAsPublished :: Bool
    -- ^ keep the RETAIN flag as published (MQTT 5.0)
  , subOptRetainHandling :: RetainHandling
    -- ^ when retained messages are sent (MQTT 5.0)
  }
  deriving stock (Eq, Ord, Show)

-- RetainHandling --------------------------------------------------------------

-- | Retain Handling option (v5 §3.8.3.1). MQTT 3.1.1 always uses
-- 'SendRetainedOnSubscribe'.
data RetainHandling
  = SendRetainedOnSubscribe
    -- ^ wire value 0
  | SendRetainedIfNew
    -- ^ wire value 1
  | DoNotSendRetained
    -- ^ wire value 2
  deriving stock (Bounded, Enum, Eq, Ord, Show)

-- SubscriptionFilter ----------------------------------------------------------

-- | A filter as it appears in SUBSCRIBE and UNSUBSCRIBE.
data SubscriptionFilter
  = PlainFilter TopicFilter
  | SharedSubscription SharedFilter
  deriving stock (Eq, Ord, Show)

-- SubscriptionFilter - Basic Operations ---------------------------------------

-- | Parse the text of a SUBSCRIBE or UNSUBSCRIBE filter. Text beginning with
-- @$share/@ is a 'SharedSubscription' (v5 §4.8.2, MQTT-4.8.2-2); anything
-- else is a 'PlainFilter'. This follows the literal reading of @$share@
-- (implementation-plan §8, row "Shared subscription @$share/g/#@ and
-- @$@-topics"): the prefix is parsed here, and the inner filter is matched
-- like any other.
parseSubscriptionFilter ::
  MonadError SubscriptionFilterError m =>
  Text ->
  m SubscriptionFilter
parseSubscriptionFilter txt = do
  -- The shape parser fails only for a shared subscription with no filter
  -- after its group name.
  shape <-
    liftEither
      (first (const SubscriptionFilterShareWithoutFilter) (AP.parseOnly shapeParser txt))
  case shape of
    Plain t -> PlainFilter <$> plain t
    Shared name t -> do
      filt <- plain t
      shared <- modifyError SubscriptionFilterInvalidShareName (mkSharedFilter name filt)
      pure (SharedSubscription shared)
  where
    plain :: MonadError SubscriptionFilterError n => Text -> n TopicFilter
    plain t = modifyError SubscriptionFilterInvalidFilter (mkTopicFilter t)

-- | The text of a filter as SUBSCRIBE and UNSUBSCRIBE carry it, which
-- 'parseSubscriptionFilter' reads back.
renderSubscriptionFilter :: SubscriptionFilter -> Text
renderSubscriptionFilter (PlainFilter filt) = getTopicFilter filt
renderSubscriptionFilter (SharedSubscription shared) =
  sharePrefix <> sharedGroup shared <> Text.singleton '/' <> getTopicFilter (sharedFilter shared)

-- | The prefix of a shared subscription, @$share/@ (v5 §4.8.2).
sharePrefix :: Text
sharePrefix = Text.pack "$share/"

-- SubscriptionFilter - Query --------------------------------------------------

-- | Is the filter a shared subscription?
isShared :: SubscriptionFilter -> Bool
isShared SharedSubscription {} = True
isShared PlainFilter {} = False

-- | Does the filter, or the filter a group shares, have a wildcard?
hasWildcard :: SubscriptionFilter -> Bool
hasWildcard (PlainFilter filt) = wild filt
hasWildcard (SharedSubscription shared) = wild (sharedFilter shared)

wild :: TopicFilter -> Bool
wild = Text.any (\c -> c == '+' || c == '#') . getTopicFilter

-- The shape of a filter, before its parts are checked: a shared subscription
-- with its group name and filter, or a plain filter. The group name runs to the
-- first @/@, which must be present.
data Shape
  = Plain Text
  | Shared Text Text

shapeParser :: AP.Parser Shape
shapeParser = do
  shared <- isJust <$> optional (AP.string sharePrefix)
  if shared
    then do
      name <- AP.takeWhile (/= '/')
      AP.char '/' *> (Shared name <$> AP.takeText)
    else Plain <$> AP.takeText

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
-- must be non-empty and must not contain U+0000, @/@, @+@ or @#@ (v5 §4.8.2,
-- MQTT-4.8.2-2; MQTT-1.5.4-2). The filter is taken as given.
mkSharedFilter ::
  MonadError SharedFilterError m =>
  -- | The group name; must be non-empty and contain no @/@, @+@ or @#@.
  Text ->
  -- | The filter the group subscribes to.
  TopicFilter ->
  -- | Returns a 'SharedFilter' that can be used in a 'SubscriptionFilter', or
  -- an error if the group name is invalid.
  m SharedFilter
mkSharedFilter group filt = do
  when (Text.null group) (throwError SharedGroupEmpty)
  when (Text.any (== '\0') group) (throwError SharedGroupContainsNull)
  when (Text.any invalidChar group) (throwError SharedGroupInvalidChar)
  pure (SharedFilter group filt)
  where
    invalidChar :: Char -> Bool
    invalidChar c = c == '/' || c == '+' || c == '#'

-- TopicFilter -----------------------------------------------------------------

-- | Topic filter, which may contain @+@ and @#@ (v3 §4.7.1).
newtype TopicFilter = TopicFilter
  { getTopicFilter :: Text }
  deriving newtype (Eq, Ord, Show)

-- TopicFilter - Basic Operations ----------------------------------------------

-- | Validate a topic filter. It must be non-empty, contain no U+0000, and
-- encode to at most 65,535 bytes of UTF-8. @+@ must occupy a whole level, and
-- @#@ must occupy a whole level and be the last one (v3 §4.7.1; v5
-- MQTT-4.7.1-1, MQTT-4.7.1-2, MQTT-4.7.3-1 to MQTT-4.7.3-3).
mkTopicFilter :: MonadError TopicFilterError m => Text -> m TopicFilter
mkTopicFilter txt = do
  when (Text.null txt) (throwError TopicFilterEmpty)
  when (Text.any (== '\0') txt) (throwError TopicFilterContainsNull)
  when (len > 65535) (throwError (TopicFilterTooLong len))
  checkLevels (Text.splitOn (Text.singleton '/') txt)
  pure TopicFilter { getTopicFilter = txt }
  where
    len :: Int
    len = lengthWord8 txt

    checkLevels :: MonadError TopicFilterError n => [Text] -> n ()
    checkLevels [] = pure ()
    checkLevels (level : rest) = do
      when (Text.any (== '+') level && level /= Text.singleton '+')
        (throwError TopicFilterPlusNotWholeLevel)
      when (Text.any (== '#') level && level /= Text.singleton '#')
        (throwError TopicFilterHashNotWholeLevel)
      when (level == Text.singleton '#' && not (null rest))
        (throwError TopicFilterHashNotLast)
      checkLevels rest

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
  | SharedGroupContainsNull
    -- ^ the group name contains U+0000
  | SharedGroupInvalidChar
    -- ^ the group name contains @/@, @+@ or @#@
  deriving stock (Eq, Show)

-- SubscriptionFilterError -----------------------------------------------------

-- | The reason a 'Text' is not a valid subscription filter.
data SubscriptionFilterError
  = SubscriptionFilterInvalidFilter TopicFilterError
    -- ^ the topic filter, or the filter after @$share/{name}/@, is invalid
  | SubscriptionFilterInvalidShareName SharedFilterError
    -- ^ the share name is empty or contains @/@, @+@ or @#@
  | SubscriptionFilterShareWithoutFilter
    -- ^ the text is @$share/{name}@ with no @/{filter}@ after the name
  deriving stock (Eq, Show)
