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
import Control.DeepSeq (NFData)
import Control.Monad (when)
import Control.Monad.Except (MonadError (..), liftEither, modifyError)

import Data.Attoparsec.Text qualified as AP
import Data.Bifunctor (first)
import Data.Data (Data)
import Data.Hashable (Hashable)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Text qualified as Text
import GHC.Generics (Generic)

import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Core (QoS (..))
import Network.MQTT.Topic (FilterLevel (..), TopicFilter (..),
                           TopicFilterError (..), mkTopicFilter,
                           renderTopicFilter)

-- Subscription ----------------------------------------------------------------

-- | One filter with its options, as sent in SUBSCRIBE.
data Subscription = Subscription
  { subscriptionFilter  :: SubscriptionFilter
    -- ^ the filter to subscribe to
  , subscriptionOptions :: SubscribeOptions
    -- ^ options for this filter
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable Subscription

-- SubscribeOptions ------------------------------------------------------------

-- | Per-filter subscription options. MQTT 3.1.1 uses only 'subOptMaxQoS'.
data SubscribeOptions = SubscribeOptions
  { subOptMaxQoS            :: QoS
    -- ^ highest QoS the client accepts
  , subOptNoLocal           :: Bool
    -- ^ do not deliver the client's own publishes (MQTT 5.0)
  , subOptRetainAsPublished :: Bool
    -- ^ keep the RETAIN flag as published (MQTT 5.0)
  , subOptRetainHandling    :: RetainHandling
    -- ^ when retained messages are sent (MQTT 5.0)
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable SubscribeOptions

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
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable RetainHandling

-- SubscriptionFilter ----------------------------------------------------------

-- | A filter as it appears in SUBSCRIBE and UNSUBSCRIBE.
data SubscriptionFilter
  = PlainFilter TopicFilter
  | SharedSubscription SharedFilter
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable SubscriptionFilter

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
renderSubscriptionFilter (PlainFilter filt) = renderTopicFilter filt
renderSubscriptionFilter (SharedSubscription shared) =
  sharePrefix <> sharedGroup shared <> Text.singleton '/' <> renderTopicFilter (sharedFilter shared)

-- | The prefix of a shared subscription, @$share/@ (v5 §4.8.2).
sharePrefix :: Text
sharePrefix = Text.pack "$share/"

-- SubscriptionFilter - Query --------------------------------------------------

-- | Is the filter a shared subscription?
isShared :: SubscriptionFilter -> Bool
isShared SharedSubscription {} = True
isShared PlainFilter {}        = False

-- | Does the filter, or the filter a group shares, have a wildcard?
hasWildcard :: SubscriptionFilter -> Bool
hasWildcard (PlainFilter filt)          = wild filt
hasWildcard (SharedSubscription shared) = wild (sharedFilter shared)

wild :: TopicFilter -> Bool
wild filt = filterMultiLevel filt || AnyLevel `elem` filterLevels filt

-- The shape of a filter, before its parts are checked: a shared subscription
-- with its group name and filter, or a plain filter. The group name runs to the
-- first @/@, which must be present.
data Shape
  = Plain Text
  | Shared Text Text
  deriving stock (Data, Generic, Lift, Read)
  deriving anyclass (NFData)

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
  { sharedGroup  :: Text
    -- ^ the share name; non-empty, with no @/@, @+@ or @#@
  , sharedFilter :: TopicFilter
    -- ^ the filter the group subscribes to
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable SharedFilter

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

-- SharedFilterError -----------------------------------------------------------

-- | The reason a group name is not valid in a shared subscription.
data SharedFilterError
  = SharedGroupEmpty
    -- ^ the group name has no characters
  | SharedGroupContainsNull
    -- ^ the group name contains U+0000
  | SharedGroupInvalidChar
    -- ^ the group name contains @/@, @+@ or @#@
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- SubscriptionFilterError -----------------------------------------------------

-- | The reason a 'Text' is not a valid subscription filter.
data SubscriptionFilterError
  = SubscriptionFilterInvalidFilter TopicFilterError
    -- ^ the topic filter, or the filter after @$share/{name}/@, is invalid
  | SubscriptionFilterInvalidShareName SharedFilterError
    -- ^ the share name is empty or contains @/@, @+@ or @#@
  | SubscriptionFilterShareWithoutFilter
    -- ^ the text is @$share/{name}@ with no @/{filter}@ after the name
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)
