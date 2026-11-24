module Network.MQTT.SubscriptionFilter
  ( -- * SubscriptionFilter
    SubscriptionFilter (..),
    -- * SharedFilter
    SharedFilter (..),
    -- * TopicFilter
    TopicFilter (..),
  )
where

import Data.Text (Text)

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

-- TopicFilter -----------------------------------------------------------------

-- | Topic filter, which may contain @+@ and @#@ (v3 §4.7.1).
newtype TopicFilter = TopicFilter
  { getTopicFilter :: Text }
  deriving stock (Eq, Ord, Show)
