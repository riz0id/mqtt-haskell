module Network.MQTT.Subscription
  ( -- * Subscription
    Subscription (..),
    -- * SubscribeOptions
    SubscribeOptions (..),
    -- * RetainHandling
    RetainHandling (..)
  )
where

import Network.MQTT.Core (QoS (..))
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)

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
