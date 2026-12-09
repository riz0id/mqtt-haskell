module Network.MQTT.Packet.Unsubscribe
  ( -- * Unsubscribe
    Unsubscribe (..),
    -- * UnsubscribeProperties
    UnsubscribeProperties (..),
    -- ** Basic Operations
    defaultUnsubscribeProperties,
  )
where

import Data.Default (Default (..))
import Data.List.NonEmpty (NonEmpty)
import Data.Text (Text)

import Network.MQTT.PacketId (PacketId)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)

-- Unsubscribe -----------------------------------------------------------------

-- | UNSUBSCRIBE (v3 §3.10; v5 §3.10).
data Unsubscribe = Unsubscribe
  { unsubscribePacketId :: PacketId
    -- ^ identifier echoed in UNSUBACK
  , unsubscribeProperties :: UnsubscribeProperties
    -- ^ MQTT 5.0 properties; empty for MQTT 3.1.1
  , unsubscribeFilters :: NonEmpty SubscriptionFilter
    -- ^ at least one filter to remove
  }
  deriving stock (Eq, Ord, Show)

-- UnsubscribeProperties -------------------------------------------------------

-- | The properties allowed in an UNSUBSCRIBE packet (v5 §3.10.2.1, Table 2-4).
-- MQTT 3.1.1 has no UNSUBSCRIBE properties (v3 §3.10.2).
newtype UnsubscribeProperties = UnsubscribeProperties
  { propUserProperties :: [(Text, Text)] }
  deriving newtype (Eq, Monoid, Ord, Semigroup, Show)

-- | Implemented via 'defaultUnsubscribeProperties'
--
-- @since 1.0.0
instance Default UnsubscribeProperties where
  def = defaultUnsubscribeProperties

-- UnsubscribeProperties - Basic Operations ------------------------------------

defaultUnsubscribeProperties :: UnsubscribeProperties
defaultUnsubscribeProperties = UnsubscribeProperties []