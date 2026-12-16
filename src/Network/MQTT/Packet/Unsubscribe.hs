{-# LANGUAGE OverloadedStrings #-}

{-# LANGUAGE DerivingVia #-}

module Network.MQTT.Packet.Unsubscribe
  ( -- * Unsubscribe
    Unsubscribe (..),
    -- * UnsubscribeProperties
    UnsubscribeProperties (..),
    -- ** Basic Operations
    defaultUnsubscribeProperties,
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data)
import Data.Aeson.Types (FromJSON (..), ToJSON (..), object, withObject, (.!=), (.:?))
import Data.Default (Default (..))
import Data.List.NonEmpty (NonEmpty)
import Data.Text (Text)

import GHC.Generics (Generic, Generically (..))
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Codec.Property (Properties)
import Network.MQTT.Core (PacketId)
import Network.MQTT.Property (omitDefault)
import Network.MQTT.Subscription (SubscriptionFilter)

-- Unsubscribe -----------------------------------------------------------------

-- | UNSUBSCRIBE (v3 §3.10; v5 §3.10).
data Unsubscribe = Unsubscribe
  { unsubscribePacketId   :: PacketId
    -- ^ identifier echoed in UNSUBACK
  , unsubscribeProperties :: UnsubscribeProperties
    -- ^ MQTT 5.0 properties; empty for MQTT 3.1.1
  , unsubscribeFilters    :: NonEmpty SubscriptionFilter
    -- ^ at least one filter to remove
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- UnsubscribeProperties -------------------------------------------------------

-- | The properties allowed in an UNSUBSCRIBE packet (v5 §3.10.2.1, Table 2-4).
-- MQTT 3.1.1 has no UNSUBSCRIBE properties (v3 §3.10.2).
newtype UnsubscribeProperties = UnsubscribeProperties
  { propUserProperties :: [(Text, Text)] }
  deriving newtype (Eq, Monoid, Ord, Read, Semigroup, Show)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)
  deriving (Properties) via Generically UnsubscribeProperties

-- | Implemented via 'defaultUnsubscribeProperties'
--
-- @since 1.0.0
instance Default UnsubscribeProperties where
  def = defaultUnsubscribeProperties

-- | @since 1.0.0
instance ToJSON UnsubscribeProperties where
  toJSON r =
    object (omitDefault "propUserProperties" (propUserProperties def) (propUserProperties r))

-- | @since 1.0.0
instance FromJSON UnsubscribeProperties where
  parseJSON = withObject "UnsubscribeProperties" \o ->
    UnsubscribeProperties
      <$> (o .:? "propUserProperties" .!= propUserProperties def)

-- UnsubscribeProperties - Basic Operations ------------------------------------

defaultUnsubscribeProperties :: UnsubscribeProperties
defaultUnsubscribeProperties = UnsubscribeProperties { propUserProperties = [] }
