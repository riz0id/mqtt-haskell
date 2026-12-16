{-# LANGUAGE OverloadedStrings #-}

{-# LANGUAGE DerivingVia #-}

module Network.MQTT.Packet.Subscribe
  ( -- * Subscribe
    Subscribe (..),
    -- * SubscribeProperties
    SubscribeProperties (..),
    -- ** Basic Operations
    defaultSubscribeProperties,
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
import Network.MQTT.Property (SubscriptionIdentifier, omitDefault)
import Network.MQTT.Subscription (Subscription)

-- Subscribe -------------------------------------------------------------------

-- | SUBSCRIBE (v3 §3.8; v5 §3.8).
data Subscribe = Subscribe
  { subscribePacketId      :: PacketId
    -- ^ identifier echoed in SUBACK
  , subscribeProperties    :: SubscribeProperties
    -- ^ MQTT 5.0 properties; empty for MQTT 3.1.1
  , subscribeSubscriptions :: NonEmpty Subscription
    -- ^ at least one filter with its options
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- SubscribeProperties ---------------------------------------------------------

-- | The properties allowed in a SUBSCRIBE packet (v5 §3.8.2.1, Table 2-4).
-- MQTT 3.1.1 has no SUBSCRIBE properties (v3 §3.8.2).
data SubscribeProperties = SubscribeProperties
  { propSubscriptionIdentifier :: SubscriptionIdentifier
    -- ^ 0x0B, Variable Byte Integer; 1 to 268,435,455. At most one, so a
    -- repeated Subscription Identifier is a Protocol Error (v5 §3.8.2.1.2).
    --
    -- Default: 'NoSubscriptionIdentifier'.
  , propUserProperties         :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
    --
    -- Default: the empty list, @[]@.
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)
  deriving (Properties) via Generically SubscribeProperties

-- | Implemented via 'defaultSubscribeProperties'
--
-- @since 1.0.0
instance Default SubscribeProperties where
  def = defaultSubscribeProperties

-- | @since 1.0.0
instance ToJSON SubscribeProperties where
  toJSON r =
    object
      ( omitDefault "propSubscriptionIdentifier" (propSubscriptionIdentifier def) (propSubscriptionIdentifier r)
          <> omitDefault "propUserProperties" (propUserProperties def) (propUserProperties r)
      )

-- | @since 1.0.0
instance FromJSON SubscribeProperties where
  parseJSON = withObject "SubscribeProperties" \o ->
    SubscribeProperties
      <$> (o .:? "propSubscriptionIdentifier" .!= propSubscriptionIdentifier def)
      <*> (o .:? "propUserProperties" .!= propUserProperties def)

-- SubscribeProperties - Basic Operations --------------------------------------

defaultSubscribeProperties :: SubscribeProperties
defaultSubscribeProperties =
  SubscribeProperties
    { propSubscriptionIdentifier = def
    , propUserProperties = def
    }
