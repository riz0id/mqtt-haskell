{-# LANGUAGE OverloadedStrings #-}

{-# LANGUAGE DerivingVia #-}

module Network.MQTT.Packet.Ack
  ( -- * Ack
    Ack,
    -- * SubAck
    SubAck,
    -- * UnsubAck
    UnsubAck,
    -- * SomeAck
    SomeAck (..),
    -- * AckProperties
    AckProperties (..),
    -- ** Basic Operations
    defaultAckProperties,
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
import Network.MQTT.Property (ReasonString (..), omitDefault)
import Network.MQTT.ReasonCode (ReasonCode)

-- Ack -------------------------------------------------------------------------

type Ack = SomeAck ReasonCode

-- SubAck ----------------------------------------------------------------------

type SubAck = SomeAck (NonEmpty ReasonCode)

-- UnsubAck --------------------------------------------------------------------

type UnsubAck = SomeAck (NonEmpty ReasonCode)

-- Ack -------------------------------------------------------------------------

-- | Body shared by PUBACK, PUBREC, PUBREL and PUBCOMP.
data SomeAck reason = SomeAck
  { ackPacketId   :: PacketId
    -- ^ the packet being acknowledged
  , ackReason     :: reason
    -- ^ reason code; always 0x00 for MQTT 3.1.1
  , ackProperties :: AckProperties
    -- ^ MQTT 5.0 properties; empty for MQTT 3.1.1
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- AckProperties ---------------------------------------------------------------

-- | The properties allowed in a PUBACK, PUBREC, PUBREL, PUBCOMP or SUBACK packet
-- (v5 §3.4.2.2, §3.5.2.2, §3.6.2.2, §3.7.2.2 and §3.9.2.1, Table 2-4). MQTT
-- 3.1.1 has none (v3 §3.4.2, §3.9.2).
data AckProperties = AckProperties
  { propReasonString   :: ReasonString
    -- ^ 0x1F, UTF-8 string. At most one, so a repeated Reason String is a
    -- Protocol Error.
    --
    -- Default: @ReasonString Nothing@.
  , propUserProperties :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
    --
    -- Default: the empty list, @[]@.
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)
  deriving (Properties) via Generically AckProperties

-- | Implemented via 'defaultAckProperties'.
--
-- @since 1.0.0
instance Default AckProperties where
  def = defaultAckProperties

-- | @since 1.0.0
instance ToJSON AckProperties where
  toJSON r =
    object
      ( omitDefault "propReasonString" (propReasonString def) (propReasonString r)
          <> omitDefault "propUserProperties" (propUserProperties def) (propUserProperties r)
      )
-- | @since 1.0.0
instance FromJSON AckProperties where
  parseJSON = withObject "AckProperties" \o ->
    AckProperties
      <$> (o .:? "propReasonString" .!= propReasonString def)
      <*> (o .:? "propUserProperties" .!= propUserProperties def)

-- AckProperties - Basic Operations --------------------------------------------

defaultAckProperties :: AckProperties
defaultAckProperties =
  AckProperties
    { propReasonString = def
    , propUserProperties = def
    }
