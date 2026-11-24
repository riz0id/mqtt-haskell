-- | The MQTT control packet model, shared by both protocol versions.
--
-- Fields that exist only in MQTT 5.0 are empty (or zero) when the packet is
-- used with MQTT 3.1.1. The codec enforces that, and the version it encodes
-- for decides which result type a packet carries.
module Network.MQTT.Packet
  ( -- * Ack
    Ack (..),
    -- * SubAck
    SubAck (..),
    -- * Subscribe
    Subscribe (..),
    -- * UnsubAck
    UnsubAck (..),
    -- * Unsubscribe
    Unsubscribe (..),
    -- * Packet
    Packet (..)
  )
where

import Data.List.NonEmpty (NonEmpty)

import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.ConnAck (ConnAck)
import Network.MQTT.Packet.Connect (Connect)
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.Packet.Publish (Publish)
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.Property (Properties)
import Network.MQTT.ReasonCode (ReasonCode)
import Network.MQTT.Subscription (Subscription)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)

-- Ack -------------------------------------------------------------------------

-- | Body shared by PUBACK, PUBREC, PUBREL and PUBCOMP.
data Ack = Ack
  { ackPacketId :: PacketId
    -- ^ the packet being acknowledged
  , ackReason :: ReasonCode
    -- ^ reason code; always 0x00 for MQTT 3.1.1
  , ackProperties :: Properties
    -- ^ MQTT 5.0 properties; empty for MQTT 3.1.1
  }
  deriving stock (Eq, Show)

-- SubAck ----------------------------------------------------------------------

-- | SUBACK (v3 §3.9; v5 §3.9).
data SubAck = SubAck
  { subAckPacketId :: PacketId
    -- ^ identifier of the SUBSCRIBE being answered
  , subAckProperties :: Properties
    -- ^ MQTT 5.0 properties
  , subAckReasons :: [ReasonCode]
    -- ^ one per filter, in the same order
  }
  deriving stock (Eq, Show)

-- Subscribe -------------------------------------------------------------------

-- | SUBSCRIBE (v3 §3.8; v5 §3.8).
data Subscribe = Subscribe
  { subscribePacketId :: PacketId
    -- ^ identifier echoed in SUBACK
  , subscribeProperties :: Properties
    -- ^ MQTT 5.0 properties, such as Subscription Identifier
  , subscribeSubscriptions :: NonEmpty Subscription
    -- ^ at least one filter with its options
  }
  deriving stock (Eq, Show)

-- UnsubAck --------------------------------------------------------------------

-- | UNSUBACK (v3 §3.11; v5 §3.11). MQTT 3.1.1 has no reason codes, so the list is empty.
data UnsubAck = UnsubAck
  { unsubAckPacketId :: PacketId
    -- ^ identifier of the UNSUBSCRIBE being answered
  , unsubAckProperties :: Properties
    -- ^ MQTT 5.0 properties
  , unsubAckReasons :: [ReasonCode]
    -- ^ one per filter, in the same order
  }
  deriving stock (Eq, Show)

-- Unsubscribe -----------------------------------------------------------------

-- | UNSUBSCRIBE (v3 §3.10; v5 §3.10).
data Unsubscribe = Unsubscribe
  { unsubscribePacketId :: PacketId
    -- ^ identifier echoed in UNSUBACK
  , unsubscribeProperties :: Properties
    -- ^ MQTT 5.0 properties
  , unsubscribeFilters :: NonEmpty SubscriptionFilter
    -- ^ at least one filter to remove
  }
  deriving stock (Eq, Show)

-- Packet ----------------------------------------------------------------------

-- | Every control packet. Constructors carry a @Packet@ suffix because the
-- record types above share their names.
data Packet
  = ConnectPacket Connect
  | ConnAckPacket ConnAck
  | PublishPacket Publish
  | PubAckPacket Ack
  | PubRecPacket Ack
  | PubRelPacket Ack
  | PubCompPacket Ack
  | SubscribePacket Subscribe
  | SubAckPacket SubAck
  | UnsubscribePacket Unsubscribe
  | UnsubAckPacket UnsubAck
  | PingReqPacket
  | PingRespPacket
  | DisconnectPacket Disconnect
  | AuthPacket Auth
  deriving stock (Eq, Show)
