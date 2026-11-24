-- | The sans-IO protocol engine's state. The step function comes later.
module Network.MQTT.Engine
  ( -- * Engine
    Engine (..),
    -- * ConnState
    ConnState (..),
    -- * InFlight
    InFlight (..),
    -- * Negotiated
    Negotiated (..),
    -- * PendingAck
    PendingAck (..)
  )
where

import Data.Map.Strict (Map)
import Data.Sequence (Seq)
import Data.Set (Set)
import Data.Word (Word16, Word32)

import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet.Publish (Publish)
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.ProtocolVersion (ProtocolVersion)
import Network.MQTT.QoS (QoS)
import Network.MQTT.TopicName (TopicName)

-- Engine ----------------------------------------------------------------------

-- | The protocol state of one connection.
data Engine = Engine
  { engineVersion :: ProtocolVersion
    -- ^ protocol version of this connection
  , engineConnState :: ConnState
    -- ^ where the connection is in its lifecycle
  , engineNegotiated :: Negotiated
    -- ^ limits and timers agreed during CONNECT and CONNACK
  , engineQuota :: Word16
    -- ^ sends still allowed before the server's Receive Maximum is reached
  , engineInUse :: Set PacketId
    -- ^ outbound packet identifiers in use
  , engineInFlight :: Seq InFlight
    -- ^ outbound QoS 1 and 2 messages, in send order
  , engineWaiting :: Seq (RequestId, Message)
    -- ^ publishes held back by the quota
  , engineInboundQoS2 :: Set PacketId
    -- ^ QoS 2 PUBLISHes received, awaiting PUBREL
  , engineAckQueue :: Seq PendingAck
    -- ^ inbound messages awaiting enqueue, in receive order
  , engineAliasSend :: Map TopicName Word16
    -- ^ outbound topic aliases
  , engineAliasReceive :: Map Word16 TopicName
    -- ^ inbound topic aliases
  , engineLastSent :: Maybe MonoTime
    -- ^ when a packet was last written, for keep-alive
  , enginePingSent :: Maybe MonoTime
    -- ^ when the outstanding PINGREQ was sent
  }
  deriving stock (Eq, Show)

-- ConnState -------------------------------------------------------------------

-- | Connection lifecycle.
data ConnState
  = Idle
  | Connecting
  | Connected
  | Disconnecting
  deriving stock (Eq, Show)

-- InFlight --------------------------------------------------------------------

-- | An outbound QoS 1 or 2 message that has not finished. Kept in send order.
data InFlight
  = AwaitingPuback RequestId PacketId Publish -- ^ QoS 1: PUBLISH sent, PUBACK pending
  | AwaitingPubrec RequestId PacketId Publish -- ^ QoS 2: PUBLISH sent, PUBREC pending
  | AwaitingPubcomp RequestId PacketId -- ^ QoS 2: PUBREL sent, PUBCOMP pending
  deriving stock (Eq, Show)

-- Negotiated ------------------------------------------------------------------

-- | Limits and timers agreed during CONNECT and CONNACK.
data Negotiated = Negotiated
  { negotiatedKeepAlive :: Word16
    -- ^ seconds; the server's Server Keep Alive overrides ours
  , negotiatedSendMaxPacket :: Maybe Word32
    -- ^ the server's Maximum Packet Size
  , negotiatedReceiveMaxPacket :: Maybe Word32
    -- ^ our Maximum Packet Size; larger inbound packets close the connection
  , negotiatedSendAliasMax :: Word16
    -- ^ the server's Topic Alias Maximum
  , negotiatedReceiveAliasMax :: Word16
    -- ^ our Topic Alias Maximum
  }
  deriving stock (Eq, Show)

-- PendingAck ------------------------------------------------------------------

-- | An inbound QoS 1 or 2 message that has arrived but not been enqueued yet.
-- The acknowledgement goes out after enqueueing, in receive order.
data PendingAck = PendingAck
  { pendingPacketId :: PacketId
    -- ^ identifier from the inbound PUBLISH
  , pendingQoS :: QoS
    -- ^ QoS 1 (acknowledged with PUBACK) or QoS 2 (acknowledged with PUBREC)
  }
  deriving stock (Eq, Show)
