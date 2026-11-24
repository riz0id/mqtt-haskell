-- | The client connection handle. The connect, publish and subscribe functions come later.
module Network.MQTT.Client
  ( -- * Client
    Client (..),
    -- * Command
    Command (..),
    -- * Input
    Input (..)
  )
where

import Control.Concurrent.STM (TBQueue, TMVar, TQueue, TVar)
import Data.List.NonEmpty (NonEmpty)
import Data.Map.Strict (Map)
import Data.Word (Word64)

import Network.MQTT.Codec (DecodeError)
import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.Outcome (Outcome)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Connect (Connect)
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.Property (Properties)
import Network.MQTT.Subscription (Subscription)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)

-- Client ----------------------------------------------------------------------

-- | A connection handle, shared between the application and the runtime threads.
data Client = Client
  { clientEvents :: TQueue Input
    -- ^ everything the engine thread must process
  , clientPending :: TVar (Map RequestId (TMVar Outcome))
    -- ^ callers waiting for a result
  , clientNextRequest :: TVar Word64
    -- ^ source of fresh 'RequestId' values
  , clientDelivery :: TBQueue Message
    -- ^ inbound messages waiting for the application
  }

-- Command ---------------------------------------------------------------------

-- | Requests from the application.
data Command
  = CmdConnect RequestId Connect
  | CmdPublish RequestId Message
  | CmdSubscribe RequestId (NonEmpty Subscription) Properties
  | CmdUnsubscribe RequestId (NonEmpty SubscriptionFilter) Properties
  | CmdDisconnect RequestId Disconnect
  deriving stock (Eq, Show)

-- Input -----------------------------------------------------------------------

-- | Everything the engine reacts to.
data Input
  = Command Command
    -- ^ an application request
  | Received Packet
    -- ^ a packet decoded from the wire
  | Malformed DecodeError
    -- ^ bytes from the wire could not be decoded
  | Tick MonoTime
    -- ^ the keep-alive clock
  | TransportFailed IOError
    -- ^ the transport failed
  | Enqueued PacketId
    -- ^ an inbound message reached the delivery queue, so its acknowledgement may go out
  deriving stock (Eq, Show)
