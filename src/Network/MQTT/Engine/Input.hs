module Network.MQTT.Engine.Input
  ( -- * Command
    Command (..),
    -- * Input
    Input (..)
  )
where

import Data.List.NonEmpty (NonEmpty)

import Network.MQTT.Codec (DecodeError)
import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet)
import Data.Text (Text)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.Connect (Connect)
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.Property (Properties)
import Network.MQTT.Subscription (Subscription)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)

-- Command ---------------------------------------------------------------------

-- | Requests from the application.
data Command
  = CmdConnect RequestId Connect
  | CmdPublish RequestId Message
  | CmdSubscribe RequestId (NonEmpty Subscription) Properties
  | CmdUnsubscribe RequestId (NonEmpty SubscriptionFilter) Properties
  | CmdDisconnect RequestId Disconnect
  | CmdReauthenticate RequestId Auth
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
  | AuthAnswer Auth
    -- ^ the authentication handler's reply to an 'AuthChallenge'
  | AuthFailed Text
    -- ^ the authentication handler failed
  | Oversized
    -- ^ the transport read a packet larger than the Maximum Packet Size
  deriving stock (Eq, Show)
