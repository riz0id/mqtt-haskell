module Network.MQTT.Engine.Input
  (
    Command (..),
    Input (..)
  )
where

import Data.List.NonEmpty (NonEmpty)
import Data.Text (Text)

import Network.MQTT.Codec (DecodeError)
import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.Connect (Connect)
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.Packet.Subscribe (SubscribeProperties)
import Network.MQTT.Packet.Unsubscribe (UnsubscribeProperties)
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.Subscription (Subscription)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)

data Command
  = CmdConnect RequestId Connect
  | CmdPublish RequestId (Message PublishProperties)
  | CmdSubscribe RequestId (NonEmpty Subscription) SubscribeProperties
  | CmdUnsubscribe RequestId (NonEmpty SubscriptionFilter) UnsubscribeProperties
  | CmdDisconnect RequestId Disconnect
  | CmdReauthenticate RequestId Auth
  deriving stock (Eq, Show)

data Input
  = Command Command
  | Received Packet
  | Malformed DecodeError
  | Tick MonoTime
    -- ^ the time now; the engine times what it sends from the last tick, so
    -- a runtime that stopped ticking ticks again before 'CmdConnect'
  | TransportFailed IOError
  | Enqueued PacketId
  | AuthAnswer Auth
  | AuthFailed Text
  | Oversized
  | ReadPaused
    -- ^ the runtime stopped reading from the transport: the application's
    -- queue is full
  | ReadResumed
    -- ^ the runtime reads again
  deriving stock (Eq, Show)
