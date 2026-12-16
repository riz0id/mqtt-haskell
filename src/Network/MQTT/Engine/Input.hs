module Network.MQTT.Engine.Input
  (
    Command (..),
    Input (..)
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data)
import Data.List.NonEmpty (NonEmpty)

import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Codec (DecodeError, EncodeError)
import Network.MQTT.Core (PacketId)
import Network.MQTT.Engine.Output (AuthFailure)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Orphans ()
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.Connect (Connect)
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.Packet.Subscribe (SubscribeProperties)
import Network.MQTT.Packet.Unsubscribe (UnsubscribeProperties)
import Network.MQTT.Subscription (Subscription, SubscriptionFilter)
import Network.MQTT.Topic (Topic)

data Command
  = CmdConnect RequestId Connect
  | CmdPublish RequestId (Message Topic PublishProperties)
  | CmdSubscribe RequestId (NonEmpty Subscription) SubscribeProperties
  | CmdUnsubscribe RequestId (NonEmpty SubscriptionFilter) UnsubscribeProperties
  | CmdDisconnect RequestId Disconnect
  | CmdReauthenticate RequestId Auth
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

data Input
  = Command Command
  | Received Packet
  | Malformed DecodeError
  | Tick
    -- ^ time has passed: check the timers
  | TransportFailed IOError
  | EncodeFailed EncodeError
    -- ^ the runtime could not encode a packet the engine sent
  | Enqueued PacketId
  | AuthAnswer Auth
  | AuthFailed AuthFailure
  | Oversized
  | ReadPaused
    -- ^ the runtime stopped reading from the transport: the application's
    -- queue is full
  | ReadResumed
    -- ^ the runtime reads again
  deriving stock (Eq, Generic, Show)
  deriving anyclass (NFData)
