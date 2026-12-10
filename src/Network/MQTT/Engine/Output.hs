module Network.MQTT.Engine.Output
  (
    Output (..),
    CloseReason (..)
  )
where

import Data.Text (Text)

import Network.MQTT.Core (PacketId)
import Network.MQTT.Engine.Outcome (Outcome)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.ConnAck (ConnAck)
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.ReasonCode (ReasonCode)
import Network.MQTT.Topic (TopicName)

data Output
  = Send Packet
  | Deliver (Maybe PacketId) (Message TopicName PublishProperties)
  | Complete RequestId Outcome
  | Close CloseReason
  | AuthChallenge Auth
  deriving stock (Eq, Show)

data CloseReason
  = ClosedByUser
  | ClosedByServer Disconnect
  | ClosedRefused ConnAck
  | ClosedProtocolError ReasonCode Text
  | ClosedAuthFailed Text
  | ClosedPingTimeout
  | ClosedConnectSilence
  | ClosedTransport IOError
  deriving stock (Eq, Show)
