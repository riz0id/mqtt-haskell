module Network.MQTT.Engine.Output
  (
    Output (..),
    CloseReason (..),
    AuthFailure (..)
  )
where

import Data.Text (Text)

import Network.MQTT.Codec.Error (EncodeError)
import Network.MQTT.Core (PacketId)
import Network.MQTT.Diagnostics (ProtocolError)
import Network.MQTT.Engine.Outcome (LocalError, Outcome)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.ConnAck (ConnAck)
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.Packet.Publish (PublishProperties)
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
  | ClosedMalformedPacket Text
    -- ^ the server sent bytes that are not a packet
  | ClosedProtocolError ProtocolError
    -- ^ the server sent a packet that breaks this rule
  | ClosedAuthFailed AuthFailure
  | ClosedEncodeFailed EncodeError
    -- ^ the runtime could not encode a packet the engine sent
  | ClosedPingTimeout
  | ClosedConnectSilence
  | ClosedTransport IOError
  deriving stock (Eq, Show)

-- | The reason an authentication exchange failed on the client's side.
data AuthFailure
  = AuthHandlerFailed Text
    -- ^ the handler threw; the text is the exception's message
  | AuthHandlerMissing
    -- ^ the server sent a challenge, and there is no handler to answer it
  | AuthAnswerRefused LocalError
    -- ^ the handler's answer cannot be sent
  deriving stock (Eq, Show)
