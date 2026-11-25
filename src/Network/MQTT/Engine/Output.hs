module Network.MQTT.Engine.Output
  ( -- * Output
    Output (..),
    -- * CloseReason
    CloseReason (..)
  )
where

import Data.Text (Text)

import Network.MQTT.Engine.Outcome (Outcome)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.ConnAck (ConnAck)
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.ReasonCode (ReasonCode)

-- Output ----------------------------------------------------------------------

-- | Everything the engine asks the runtime to do.
data Output
  = Send Packet
    -- ^ write this packet; the writer keeps the order
  | Deliver (Maybe PacketId) Message
    -- ^ enqueue for the application; 'Nothing' for QoS 0
  | Complete RequestId Outcome
    -- ^ answer an application request
  | Close CloseReason
    -- ^ close the connection
  | AuthChallenge Auth
    -- ^ run the authentication handler on this server AUTH; the answer comes
    -- back as an 'Network.MQTT.Engine.Input.Input'
  deriving stock (Eq, Show)

-- CloseReason -----------------------------------------------------------------

-- | Why the connection closed.
data CloseReason
  = ClosedByUser
  | ClosedByServer Disconnect
    -- ^ DISCONNECT from the server
  | ClosedRefused ConnAck
    -- ^ CONNACK carried a refusal
  | ClosedProtocolError ReasonCode Text
    -- ^ the client detected a violation; sent as DISCONNECT
  | ClosedAuthFailed Text
    -- ^ the authentication handler failed or refused
  | ClosedPingTimeout
  | ClosedConnectSilence
    -- ^ the Keep Alive ran out before CONNACK, with an Authentication Method
    -- in the CONNECT, so no PINGREQ could be sent (v5 [MQTT-3.1.2-30])
  | ClosedTransport IOError
  deriving stock (Eq, Show)
