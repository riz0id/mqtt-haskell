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
import Network.MQTT.Packet.ConnAckResult (ConnAckResult)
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
  deriving stock (Eq, Show)

-- CloseReason -----------------------------------------------------------------

-- | Why the connection closed.
data CloseReason
  = ClosedByUser
  | ClosedByServer ReasonCode
    -- ^ DISCONNECT from the server
  | ClosedRefused ConnAckResult
    -- ^ CONNACK carried a refusal
  | ClosedProtocolError ReasonCode Text
    -- ^ the client detected a violation; sent as DISCONNECT
  | ClosedPingTimeout
  | ClosedTransport IOError
  deriving stock (Eq, Show)
