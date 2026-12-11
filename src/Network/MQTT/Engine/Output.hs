module Network.MQTT.Engine.Output
  (
    Output (..),
    CloseReason (..),
    AuthFailure (..)
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data)
import Data.Text (Text)

import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Codec.Error (EncodeError)
import Network.MQTT.Core (PacketId)
import Network.MQTT.Diagnostics (ProtocolError)
import Network.MQTT.Engine.Outcome (LocalError, Outcome)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Orphans ()
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.ConnAck (ConnAck)
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.Topic (Topic)

data Output
  = Send Packet
  | Deliver (Maybe PacketId) (Message Topic PublishProperties)
  | Complete RequestId Outcome
  | Close CloseReason
  | AuthChallenge Auth
  deriving stock (Eq, Generic, Show)
  deriving anyclass (NFData)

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
  deriving stock (Eq, Generic, Show)
  deriving anyclass (NFData)

-- | The reason an authentication exchange failed on the client's side.
data AuthFailure
  = AuthHandlerFailed Text
    -- ^ the handler threw; the text is the exception's message
  | AuthHandlerMissing
    -- ^ the server sent a challenge, and there is no handler to answer it
  | AuthAnswerRefused LocalError
    -- ^ the handler's answer cannot be sent
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)
