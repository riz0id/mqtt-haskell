module Network.MQTT.Engine.Outcome
  ( -- * Outcome
    Outcome (..),
    -- * LocalError
    LocalError (..)
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data)
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Codec.Error (EncodeError)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.ConnAck (ConnAck)
import Network.MQTT.ReasonCode (ReasonCode)

-- Outcome ---------------------------------------------------------------------

-- | The result of an application request.
data Outcome
  = ConnectResult ConnAck
    -- ^ the CONNACK that accepted the connection
  | PublishSent
    -- ^ QoS 0: written to the transport
  | PublishAcknowledged ReasonCode
    -- ^ QoS 1 PUBACK with a reason code below 0x80, or QoS 2 PUBCOMP
  | PublishRejected ReasonCode
    -- ^ PUBACK or PUBREC with a reason code of 0x80 or more
  | SubscribeResult [ReasonCode]
  | UnsubscribeResult [ReasonCode]
  | DisconnectDone
  | Reauthenticated Auth
    -- ^ re-authentication finished with this final AUTH
  | LocalFailure LocalError
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- LocalError ------------------------------------------------------------------

-- | Reasons an application request fails before reaching the server.
data LocalError
  = NotConnected
  | PacketTooLarge
  | SessionDiscarded
    -- ^ CONNACK had Session Present 0, so the request's session state was dropped
  | InvalidRequest EncodeError
    -- ^ the codec cannot encode the request's packet for the connection's
    -- protocol version, so nothing was sent
  | AlreadyConnected
    -- ^ a CONNECT request arrived while a connection was open or opening
  | QoSNotSupported
    -- ^ the message's QoS is above the server's Maximum QoS
  | RetainNotSupported
    -- ^ the server does not support retained messages
  | WildcardNotSupported
    -- ^ the server does not support Wildcard Subscriptions, and a filter of
    -- the SUBSCRIBE has a wildcard (v5 §3.2.2.3.11)
  | SharedNotSupported
    -- ^ the server does not support Shared Subscriptions, and a filter of
    -- the SUBSCRIBE is shared (v5 §3.2.2.3.13)
  | SubscriptionIdentifierNotSupported
    -- ^ the server does not support Subscription Identifiers, and the
    -- SUBSCRIBE has one (v5 §3.2.2.3.12)
  | MessageExpired
    -- ^ the message's expiry interval ran out before it could be sent
  | NotAuthenticated
    -- ^ re-authentication needs an authenticated connection
  | AuthInProgress
    -- ^ an authentication exchange is already running
  | SubscriptionIdentifierNotAllowed
    -- ^ the message carries a Subscription Identifier, which only a server
    -- puts in a PUBLISH (v5 [MQTT-3.3.4-6]), so nothing was sent
  | InvalidDisconnectReason ReasonCode
    -- ^ a DISCONNECT with this reason code is one only a server may send
    -- (v5 [MQTT-3.14.2-1]); nothing was sent and the connection stays open
  | SessionExpiryNotAllowed
    -- ^ the DISCONNECT sets a non-zero Session Expiry Interval, and the
    -- CONNECT's was 0 (v5 §3.14.2.2.2); nothing was sent and the connection
    -- stays open
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)
