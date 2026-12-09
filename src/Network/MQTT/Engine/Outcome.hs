module Network.MQTT.Engine.Outcome
  ( -- * Outcome
    Outcome (..),
    -- * LocalError
    LocalError (..)
  )
where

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
  deriving stock (Eq, Show)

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
  | TopicAliasNotAllowed
    -- ^ the message carries a Topic Alias property; the engine assigns
    -- outbound topic aliases itself (v5 §3.3.2.3.4), so nothing was sent
  | SubscriptionIdentifierNotAllowed
    -- ^ the message carries a Subscription Identifier, which only a server
    -- puts in a PUBLISH (v5 [MQTT-3.3.4-6]), so nothing was sent
  | EmptyClientId
    -- ^ a zero-byte ClientId needs CleanSession 1 (v3 [MQTT-3.1.3-7])
  | AuthMethodMissing
    -- ^ an authentication handler was given without an Authentication Method
    -- in the CONNECT properties, so the server may never send AUTH (v5
    -- [MQTT-4.12.0-6]) and the handler could never run; nothing was sent
  | VersionChanged
    -- ^ a reconnect asked for a protocol version other than the one the
    -- session was opened with; the session state belongs to that version,
    -- so nothing was sent
  | ClientIdChanged
    -- ^ a reconnect asked for a ClientId other than the one the session was
    -- opened with; the ClientId identifies the session state (v5 §3.1.3.1,
    -- [MQTT-3.1.3-2]), so the saved session cannot continue under another,
    -- and nothing was sent
  | InvalidDisconnectReason ReasonCode
    -- ^ a DISCONNECT with this reason code is one only a server may send
    -- (v5 [MQTT-3.14.2-1]); nothing was sent and the connection stays open
  | SessionExpiryNotAllowed
    -- ^ the DISCONNECT sets a non-zero Session Expiry Interval, and the
    -- CONNECT's was 0 (v5 §3.14.2.2.2); nothing was sent and the connection
    -- stays open
  deriving stock (Eq, Show)
