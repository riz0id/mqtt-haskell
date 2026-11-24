module Network.MQTT.Engine.Outcome
  ( -- * Outcome
    Outcome (..),
    -- * LocalError
    LocalError (..)
  )
where

import Network.MQTT.Packet.ConnAck (ConnAck)
import Network.MQTT.ReasonCode (ReasonCode)

-- Outcome ---------------------------------------------------------------------

-- | The result of an application request.
data Outcome
  = ConnectResult ConnAck
  | PublishSent
    -- ^ QoS 0: written to the transport
  | PublishAcknowledged ReasonCode
    -- ^ QoS 1 PUBACK, or QoS 2 PUBCOMP
  | PublishRejected ReasonCode
    -- ^ PUBREC with a reason code of 0x80 or more
  | SubscribeResult [ReasonCode]
  | UnsubscribeResult [ReasonCode]
  | DisconnectDone
  | LocalFailure LocalError
  deriving stock (Eq, Show)

-- LocalError ------------------------------------------------------------------

-- | Reasons an application request fails before reaching the server.
data LocalError
  = NotConnected
  | PacketTooLarge
  deriving stock (Eq, Show)
