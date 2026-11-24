module Network.MQTT.Packet.Disconnect
  ( -- * Disconnect
    Disconnect (..)
  )
where

import Network.MQTT.Property (Properties)
import Network.MQTT.ReasonCode (ReasonCode)

-- Disconnect ------------------------------------------------------------------

-- | DISCONNECT (v3 §3.14; v5 §3.14). MQTT 3.1.1 has no body, so the reason is 0x00.
data Disconnect = Disconnect
  { disconnectReason :: ReasonCode
    -- ^ why the connection is closing
  , disconnectProperties :: Properties
    -- ^ MQTT 5.0 properties
  }
  deriving stock (Eq, Show)
