module Network.MQTT.Packet.ConnAck
  ( -- * ConnAck
    ConnAck (..)
  )
where

import Network.MQTT.Packet.ConnAckResult (ConnAckResult)
import Network.MQTT.Property (Properties)

-- ConnAck ---------------------------------------------------------------------

-- | CONNACK (v3 §3.2; v5 §3.2).
data ConnAck = ConnAck
  { connAckSessionPresent :: Bool
    -- ^ the server still holds session state for this client
  , connAckResult :: ConnAckResult
    -- ^ the return code (MQTT 3.1.1) or reason code (MQTT 5.0)
  , connAckProperties :: Properties
    -- ^ MQTT 5.0 properties; empty for MQTT 3.1.1
  }
  deriving stock (Eq, Show)
