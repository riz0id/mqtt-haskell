module Network.MQTT.Packet.Auth
  ( -- * Auth
    Auth (..)
  )
where

import Network.MQTT.Property (Properties)
import Network.MQTT.ReasonCode (ReasonCode)

-- Auth ------------------------------------------------------------------------

-- | AUTH (v5 §3.15). MQTT 5.0 only.
data Auth = Auth
  { authReason :: ReasonCode
    -- ^ 0x00 success, 0x18 continue authentication, 0x19 re-authenticate
  , authProperties :: Properties
    -- ^ authentication method and data, plus other MQTT 5.0 properties
  }
  deriving stock (Eq, Show)
