module Network.MQTT.ProtocolVersion
  ( -- * ProtocolVersion
    ProtocolVersion (..)
  )
where

-- ProtocolVersion -------------------------------------------------------------

-- | The MQTT protocol version.
data ProtocolVersion
  = MQTT311
    -- ^ MQTT protocol 3.1.1
  | MQTT50
    -- ^ MQTT protocol 5.0
  deriving stock (Bounded, Enum, Eq, Ord, Show)
