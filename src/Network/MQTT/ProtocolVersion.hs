module Network.MQTT.ProtocolVersion
  ( -- * ProtocolVersion
    ProtocolVersion (..)
  )
where

-- ProtocolVersion -------------------------------------------------------------

-- | Protocol version, chosen when connecting.
data ProtocolVersion
  = MQTT311
  | MQTT50
  deriving stock (Eq, Ord, Show, Enum, Bounded)
