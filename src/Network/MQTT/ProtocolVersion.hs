module Network.MQTT.ProtocolVersion where

-- | Protocol version, chosen when connecting.
data ProtocolVersion
  = MQTT311
  | MQTT50
  deriving stock (Eq, Ord, Show, Enum, Bounded)
