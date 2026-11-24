module Network.MQTT.PacketId where

import Data.Word (Word16)

-- | Packet identifier, 1 to 65535 (v3 §2.3.1; v5 §2.2.1).
newtype PacketId = PacketId { getPacketId :: Word16 }
  deriving stock (Eq, Ord, Show)
