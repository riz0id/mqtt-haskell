module Network.MQTT.PacketId
  ( -- * PacketId
    PacketId (..)
  )
where

import Data.Word (Word16)

-- PacketId --------------------------------------------------------------------

-- | Packet identifier, 1 to 65535 (v3 §2.3.1; v5 §2.2.1).
newtype PacketId = PacketId
  { getPacketId :: Word16 }
  deriving stock (Eq, Ord, Show)
