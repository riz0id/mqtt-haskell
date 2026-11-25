module Network.MQTT.PacketId
  ( -- * PacketId
    PacketId (..),
    mkPacketId,
    -- * PacketIdError
    PacketIdError (..)
  )
where

import Data.Word (Word16)

-- PacketId --------------------------------------------------------------------

-- | Packet identifier, 1 to 65535 (v3 §2.3.1; v5 §2.2.1).
newtype PacketId = PacketId
  { getPacketId :: Word16 }
  deriving stock (Eq, Ord, Show)

-- | Validate a packet identifier. Zero is not allowed (v3 MQTT-2.3.1-1; v5
-- MQTT-2.2.1-2). The upper bound 65535 is the 'Word16' maximum.
mkPacketId :: Word16 -> Either PacketIdError PacketId
mkPacketId 0 = Left PacketIdZero
mkPacketId n = Right (PacketId n)

-- PacketIdError ---------------------------------------------------------------

-- | The reason a 'Word16' is not a valid packet identifier.
data PacketIdError
  = PacketIdZero
    -- ^ the identifier is 0
  deriving stock (Eq, Show)
