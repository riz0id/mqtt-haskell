module Network.MQTT.PacketId
  ( -- * PacketId
    PacketId (..),
    -- ** Basic Operations
    mkPacketId,
  )
where

import Control.Applicative (Alternative (..))

import Data.Word (Word16)

-- PacketId --------------------------------------------------------------------

-- | Packet identifier, 1 to 65535 (v3 §2.3.1; v5 §2.2.1).
newtype PacketId = PacketId
  { getPacketId :: Word16 }
  deriving stock (Eq, Ord, Show)

-- PacketId - Basic Operations -------------------------------------------------

-- | Validate a packet identifier. Zero is not allowed (v3 MQTT-2.3.1-1; v5
-- MQTT-2.2.1-2). The upper bound 65535 is the 'Word16' maximum.
mkPacketId :: Alternative m => Word16 -> m PacketId
mkPacketId 0 = empty
mkPacketId n = pure (PacketId n)
