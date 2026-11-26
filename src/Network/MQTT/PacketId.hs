module Network.MQTT.PacketId
  ( -- * PacketId
    PacketId (..),
    -- ** Basic Operations
    integralToPacketId,
    word32ToPacketId,
  )
where

import Control.Applicative (Alternative (..))

import Data.Bits (Bits, toIntegralSized)
import Data.Maybe (fromMaybe)
import Data.Word (Word16)

-- PacketId --------------------------------------------------------------------

newtype PacketId = PacketId
  { getPacketId :: Word16 }
  deriving stock (Eq, Ord, Show)

-- | @since 1.0.0
instance Bounded PacketId where
  minBound = PacketId { getPacketId = 1 }

  maxBound = PacketId { getPacketId = maxBound }

-- | @since 1.0.0
instance Enum PacketId where
  fromEnum = fromIntegral . getPacketId

  toEnum = fromMaybe (error "toEnum: not a 'PacketId'") . integralToPacketId

-- PacketId - Basic Operations -------------------------------------------------

integralToPacketId :: (Alternative m, Bits a, Integral a) => a -> m PacketId
integralToPacketId = maybe empty word32ToPacketId . toIntegralSized

word32ToPacketId :: Alternative m => Word16 -> m PacketId
word32ToPacketId 0 = empty
word32ToPacketId n = pure PacketId { getPacketId = n }
