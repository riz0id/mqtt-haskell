module Network.MQTT.Engine.MonoTime
  ( -- * MonoTime
    MonoTime (..)
  )
where

import Data.Word (Word64)

-- MonoTime --------------------------------------------------------------------

-- | Monotonic clock reading in nanoseconds.
newtype MonoTime = MonoTime
  { getMonoTime :: Word64 }
  deriving newtype (Bounded, Enum, Eq, Ord, Show)
