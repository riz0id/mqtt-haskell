module Network.MQTT.Engine.MonoTime where

import Data.Word (Word64)

-- | Monotonic clock reading in nanoseconds.
newtype MonoTime = MonoTime { getMonoTime :: Word64 }
  deriving stock (Eq, Ord, Show)
