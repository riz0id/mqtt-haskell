-- | Engine inputs with the time each is stepped at, for the engine tests.
module Engine.Timed
  ( Timed (..),
    at,
    tickAt,
    stepTimed
  )
where

import Data.Word (Word64)
import Nanotime (MonoTime (..))

import Network.MQTT.Engine (Engine, step)
import Network.MQTT.Engine.Config (Config)
import Network.MQTT.Engine.Input (Input (..))
import Network.MQTT.Engine.Output (Output)

-- | An input, and the time it is stepped at.
data Timed = Timed
  { timedAt :: MonoTime
  , timedInput :: Input
  }
  deriving stock (Eq, Show)

-- | These inputs, in order, all at this many milliseconds.
at :: Word64 -> [Input] -> [Timed]
at ms = map (Timed (milliseconds ms))

-- | A 'Tick' at this many milliseconds.
tickAt :: Word64 -> Timed
tickAt ms = Timed (milliseconds ms) Tick

milliseconds :: Word64 -> MonoTime
milliseconds ms = MonoTime (ms * 1000000)

stepTimed :: Config -> Timed -> Engine -> (Engine, [Output])
stepTimed config (Timed now input) = step config now input
