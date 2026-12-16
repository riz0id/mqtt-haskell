module Network.MQTT.Engine.Config
  ( -- * Config
    Config (..)
  )
where

import Control.DeepSeq (NFData)
import GHC.Generics (Generic)
import Nanotime (TimeDelta)

import Network.MQTT.Orphans ()

-- Config ----------------------------------------------------------------------

-- | Engine settings that do not change during a connection.
data Config = Config
  { configPingTimeout        :: TimeDelta
    -- ^ how long to wait for PINGRESP before closing
  , configPingLead           :: TimeDelta
    -- ^ how long before the Keep Alive interval ends PINGREQ is sent. The engine sees time only at each 'Network.MQTT.Engine.Input.Tick',
    -- so a PINGREQ due between two ticks goes out at the later one. With a
    -- lead of at least the time between ticks, the tick that sends PINGREQ
    -- comes no later than the end of the interval, so the gap between two
    -- packets the client sends never exceeds the Keep Alive (v3
    -- [MQTT-3.1.2-23]; v5 §3.1.2.10). The runtime sets it to one tick.
  , configCheckPayloadFormat :: Bool
    -- ^ check that an inbound 5.0 PUBLISH with Payload Format Indicator 1
    -- carries well-formed UTF-8, and if not, send DISCONNECT 0x99, Payload
    -- format invalid, and close (v5 §3.3.2.3.2, a MAY for the receiver).
    -- Off by default
  }
  deriving stock (Eq, Generic, Ord, Show)
  deriving anyclass (NFData)
