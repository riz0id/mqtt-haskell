module Network.MQTT.Engine.Config
  ( -- * Config
    Config (..)
  )
where

import Data.Word (Word64)

-- Config ----------------------------------------------------------------------

-- | Engine settings that do not change during a connection.
data Config = Config
  { configPingTimeout :: Word64
    -- ^ nanoseconds to wait for PINGRESP before closing
  , configCheckPayloadFormat :: Bool
    -- ^ check UTF-8 when the Payload Format Indicator is 1
  }
  deriving stock (Eq, Show)
