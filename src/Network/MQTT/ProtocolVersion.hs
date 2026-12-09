module Network.MQTT.ProtocolVersion
  ( -- * ProtocolVersion
    ProtocolVersion (..),
    -- ** Basic Operations
    defaultProtocolVersion,
  )
where

import Data.Default (Default (..))

-- ProtocolVersion -------------------------------------------------------------

-- | The MQTT protocol version.
data ProtocolVersion
  = MQTT311
    -- ^ MQTT protocol 3.1.1
  | MQTT50
    -- ^ MQTT protocol 5.0
  deriving stock (Bounded, Enum, Eq, Ord, Show)

-- | Implemented via 'ProtocolVersion'
--
-- @since 1.0.0
instance Default ProtocolVersion where
  def = defaultProtocolVersion

-- ProtocolVersion - Basic Operations ------------------------------------------

defaultProtocolVersion :: ProtocolVersion
defaultProtocolVersion = MQTT50