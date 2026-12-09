module Network.MQTT.Packet.Disconnect
  ( -- * Disconnect
    Disconnect (..),
    -- * DisconnectProperties
    DisconnectProperties (..)
  )
where

import Data.Text (Text)
import Data.Word (Word32)

import Network.MQTT.ReasonCode (ReasonCode)

-- Disconnect ------------------------------------------------------------------

-- | DISCONNECT (v3 §3.14; v5 §3.14). MQTT 3.1.1 has no body, so the reason is 0x00.
data Disconnect = Disconnect
  { disconnectReason :: ReasonCode
    -- ^ why the connection is closing
  , disconnectProperties :: DisconnectProperties
    -- ^ MQTT 5.0 properties
  }
  deriving stock (Eq, Show)

-- DisconnectProperties --------------------------------------------------------

-- | The properties allowed in a DISCONNECT packet (v5 §3.14.2.2, Table 2-4).
data DisconnectProperties = DisconnectProperties
  { propSessionExpiryInterval :: Word32
    -- ^ 0x11, Four Byte Integer
    --
    -- Default: the Session Expiry Interval sent in CONNECT.
  , propServerReference :: Text
    -- ^ 0x1C, UTF-8 string. An empty @propServerReference@ (i.e. the bytes
    -- @1C 00 00@ per the MQTT 5.0 specification) is interpreted as the absence
    -- of 'propServerReference'.
    --
    -- Default: @Text.empty@.
  , propReasonString :: Maybe Text
    -- ^ 0x1F, UTF-8 string
  , propUserProperties :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
    --
    -- Default: the empty list, @[]@.
  }
  deriving stock (Eq, Ord, Show)
