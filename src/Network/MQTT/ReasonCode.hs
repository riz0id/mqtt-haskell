module Network.MQTT.ReasonCode
  ( -- * ReasonCode
    ReasonCode (..)
  )
where

import Data.Word (Word8)

-- ReasonCode ------------------------------------------------------------------

-- | MQTT 5.0 reason code (v5 §2.4, Table 2-6). Its meaning depends on the
-- packet that carries it, so the byte is kept as it is on the wire.
newtype ReasonCode = ReasonCode
  { getReasonCode :: Word8 }
  deriving stock (Eq, Ord, Show)
