module Network.MQTT.Codec
  ( -- * ErrorClass
    ErrorClass (..),
    -- * DecodeError
    DecodeError (..),
    -- * DecodeResult
    DecodeResult (..)
  )
where

import Data.ByteString (ByteString)
import Data.Text (Text)

import Network.MQTT.Packet (Packet)

-- ErrorClass ------------------------------------------------------------------

-- | The two error classes the specification defines for bad input
-- (v5 §4.13.1). The engine maps them to reason codes 0x81 and 0x82.
data ErrorClass
  = MalformedPacket
    -- ^ reason code 0x81
  | ProtocolError
    -- ^ reason code 0x82
  deriving stock (Bounded, Enum, Eq, Ord, Show)

-- DecodeError -----------------------------------------------------------------

-- | Why a byte sequence could not be decoded.
data DecodeError = DecodeError
  { decodeErrorClass :: ErrorClass
    -- ^ which error class the specification assigns to the problem
  , decodeErrorDetail :: Text
    -- ^ human-readable description
  }
  deriving stock (Eq, Show)

-- DecodeResult ----------------------------------------------------------------

-- | Result of decoding one packet from the front of a buffer.
data DecodeResult
  = NeedMore
    -- ^ the buffer holds no complete packet yet
  | Decoded Packet ByteString
    -- ^ one packet, and the bytes after it
  | DecodeFailed DecodeError
  deriving stock (Eq, Show)
