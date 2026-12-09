-- | The MQTT packet codec: 'encodePacket' and 'decodePacket' for MQTT 3.1.1
-- and MQTT 5.0, with their error and result types.
module Network.MQTT.Codec
  ( -- * ErrorClass
    ErrorClass (..),
    -- * DecodeError
    DecodeError (..),
    -- * DecodeResult
    Parsed (..),
    DecodeResult,
    decodePacket,
    -- * EncodeError
    EncodeError (..),
    encodePacket,
    encodedLength,
    encodeFrame,
    -- * Framing
    frameSize
  )
where

import Network.MQTT.Codec.Error
  ( DecodeError (..),
    DecodeResult,
    EncodeError (..),
    ErrorClass (..),
    Parsed (..)
  )
import Network.MQTT.Codec.Packet (decodePacket, encodedLength, encodeFrame, encodePacket, frameSize)
