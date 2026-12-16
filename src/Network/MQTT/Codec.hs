-- | The MQTT packet codec: 'encodePacket' and 'decodePacket' for MQTT 3.1.1
-- and MQTT 5.0, with their error and result types.
module Network.MQTT.Codec
  ( -- * DecodeError
    DecodeError (..),
    decodeErrorReason,
    -- * DecodeResult
    Parsed (..),
    DecodeResult,
    decodePacket,
    -- * EncodeError
    EncodeError (..),
    PayloadCheck (..),
    -- * Encoding
    Encoding (..),
    encodingToByteString,
    encodePacket,
    encodedLength,
    encodedLengthWith,
    encodeFrame,
    encodeFrameWith,
    -- * Framing
    frameSize
  )
where

import Network.MQTT.Codec.Encoding (Encoding (..), encodingToByteString)
import Network.MQTT.Codec.Error (DecodeError (..), EncodeError (..),
                                 Parsed (..), decodeErrorReason)
import Network.MQTT.Codec.Packet (DecodeResult, PayloadCheck (..), decodePacket,
                                  encodeFrame, encodeFrameWith, encodePacket,
                                  encodedLength, encodedLengthWith, frameSize)
