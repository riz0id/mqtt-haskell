module Network.MQTT.Codec.Error
  (
    DecodeError (..),
    decodeErrorReason,
    Parsed (..),
    DecodeResult,
    EncodeError (..)
  )
where

import Control.DeepSeq (NFData)
import Control.Exception (Exception)
import Data.ByteString (ByteString)
import Data.Data (Data)
import Data.Text (Text)

import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Diagnostics (ProtocolError, protocolErrorReason)
import Network.MQTT.Packet (Packet)
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription
  ( SharedFilterError,
    TopicFilterError
  )
import Network.MQTT.Topic (TopicNameError)

-- | The reason bytes are not a valid packet.
data DecodeError
  = MalformedPacket Text
    -- ^ the bytes cannot be parsed as the specification describes
  | ProtocolViolation ProtocolError
    -- ^ the bytes parse, and break this rule
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | The Reason Code a connection is closed with for a packet that does not
-- decode.
decodeErrorReason :: DecodeError -> ReasonCode
decodeErrorReason (MalformedPacket _) = ReasonMalformedPacket
decodeErrorReason (ProtocolViolation err) = protocolErrorReason err

-- | The result of decoding one value from the front of a buffer.
data Parsed a
  = NeedMore
    -- ^ the buffer ends inside the value; supply more bytes and retry
  | Decoded a ByteString
    -- ^ the value, and the bytes after it
  | DecodeFailed DecodeError
    -- ^ the bytes cannot be a valid value
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | The result of decoding one packet.
type DecodeResult = Parsed Packet

-- | The reason a packet cannot be encoded. A 'Text' names the field or the
-- property the error is in.
data EncodeError
  = UnsupportedInV311 Text
    -- ^ MQTT 3.1.1 has no encoding for this
  | VersionMismatch Text
  | StringTooLong Text Int
    -- ^ the UTF-8 encoding is over 65,535 bytes; carries the actual length
  | StringContainsNull Text
  | BinaryTooLong Text Int
    -- ^ the data is over 65,535 bytes; carries the actual length
  | RemainingLengthTooLarge Int
  | PropertiesTooLong Text Int
    -- ^ the properties are over 268,435,455 bytes; carries the actual length
  | InvalidTopicName TopicNameError
  | InvalidTopicFilter TopicFilterError
  | InvalidSharedFilter SharedFilterError
  | InvalidResponseTopic TopicNameError
  | SharePrefixInPlainFilter Text
  | PayloadNotUtf8 Text
  | DupWithQoS0
  | EncodeViolation ProtocolError
    -- ^ the packet breaks this rule, so a peer would refuse it
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Exception EncodeError
