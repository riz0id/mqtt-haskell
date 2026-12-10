module Network.MQTT.Codec.Error
  (
    ErrorClass (..),
    DecodeError (..),
    Parsed (..),
    DecodeResult,
    EncodeError (..),
    malformed,
    protocolError
  )
where

import Data.ByteString (ByteString)
import Data.Text (Text)
import Data.Text qualified as Text

import Network.MQTT.Diagnostics (ProtocolError, protocolErrorString)
import Network.MQTT.Packet (Packet)
import Network.MQTT.Subscription
  ( SharedFilterError,
    TopicFilterError
  )
import Network.MQTT.Topic (TopicNameError)

data ErrorClass
  = MalformedPacket
  | ProtocolViolation
  | TopicAliasInvalid
  deriving stock (Bounded, Enum, Eq, Ord, Show)

data DecodeError = DecodeError
  { decodeErrorClass :: ErrorClass
  , decodeErrorDetail :: Text
  }
  deriving stock (Eq, Show)

malformed :: Text -> DecodeError
malformed = DecodeError MalformedPacket

protocolError :: ProtocolError -> DecodeError
protocolError err = DecodeError ProtocolViolation (Text.pack (protocolErrorString err))

-- | The result of decoding one value from the front of a buffer.
data Parsed a
  = NeedMore
    -- ^ the buffer ends inside the value; supply more bytes and retry
  | Decoded a ByteString
    -- ^ the value, and the bytes after it
  | DecodeFailed DecodeError
    -- ^ the bytes cannot be a valid value
  deriving stock (Eq, Show)

-- | The result of decoding one packet.
type DecodeResult = Parsed Packet

data EncodeError
  = PropertiesInV311 Text
  | UnsupportedInV311 Text
  | VersionMismatch Text
  | StringTooLong Text Int
  | StringContainsNull Text
  | BinaryTooLong Text Int
  | RemainingLengthTooLarge Int
  | InvalidTopicName TopicNameError
  | InvalidTopicFilter TopicFilterError
  | InvalidSharedFilter SharedFilterError
  | PacketIdZero
  | InvalidProperties Text
  | NoLocalOnSharedSubscription
  | SharePrefixInPlainFilter Text
  | InvalidResponseTopic TopicNameError
  | PayloadNotUtf8 Text
  | AuthenticationDataWithoutMethod
  | PacketIdQoSMismatch
  | DupWithQoS0
  deriving stock (Eq, Show)
