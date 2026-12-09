module Network.MQTT.Codec.Error
  (
    ErrorClass (..),
    DecodeError (..),
    DecodeResult (..),
    EncodeError (..),
    malformed,
    protocolError
  )
where

import Data.ByteString (ByteString)
import Data.Text (Text)

import Network.MQTT.Packet (Packet)
import Network.MQTT.SubscriptionFilter
  ( SharedFilterError,
    TopicFilterError
  )
import Network.MQTT.TopicName (TopicNameError)

data ErrorClass
  = MalformedPacket
  | ProtocolError
  | TopicAliasInvalid
  deriving stock (Bounded, Enum, Eq, Ord, Show)

data DecodeError = DecodeError
  { decodeErrorClass :: ErrorClass
  , decodeErrorDetail :: Text
  }
  deriving stock (Eq, Show)

malformed :: Text -> DecodeError
malformed = DecodeError MalformedPacket

protocolError :: Text -> DecodeError
protocolError = DecodeError ProtocolError

data DecodeResult
  = NeedMore
  | Decoded Packet ByteString
  | DecodeFailed DecodeError
  deriving stock (Eq, Show)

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
  | WildcardInResponseTopic Text
  | PayloadNotUtf8 Text
  | AuthenticationDataWithoutMethod
  | SubscriptionIdentifierInPublish
  | PacketIdQoSMismatch
  | DupWithQoS0
  deriving stock (Eq, Show)
