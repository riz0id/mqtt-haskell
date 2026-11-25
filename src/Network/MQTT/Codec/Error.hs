module Network.MQTT.Codec.Error
  ( -- * ErrorClass
    ErrorClass (..),
    -- * DecodeError
    DecodeError (..),
    -- * DecodeResult
    DecodeResult (..),
    -- * EncodeError
    EncodeError (..)
  )
where

import Data.ByteString (ByteString)
import Data.Text (Text)

import Network.MQTT.ClientId (ClientIdError)
import Network.MQTT.Packet (Packet)
import Network.MQTT.PacketId (PacketIdError)
import Network.MQTT.SubscriptionFilter
  ( SharedFilterError,
    TopicFilterError
  )
import Network.MQTT.TopicName (TopicNameError)

-- ErrorClass ------------------------------------------------------------------

-- | The two error classes the specification defines for bad input
-- (v5 §4.13.1), plus the one specific reason it assigns to a Topic Alias of 0
-- (v5 §3.3.2.3.4). The engine maps them to reason codes 0x81, 0x82 and 0x94.
data ErrorClass
  = MalformedPacket
    -- ^ reason code 0x81
  | ProtocolError
    -- ^ reason code 0x82
  | TopicAliasInvalid
    -- ^ reason code 0x94: a Topic Alias of 0 (v5 §3.3.2.3.4)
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
    -- ^ the bytes cannot be a valid packet
  deriving stock (Eq, Show)

-- EncodeError -----------------------------------------------------------------

-- | Why a packet could not be encoded. The encoder checks every value it
-- writes, so a packet built with the raw constructors cannot put invalid bytes
-- on the wire. Each 'Text' field names the packet field at fault.
data EncodeError
  = PropertiesInV311 Text
    -- ^ an MQTT 3.1.1 packet carries a non-empty property set, which only
    -- MQTT 5.0 can carry; names the property set
  | UnsupportedInV311 Text
    -- ^ a field holds a value that MQTT 3.1.1 cannot carry: a non-zero reason
    -- code, subscription options other than the maximum QoS, UNSUBACK reason
    -- codes, an AUTH packet, or a password without a user name
    -- (v3 [MQTT-3.1.2-22]); names the field
  | VersionMismatch Text
    -- ^ a field fixed to one protocol version disagrees with the version being
    -- encoded, such as 'Network.MQTT.Packet.Connect.connectVersion' or the
    -- CONNACK result constructor; names the field
  | StringTooLong Text Int
    -- ^ a UTF-8 string field encodes to more than 65,535 bytes
    -- (v3 §1.5.3; v5 [MQTT-1.5.4-3]); carries the field and the byte length
  | StringContainsNull Text
    -- ^ a UTF-8 string field contains U+0000 (v3 [MQTT-1.5.3-2];
    -- v5 [MQTT-1.5.4-2]); names the field
  | BinaryTooLong Text Int
    -- ^ a binary data field is longer than 65,535 bytes (v5 §1.5.6);
    -- carries the field and the length
  | RemainingLengthTooLarge Int
    -- ^ the packet body is longer than 268,435,455 bytes, the largest
    -- Remaining Length (v3 §2.2.3; v5 §2.1.4); carries the body length
  | InvalidTopicName TopicNameError
    -- ^ a topic name breaks a rule of 'Network.MQTT.TopicName.mkTopicName'
  | InvalidTopicFilter TopicFilterError
    -- ^ a topic filter breaks a rule of
    -- 'Network.MQTT.SubscriptionFilter.mkTopicFilter'
  | InvalidSharedFilter SharedFilterError
    -- ^ a shared subscription group breaks a rule of
    -- 'Network.MQTT.SubscriptionFilter.mkSharedFilter'
  | InvalidClientId ClientIdError
    -- ^ the client identifier breaks a rule of
    -- 'Network.MQTT.ClientId.mkClientId'
  | InvalidPacketId PacketIdError
    -- ^ a packet identifier is 0 (v3 [MQTT-2.3.1-1]; v5 [MQTT-2.2.1-3])
  | InvalidProperties Text
    -- ^ the property encoder rejected a property set: a property not allowed
    -- in that packet (v5 §2.2.2.2), a value too long, or a Subscription
    -- Identifier out of range; in SUBSCRIBE also a Subscription Identifier of
    -- 0 or more than one of them (v5 §3.8.2.1.2); names the property set
  | NoLocalOnSharedSubscription
    -- ^ a SUBSCRIBE sets No Local on a shared subscription, which is a
    -- Protocol Error (v5 [MQTT-3.8.3-4])
  | SharePrefixInPlainFilter Text
    -- ^ on MQTT 5.0, a SUBSCRIBE or UNSUBSCRIBE carries a
    -- 'Network.MQTT.SubscriptionFilter.PlainFilter' that starts with
    -- @$share/@. The server reads any such filter as a shared subscription
    -- (v5 §4.8.2, [MQTT-4.8.2-1]), so it would escape the shared rules, the
    -- group check of [MQTT-4.8.2-2] and No Local of [MQTT-3.8.3-4]; a shared
    -- subscription must be given as
    -- 'Network.MQTT.SubscriptionFilter.SharedSubscription'. MQTT 3.1.1 has no
    -- shared subscriptions, so there it is an ordinary filter. Carries the
    -- filter
  | WildcardInResponseTopic Text
    -- ^ the Response Topic of a PUBLISH or of the Will Properties contains
    -- @+@ or @#@ (v5 [MQTT-3.3.2-14], §3.1.3.2.6); names the property set
  | PayloadNotUtf8 Text
    -- ^ the Payload Format Indicator is 1 but the payload is not well-formed
    -- UTF-8 (v5 §3.3.2.3.2 for a PUBLISH, §3.1.3.2.3 for the Will); names
    -- the payload field
  | SubscriptionIdentifierInPublish
    -- ^ a PUBLISH carries a Subscription Identifier, which a client must not
    -- send (v5 [MQTT-3.3.4-6])
  | PacketIdQoSMismatch
    -- ^ a PUBLISH has a packet identifier with QoS 0, or none with QoS 1 or 2
    -- (v3 §2.3.1; v5 [MQTT-2.2.1-2])
  | DupWithQoS0
    -- ^ a PUBLISH has DUP set with QoS 0 (v3 [MQTT-3.3.1-2];
    -- v5 [MQTT-3.3.1-2])
  deriving stock (Eq, Show)
