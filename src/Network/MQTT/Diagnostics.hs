{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Diagnostics
  ( -- * ProtocolError
    ProtocolError (..),
    -- ** Query
    protocolErrorReason,
    protocolErrorText
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data, DataType, constrIndex, dataTypeConstrs, dataTypeOf,
                  fromConstr, indexConstr, toConstr)
import Data.Hashable (Hashable)
import Data.Text (Text)
import GHC.Generics (Generic)

import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Property (PropertyIdentifier, propertyName)
import Network.MQTT.ReasonCode (ReasonCode (..))

-- ProtocolError ---------------------------------------------------------------

-- | A rule of the specification that a packet breaks. The connection of a
-- peer that sends such a packet is closed with 'protocolErrorReason'.
data ProtocolError
  = ReasonStringWithRequestProblemInfoZero
  | PacketBeforeConnAck
  | SecondConnAck
  | ConnectFromServer
  | SubscribeFromServer
  | UnsubscribeFromServer
  | PingReqFromServer
  | AuthWithoutMethodInConnect
  | AuthMethodMismatch
  | AuthWhileAnswering
  | AuthWithoutExchange
  | AuthBeforeConnAckReason
  | AuthReauthenticationReason
  | AuthDataWithoutMethod
  | Qos0PublishWithPacketId
  | Qos12PublishWithoutPacketId
  | PubAckNotAwaiting
  | PubRecNotAwaiting
  | SubAckReasonCountMismatch
  | UnsubAckReasonCountMismatch
  | ProtocolNameNotMqtt
  | UnexpectedProtocolLevel
  | EmptyTopicNameWithoutAlias
  | SharedSubscriptionWithNoLocal
  | SubscriptionMaximumQoS3
  | RetainHandling3
  | PacketIdentifierZero
  | SubscribeNoPayload
  | UnsubscribeNoPayload
  | SubAckNoPayload
  | UnsubAckNoPayload
  | UnknownTopicAlias
  | ConnAckReasonCodeInvalid
  | ConnAckAuthMethodMismatch
  | SessionPresentWithoutSession
  | TopicAliasZero
    -- ^ closes with 0x94, Topic Alias invalid
  | TopicAliasAboveMaximum
    -- ^ closes with 0x94, Topic Alias invalid
  | ReceiveMaximumExceeded
    -- ^ closes with 0x93, Receive Maximum exceeded
  | InboundPacketTooLarge
    -- ^ closes with 0x95, Packet too large
  | PayloadFormatInvalid
    -- ^ closes with 0x99, Payload format invalid
  | InvalidPropertyValue PropertyIdentifier
  | DuplicateProperty PropertyIdentifier
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable ProtocolError

-- | @since 1.0.0
instance Bounded ProtocolError where
  minBound = ReasonStringWithRequestProblemInfoZero

  maxBound = DuplicateProperty maxBound

-- | The constructors without a property, in the order they are declared,
-- then 'InvalidPropertyValue' and 'DuplicateProperty' of each property.
--
-- @since 1.0.0
instance Enum ProtocolError where
  fromEnum err =
    case err of
      InvalidPropertyValue property -> plainCount + fromEnum property
      DuplicateProperty property -> plainCount + propertyCount + fromEnum property
      _ -> constrIndex (toConstr err) - 1

  toEnum n
    | 0 <= n && n < plainCount = fromConstr (indexConstr protocolErrorType (n + 1))
    | plainCount <= n && n < plainCount + propertyCount = InvalidPropertyValue (toEnum (n - plainCount))
    | plainCount + propertyCount <= n && n < plainCount + 2 * propertyCount = DuplicateProperty (toEnum (n - plainCount - propertyCount))
    | otherwise = error "toEnum: not a 'ProtocolError'"

  enumFrom x = enumFromTo x maxBound

  enumFromThen x y = enumFromThenTo x y (if fromEnum y >= fromEnum x then maxBound else minBound)

protocolErrorType :: DataType
protocolErrorType = dataTypeOf ReasonStringWithRequestProblemInfoZero

-- The constructors without a property: every one but the last two.
plainCount :: Int
plainCount = length (dataTypeConstrs protocolErrorType) - 2

propertyCount :: Int
propertyCount = fromEnum (maxBound :: PropertyIdentifier) + 1

-- ProtocolError - Query -------------------------------------------------------

-- | The Reason Code a connection is closed with for a Protocol Error. It is
-- 0x82, Protocol Error, unless the specification gives the rule a Reason Code
-- of its own.
protocolErrorReason :: ProtocolError -> ReasonCode
protocolErrorReason err =
  case err of
    TopicAliasZero         -> ReasonTopicAliasInvalid
    TopicAliasAboveMaximum -> ReasonTopicAliasInvalid
    ReceiveMaximumExceeded -> ReasonReceiveMaximumExceeded
    InboundPacketTooLarge  -> ReasonPacketTooLarge
    PayloadFormatInvalid   -> ReasonPayloadFormatInvalid
    _                      -> ReasonProtocolError

-- | The message of a Protocol Error.
protocolErrorText :: ProtocolError -> Text
protocolErrorText err =
  case err of
    ReasonStringWithRequestProblemInfoZero -> "Reason String or User Property with Request Problem Information 0"
    PacketBeforeConnAck -> "packet received before CONNACK"
    SecondConnAck -> "second CONNACK"
    ConnectFromServer -> "CONNECT from the server"
    SubscribeFromServer -> "SUBSCRIBE from the server"
    UnsubscribeFromServer -> "UNSUBSCRIBE from the server"
    PingReqFromServer -> "PINGREQ from the server"
    AuthWithoutMethodInConnect -> "AUTH without an Authentication Method in CONNECT"
    AuthMethodMismatch -> "AUTH with a different Authentication Method than CONNECT"
    AuthWhileAnswering -> "AUTH while the previous one is still being answered"
    AuthWithoutExchange -> "AUTH with no authentication exchange running"
    AuthBeforeConnAckReason -> "AUTH before CONNACK with a reason other than 0x18"
    AuthReauthenticationReason -> "AUTH during re-authentication with a reason other than 0x00 or 0x18"
    AuthDataWithoutMethod -> "Authentication Data without an Authentication Method"
    Qos0PublishWithPacketId -> "QoS 0 PUBLISH with a packet identifier"
    Qos12PublishWithoutPacketId -> "QoS 1 or 2 PUBLISH without a packet identifier"
    PubAckNotAwaiting -> "PUBACK for a packet not awaiting one"
    PubRecNotAwaiting -> "PUBREC for a packet not awaiting one"
    SubAckReasonCountMismatch -> "SUBACK has a different number of reason codes than Topic Filters"
    UnsubAckReasonCountMismatch -> "UNSUBACK has a different number of reason codes than Topic Filters"
    ProtocolNameNotMqtt -> "Protocol Name is not MQTT"
    UnexpectedProtocolLevel -> "unexpected Protocol Level"
    EmptyTopicNameWithoutAlias -> "empty Topic Name without a Topic Alias"
    SharedSubscriptionWithNoLocal -> "No Local on a Shared Subscription"
    SubscriptionMaximumQoS3 -> "subscription Maximum QoS 3"
    RetainHandling3 -> "Retain Handling 3"
    PacketIdentifierZero -> "packet identifier 0"
    SubscribeNoPayload -> "SUBSCRIBE has no payload"
    UnsubscribeNoPayload -> "UNSUBSCRIBE has no payload"
    SubAckNoPayload -> "SUBACK has no payload"
    UnsubAckNoPayload -> "UNSUBACK has no payload"
    UnknownTopicAlias -> "unknown Topic Alias with an empty Topic Name"
    ConnAckReasonCodeInvalid -> "CONNACK reason code from 0x01 to 0x7F"
    ConnAckAuthMethodMismatch -> "CONNACK's Authentication Method is not the CONNECT's"
    SessionPresentWithoutSession -> "Session Present 1 but the client has no session state"
    TopicAliasZero -> "Topic Alias 0"
    TopicAliasAboveMaximum -> "Topic Alias above our Topic Alias Maximum"
    ReceiveMaximumExceeded -> "more QoS 1 and 2 PUBLISHes unacknowledged than our Receive Maximum"
    InboundPacketTooLarge -> "inbound packet larger than our Maximum Packet Size"
    PayloadFormatInvalid -> "PUBLISH with Payload Format Indicator 1 and a payload that is not UTF-8"
    InvalidPropertyValue property -> propertyName property <> " has an invalid value"
    DuplicateProperty property -> propertyName property <> " included more than once"
