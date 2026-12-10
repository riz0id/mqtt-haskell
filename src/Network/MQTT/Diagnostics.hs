module Network.MQTT.Diagnostics
  ( -- * ProtocolError
    ProtocolError (..),
    protocolErrorString
  )
where

-- ProtocolError ---------------------------------------------------------------

-- | A Protocol Error: a peer broke a rule that the specification says is a
-- Protocol Error. The connection is closed with Reason Code 0x82.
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
  | ResponseTopicInvalid
  | SubscriptionIdentifierInvalid
  | RequestProblemInformationInvalid
  | RequestResponseInformationInvalid
  | RetainAvailableInvalid
  | WildcardSubscriptionAvailableInvalid
  | SubscriptionIdentifierAvailableInvalid
  | SharedSubscriptionAvailableInvalid
  | MaximumQoSInvalid
  | ReceiveMaximumInvalid
  | MaximumPacketSizeInvalid
  deriving stock (Eq, Ord, Show)

-- | The message of a Protocol Error, as it is reported in a close.
protocolErrorString :: ProtocolError -> String
protocolErrorString err = case err of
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
  AuthDataWithoutMethod -> "Authentication Data without an Authentication Method"
  AuthReauthenticationReason -> "AUTH during re-authentication with a reason other than 0x00 or 0x18"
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
  ResponseTopicInvalid -> "Response Topic has an invalid value"
  SubscriptionIdentifierInvalid -> "Subscription Identifier has an invalid value"
  RequestProblemInformationInvalid -> "Request Problem Information has an invalid value"
  RequestResponseInformationInvalid -> "Request Response Information has an invalid value"
  RetainAvailableInvalid -> "Retain Available has an invalid value"
  WildcardSubscriptionAvailableInvalid -> "Wildcard Subscription Available has an invalid value"
  SubscriptionIdentifierAvailableInvalid -> "Subscription Identifier Available has an invalid value"
  SharedSubscriptionAvailableInvalid -> "Shared Subscription Available has an invalid value"
  MaximumQoSInvalid -> "Maximum QoS has an invalid value"
  ReceiveMaximumInvalid -> "Receive Maximum has an invalid value"
  MaximumPacketSizeInvalid -> "Maximum Packet Size has an invalid value"
