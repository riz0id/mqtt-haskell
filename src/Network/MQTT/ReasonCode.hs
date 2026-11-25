module Network.MQTT.ReasonCode
  ( -- * ReasonCode
    ReasonCode (..),
    -- * Named values
    reasonSuccess,
    reasonNormalDisconnection,
    reasonGrantedQoS0,
    reasonGrantedQoS1,
    reasonGrantedQoS2,
    reasonDisconnectWithWill,
    reasonNoMatchingSubscribers,
    reasonNoSubscriptionExisted,
    reasonContinueAuthentication,
    reasonReAuthenticate,
    reasonUnspecifiedError,
    reasonMalformedPacket,
    reasonProtocolError,
    reasonImplementationSpecificError,
    reasonUnsupportedProtocolVersion,
    reasonClientIdentifierNotValid,
    reasonBadUserNameOrPassword,
    reasonNotAuthorized,
    reasonServerUnavailable,
    reasonServerBusy,
    reasonBanned,
    reasonServerShuttingDown,
    reasonBadAuthenticationMethod,
    reasonKeepAliveTimeout,
    reasonSessionTakenOver,
    reasonTopicFilterInvalid,
    reasonTopicNameInvalid,
    reasonPacketIdentifierInUse,
    reasonPacketIdentifierNotFound,
    reasonReceiveMaximumExceeded,
    reasonTopicAliasInvalid,
    reasonPacketTooLarge,
    reasonMessageRateTooHigh,
    reasonQuotaExceeded,
    reasonAdministrativeAction,
    reasonPayloadFormatInvalid,
    reasonRetainNotSupported,
    reasonQoSNotSupported,
    reasonUseAnotherServer,
    reasonServerMoved,
    reasonSharedSubscriptionsNotSupported,
    reasonConnectionRateExceeded,
    reasonMaximumConnectTime,
    reasonSubscriptionIdentifiersNotSupported,
    reasonWildcardSubscriptionsNotSupported,
    -- * DISCONNECT
    clientDisconnectReason
  )
where

import Data.Word (Word8)

-- ReasonCode ------------------------------------------------------------------

-- | MQTT 5.0 reason code (v5 §2.4, Table 2-6). Its meaning depends on the
-- packet that carries it, so the byte is kept as it is on the wire.
newtype ReasonCode = ReasonCode
  { getReasonCode :: Word8 }
  deriving stock (Eq, Ord, Show)

-- | Whether a client may send this code in a DISCONNECT (v5 Table 3-10, the
-- rows marked "Client" or "Client or Server"). The other codes belong to the
-- server alone, and the client never sends them.
clientDisconnectReason :: ReasonCode -> Bool
clientDisconnectReason (ReasonCode code) =
  code `elem` [0x00, 0x04, 0x80, 0x81, 0x82, 0x83, 0x90, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99]

-- | Reason code 0x00, Success (v5 Table 2-6).
reasonSuccess :: ReasonCode
reasonSuccess = ReasonCode 0x00

-- | Reason code 0x00, NormalDisconnection (v5 Table 2-6).
reasonNormalDisconnection :: ReasonCode
reasonNormalDisconnection = ReasonCode 0x00

-- | Reason code 0x00, GrantedQoS0 (v5 Table 2-6).
reasonGrantedQoS0 :: ReasonCode
reasonGrantedQoS0 = ReasonCode 0x00

-- | Reason code 0x01, GrantedQoS1 (v5 Table 2-6).
reasonGrantedQoS1 :: ReasonCode
reasonGrantedQoS1 = ReasonCode 0x01

-- | Reason code 0x02, GrantedQoS2 (v5 Table 2-6).
reasonGrantedQoS2 :: ReasonCode
reasonGrantedQoS2 = ReasonCode 0x02

-- | Reason code 0x04, DisconnectWithWill (v5 Table 2-6).
reasonDisconnectWithWill :: ReasonCode
reasonDisconnectWithWill = ReasonCode 0x04

-- | Reason code 0x10, NoMatchingSubscribers (v5 Table 2-6).
reasonNoMatchingSubscribers :: ReasonCode
reasonNoMatchingSubscribers = ReasonCode 0x10

-- | Reason code 0x11, NoSubscriptionExisted (v5 Table 2-6).
reasonNoSubscriptionExisted :: ReasonCode
reasonNoSubscriptionExisted = ReasonCode 0x11

-- | Reason code 0x18, ContinueAuthentication (v5 Table 2-6).
reasonContinueAuthentication :: ReasonCode
reasonContinueAuthentication = ReasonCode 0x18

-- | Reason code 0x19, ReAuthenticate (v5 Table 2-6).
reasonReAuthenticate :: ReasonCode
reasonReAuthenticate = ReasonCode 0x19

-- | Reason code 0x80, UnspecifiedError (v5 Table 2-6).
reasonUnspecifiedError :: ReasonCode
reasonUnspecifiedError = ReasonCode 0x80

-- | Reason code 0x81, MalformedPacket (v5 Table 2-6).
reasonMalformedPacket :: ReasonCode
reasonMalformedPacket = ReasonCode 0x81

-- | Reason code 0x82, ProtocolError (v5 Table 2-6).
reasonProtocolError :: ReasonCode
reasonProtocolError = ReasonCode 0x82

-- | Reason code 0x83, ImplementationSpecificError (v5 Table 2-6).
reasonImplementationSpecificError :: ReasonCode
reasonImplementationSpecificError = ReasonCode 0x83

-- | Reason code 0x84, UnsupportedProtocolVersion (v5 Table 2-6).
reasonUnsupportedProtocolVersion :: ReasonCode
reasonUnsupportedProtocolVersion = ReasonCode 0x84

-- | Reason code 0x85, ClientIdentifierNotValid (v5 Table 2-6).
reasonClientIdentifierNotValid :: ReasonCode
reasonClientIdentifierNotValid = ReasonCode 0x85

-- | Reason code 0x86, BadUserNameOrPassword (v5 Table 2-6).
reasonBadUserNameOrPassword :: ReasonCode
reasonBadUserNameOrPassword = ReasonCode 0x86

-- | Reason code 0x87, NotAuthorized (v5 Table 2-6).
reasonNotAuthorized :: ReasonCode
reasonNotAuthorized = ReasonCode 0x87

-- | Reason code 0x88, ServerUnavailable (v5 Table 2-6).
reasonServerUnavailable :: ReasonCode
reasonServerUnavailable = ReasonCode 0x88

-- | Reason code 0x89, ServerBusy (v5 Table 2-6).
reasonServerBusy :: ReasonCode
reasonServerBusy = ReasonCode 0x89

-- | Reason code 0x8A, Banned (v5 Table 2-6).
reasonBanned :: ReasonCode
reasonBanned = ReasonCode 0x8A

-- | Reason code 0x8B, ServerShuttingDown (v5 Table 2-6).
reasonServerShuttingDown :: ReasonCode
reasonServerShuttingDown = ReasonCode 0x8B

-- | Reason code 0x8C, BadAuthenticationMethod (v5 Table 2-6).
reasonBadAuthenticationMethod :: ReasonCode
reasonBadAuthenticationMethod = ReasonCode 0x8C

-- | Reason code 0x8D, KeepAliveTimeout (v5 Table 2-6).
reasonKeepAliveTimeout :: ReasonCode
reasonKeepAliveTimeout = ReasonCode 0x8D

-- | Reason code 0x8E, SessionTakenOver (v5 Table 2-6).
reasonSessionTakenOver :: ReasonCode
reasonSessionTakenOver = ReasonCode 0x8E

-- | Reason code 0x8F, TopicFilterInvalid (v5 Table 2-6).
reasonTopicFilterInvalid :: ReasonCode
reasonTopicFilterInvalid = ReasonCode 0x8F

-- | Reason code 0x90, TopicNameInvalid (v5 Table 2-6).
reasonTopicNameInvalid :: ReasonCode
reasonTopicNameInvalid = ReasonCode 0x90

-- | Reason code 0x91, PacketIdentifierInUse (v5 Table 2-6).
reasonPacketIdentifierInUse :: ReasonCode
reasonPacketIdentifierInUse = ReasonCode 0x91

-- | Reason code 0x92, PacketIdentifierNotFound (v5 Table 2-6).
reasonPacketIdentifierNotFound :: ReasonCode
reasonPacketIdentifierNotFound = ReasonCode 0x92

-- | Reason code 0x93, ReceiveMaximumExceeded (v5 Table 2-6).
reasonReceiveMaximumExceeded :: ReasonCode
reasonReceiveMaximumExceeded = ReasonCode 0x93

-- | Reason code 0x94, TopicAliasInvalid (v5 Table 2-6).
reasonTopicAliasInvalid :: ReasonCode
reasonTopicAliasInvalid = ReasonCode 0x94

-- | Reason code 0x95, PacketTooLarge (v5 Table 2-6).
reasonPacketTooLarge :: ReasonCode
reasonPacketTooLarge = ReasonCode 0x95

-- | Reason code 0x96, MessageRateTooHigh (v5 Table 2-6).
reasonMessageRateTooHigh :: ReasonCode
reasonMessageRateTooHigh = ReasonCode 0x96

-- | Reason code 0x97, QuotaExceeded (v5 Table 2-6).
reasonQuotaExceeded :: ReasonCode
reasonQuotaExceeded = ReasonCode 0x97

-- | Reason code 0x98, AdministrativeAction (v5 Table 2-6).
reasonAdministrativeAction :: ReasonCode
reasonAdministrativeAction = ReasonCode 0x98

-- | Reason code 0x99, PayloadFormatInvalid (v5 Table 2-6).
reasonPayloadFormatInvalid :: ReasonCode
reasonPayloadFormatInvalid = ReasonCode 0x99

-- | Reason code 0x9A, RetainNotSupported (v5 Table 2-6).
reasonRetainNotSupported :: ReasonCode
reasonRetainNotSupported = ReasonCode 0x9A

-- | Reason code 0x9B, QoSNotSupported (v5 Table 2-6).
reasonQoSNotSupported :: ReasonCode
reasonQoSNotSupported = ReasonCode 0x9B

-- | Reason code 0x9C, UseAnotherServer (v5 Table 2-6).
reasonUseAnotherServer :: ReasonCode
reasonUseAnotherServer = ReasonCode 0x9C

-- | Reason code 0x9D, ServerMoved (v5 Table 2-6).
reasonServerMoved :: ReasonCode
reasonServerMoved = ReasonCode 0x9D

-- | Reason code 0x9E, SharedSubscriptionsNotSupported (v5 Table 2-6).
reasonSharedSubscriptionsNotSupported :: ReasonCode
reasonSharedSubscriptionsNotSupported = ReasonCode 0x9E

-- | Reason code 0x9F, ConnectionRateExceeded (v5 Table 2-6).
reasonConnectionRateExceeded :: ReasonCode
reasonConnectionRateExceeded = ReasonCode 0x9F

-- | Reason code 0xA0, MaximumConnectTime (v5 Table 2-6).
reasonMaximumConnectTime :: ReasonCode
reasonMaximumConnectTime = ReasonCode 0xA0

-- | Reason code 0xA1, SubscriptionIdentifiersNotSupported (v5 Table 2-6).
reasonSubscriptionIdentifiersNotSupported :: ReasonCode
reasonSubscriptionIdentifiersNotSupported = ReasonCode 0xA1

-- | Reason code 0xA2, WildcardSubscriptionsNotSupported (v5 Table 2-6).
reasonWildcardSubscriptionsNotSupported :: ReasonCode
reasonWildcardSubscriptionsNotSupported = ReasonCode 0xA2
