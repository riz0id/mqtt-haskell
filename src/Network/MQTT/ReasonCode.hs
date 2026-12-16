{-# LANGUAGE PatternSynonyms #-}

module Network.MQTT.ReasonCode
  ( -- * ReasonCode
    ReasonCode
      ( ..,
        ReasonSuccess,
        ReasonNormalDisconnection,
        ReasonGrantedQoS0,
        ReasonGrantedQoS1,
        ReasonGrantedQoS2,
        ReasonDisconnectWithWill,
        ReasonNoMatchingSubscribers,
        ReasonNoSubscriptionExisted,
        ReasonContinueAuthentication,
        ReasonReAuthenticate,
        ReasonUnspecifiedError,
        ReasonMalformedPacket,
        ReasonProtocolError,
        ReasonImplementationSpecificError,
        ReasonUnsupportedProtocolVersion,
        ReasonClientIdentifierNotValid,
        ReasonBadUserNameOrPassword,
        ReasonNotAuthorized,
        ReasonServerUnavailable,
        ReasonServerBusy,
        ReasonBanned,
        ReasonServerShuttingDown,
        ReasonBadAuthenticationMethod,
        ReasonKeepAliveTimeout,
        ReasonSessionTakenOver,
        ReasonTopicFilterInvalid,
        ReasonTopicNameInvalid,
        ReasonPacketIdentifierInUse,
        ReasonPacketIdentifierNotFound,
        ReasonReceiveMaximumExceeded,
        ReasonTopicAliasInvalid,
        ReasonPacketTooLarge,
        ReasonMessageRateTooHigh,
        ReasonQuotaExceeded,
        ReasonAdministrativeAction,
        ReasonPayloadFormatInvalid,
        ReasonRetainNotSupported,
        ReasonQoSNotSupported,
        ReasonUseAnotherServer,
        ReasonServerMoved,
        ReasonSharedSubscriptionsNotSupported,
        ReasonConnectionRateExceeded,
        ReasonMaximumConnectTime,
        ReasonSubscriptionIdentifiersNotSupported,
        ReasonWildcardSubscriptionsNotSupported
      ),
    -- ** Query
    reasonIsFailure,
    clientDisconnectReason
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data)
import Data.Hashable (Hashable)
import Data.Word (Word8)
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)

-- ReasonCode ------------------------------------------------------------------

-- | MQTT 5.0 reason code (v5 §2.4, Table 2-6). Its meaning depends on the
-- packet that carries it, so the byte is kept as it is on the wire. Several
-- of the named patterns stand for the same byte.
newtype ReasonCode = ReasonCode
  { getReasonCode :: Word8 }
  deriving stock (Data, Eq, Generic, Lift, Ord, Show)
  deriving anyclass (NFData)
  deriving newtype (Bounded, Enum, Hashable, Read)

-- | Reason code 0x00, Success (v5 Table 2-6).
pattern ReasonSuccess :: ReasonCode
pattern ReasonSuccess = ReasonCode 0x00

-- | Reason code 0x00, NormalDisconnection (v5 Table 2-6).
pattern ReasonNormalDisconnection :: ReasonCode
pattern ReasonNormalDisconnection = ReasonCode 0x00

-- | Reason code 0x00, GrantedQoS0 (v5 Table 2-6).
pattern ReasonGrantedQoS0 :: ReasonCode
pattern ReasonGrantedQoS0 = ReasonCode 0x00

-- | Reason code 0x01, GrantedQoS1 (v5 Table 2-6).
pattern ReasonGrantedQoS1 :: ReasonCode
pattern ReasonGrantedQoS1 = ReasonCode 0x01

-- | Reason code 0x02, GrantedQoS2 (v5 Table 2-6).
pattern ReasonGrantedQoS2 :: ReasonCode
pattern ReasonGrantedQoS2 = ReasonCode 0x02

-- | Reason code 0x04, DisconnectWithWill (v5 Table 2-6).
pattern ReasonDisconnectWithWill :: ReasonCode
pattern ReasonDisconnectWithWill = ReasonCode 0x04

-- | Reason code 0x10, NoMatchingSubscribers (v5 Table 2-6).
pattern ReasonNoMatchingSubscribers :: ReasonCode
pattern ReasonNoMatchingSubscribers = ReasonCode 0x10

-- | Reason code 0x11, NoSubscriptionExisted (v5 Table 2-6).
pattern ReasonNoSubscriptionExisted :: ReasonCode
pattern ReasonNoSubscriptionExisted = ReasonCode 0x11

-- | Reason code 0x18, ContinueAuthentication (v5 Table 2-6).
pattern ReasonContinueAuthentication :: ReasonCode
pattern ReasonContinueAuthentication = ReasonCode 0x18

-- | Reason code 0x19, ReAuthenticate (v5 Table 2-6).
pattern ReasonReAuthenticate :: ReasonCode
pattern ReasonReAuthenticate = ReasonCode 0x19

-- | Reason code 0x80, UnspecifiedError (v5 Table 2-6).
pattern ReasonUnspecifiedError :: ReasonCode
pattern ReasonUnspecifiedError = ReasonCode 0x80

-- | Reason code 0x81, MalformedPacket (v5 Table 2-6).
pattern ReasonMalformedPacket :: ReasonCode
pattern ReasonMalformedPacket = ReasonCode 0x81

-- | Reason code 0x82, ProtocolError (v5 Table 2-6).
pattern ReasonProtocolError :: ReasonCode
pattern ReasonProtocolError = ReasonCode 0x82

-- | Reason code 0x83, ImplementationSpecificError (v5 Table 2-6).
pattern ReasonImplementationSpecificError :: ReasonCode
pattern ReasonImplementationSpecificError = ReasonCode 0x83

-- | Reason code 0x84, UnsupportedProtocolVersion (v5 Table 2-6).
pattern ReasonUnsupportedProtocolVersion :: ReasonCode
pattern ReasonUnsupportedProtocolVersion = ReasonCode 0x84

-- | Reason code 0x85, ClientIdentifierNotValid (v5 Table 2-6).
pattern ReasonClientIdentifierNotValid :: ReasonCode
pattern ReasonClientIdentifierNotValid = ReasonCode 0x85

-- | Reason code 0x86, BadUserNameOrPassword (v5 Table 2-6).
pattern ReasonBadUserNameOrPassword :: ReasonCode
pattern ReasonBadUserNameOrPassword = ReasonCode 0x86

-- | Reason code 0x87, NotAuthorized (v5 Table 2-6).
pattern ReasonNotAuthorized :: ReasonCode
pattern ReasonNotAuthorized = ReasonCode 0x87

-- | Reason code 0x88, ServerUnavailable (v5 Table 2-6).
pattern ReasonServerUnavailable :: ReasonCode
pattern ReasonServerUnavailable = ReasonCode 0x88

-- | Reason code 0x89, ServerBusy (v5 Table 2-6).
pattern ReasonServerBusy :: ReasonCode
pattern ReasonServerBusy = ReasonCode 0x89

-- | Reason code 0x8A, Banned (v5 Table 2-6).
pattern ReasonBanned :: ReasonCode
pattern ReasonBanned = ReasonCode 0x8A

-- | Reason code 0x8B, ServerShuttingDown (v5 Table 2-6).
pattern ReasonServerShuttingDown :: ReasonCode
pattern ReasonServerShuttingDown = ReasonCode 0x8B

-- | Reason code 0x8C, BadAuthenticationMethod (v5 Table 2-6).
pattern ReasonBadAuthenticationMethod :: ReasonCode
pattern ReasonBadAuthenticationMethod = ReasonCode 0x8C

-- | Reason code 0x8D, KeepAliveTimeout (v5 Table 2-6).
pattern ReasonKeepAliveTimeout :: ReasonCode
pattern ReasonKeepAliveTimeout = ReasonCode 0x8D

-- | Reason code 0x8E, SessionTakenOver (v5 Table 2-6).
pattern ReasonSessionTakenOver :: ReasonCode
pattern ReasonSessionTakenOver = ReasonCode 0x8E

-- | Reason code 0x8F, TopicFilterInvalid (v5 Table 2-6).
pattern ReasonTopicFilterInvalid :: ReasonCode
pattern ReasonTopicFilterInvalid = ReasonCode 0x8F

-- | Reason code 0x90, TopicNameInvalid (v5 Table 2-6).
pattern ReasonTopicNameInvalid :: ReasonCode
pattern ReasonTopicNameInvalid = ReasonCode 0x90

-- | Reason code 0x91, PacketIdentifierInUse (v5 Table 2-6).
pattern ReasonPacketIdentifierInUse :: ReasonCode
pattern ReasonPacketIdentifierInUse = ReasonCode 0x91

-- | Reason code 0x92, PacketIdentifierNotFound (v5 Table 2-6).
pattern ReasonPacketIdentifierNotFound :: ReasonCode
pattern ReasonPacketIdentifierNotFound = ReasonCode 0x92

-- | Reason code 0x93, ReceiveMaximumExceeded (v5 Table 2-6).
pattern ReasonReceiveMaximumExceeded :: ReasonCode
pattern ReasonReceiveMaximumExceeded = ReasonCode 0x93

-- | Reason code 0x94, TopicAliasInvalid (v5 Table 2-6).
pattern ReasonTopicAliasInvalid :: ReasonCode
pattern ReasonTopicAliasInvalid = ReasonCode 0x94

-- | Reason code 0x95, PacketTooLarge (v5 Table 2-6).
pattern ReasonPacketTooLarge :: ReasonCode
pattern ReasonPacketTooLarge = ReasonCode 0x95

-- | Reason code 0x96, MessageRateTooHigh (v5 Table 2-6).
pattern ReasonMessageRateTooHigh :: ReasonCode
pattern ReasonMessageRateTooHigh = ReasonCode 0x96

-- | Reason code 0x97, QuotaExceeded (v5 Table 2-6).
pattern ReasonQuotaExceeded :: ReasonCode
pattern ReasonQuotaExceeded = ReasonCode 0x97

-- | Reason code 0x98, AdministrativeAction (v5 Table 2-6).
pattern ReasonAdministrativeAction :: ReasonCode
pattern ReasonAdministrativeAction = ReasonCode 0x98

-- | Reason code 0x99, PayloadFormatInvalid (v5 Table 2-6).
pattern ReasonPayloadFormatInvalid :: ReasonCode
pattern ReasonPayloadFormatInvalid = ReasonCode 0x99

-- | Reason code 0x9A, RetainNotSupported (v5 Table 2-6).
pattern ReasonRetainNotSupported :: ReasonCode
pattern ReasonRetainNotSupported = ReasonCode 0x9A

-- | Reason code 0x9B, QoSNotSupported (v5 Table 2-6).
pattern ReasonQoSNotSupported :: ReasonCode
pattern ReasonQoSNotSupported = ReasonCode 0x9B

-- | Reason code 0x9C, UseAnotherServer (v5 Table 2-6).
pattern ReasonUseAnotherServer :: ReasonCode
pattern ReasonUseAnotherServer = ReasonCode 0x9C

-- | Reason code 0x9D, ServerMoved (v5 Table 2-6).
pattern ReasonServerMoved :: ReasonCode
pattern ReasonServerMoved = ReasonCode 0x9D

-- | Reason code 0x9E, SharedSubscriptionsNotSupported (v5 Table 2-6).
pattern ReasonSharedSubscriptionsNotSupported :: ReasonCode
pattern ReasonSharedSubscriptionsNotSupported = ReasonCode 0x9E

-- | Reason code 0x9F, ConnectionRateExceeded (v5 Table 2-6).
pattern ReasonConnectionRateExceeded :: ReasonCode
pattern ReasonConnectionRateExceeded = ReasonCode 0x9F

-- | Reason code 0xA0, MaximumConnectTime (v5 Table 2-6).
pattern ReasonMaximumConnectTime :: ReasonCode
pattern ReasonMaximumConnectTime = ReasonCode 0xA0

-- | Reason code 0xA1, SubscriptionIdentifiersNotSupported (v5 Table 2-6).
pattern ReasonSubscriptionIdentifiersNotSupported :: ReasonCode
pattern ReasonSubscriptionIdentifiersNotSupported = ReasonCode 0xA1

-- | Reason code 0xA2, WildcardSubscriptionsNotSupported (v5 Table 2-6).
pattern ReasonWildcardSubscriptionsNotSupported :: ReasonCode
pattern ReasonWildcardSubscriptionsNotSupported = ReasonCode 0xA2

-- ReasonCode - Query -----------------------------------------------------------

-- | Whether the code reports a failure: 0x80 or more (v5 §2.4).
reasonIsFailure :: ReasonCode -> Bool
reasonIsFailure (ReasonCode code) = code >= 0x80

-- | Whether a client may send this code in a DISCONNECT: the rows of v5 Table
-- 3-10 marked "Client" or "Client or Server", and 0x9B, which the table gives
-- to the server but v5 §3.3.4 has a client use. The other codes belong to the
-- server alone, and the client never sends them.
clientDisconnectReason :: ReasonCode -> Bool
clientDisconnectReason (ReasonCode code) =
  code `elem` [0x00, 0x04, 0x80, 0x81, 0x82, 0x83, 0x90, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9B]
