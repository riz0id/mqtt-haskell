{-# LANGUAGE PatternSynonyms #-}

module Network.MQTT.Packet.ConnAck
  ( -- * ConnAck
    ConnAck (..),
    -- * ConnAckResult
    ConnAckResult (..),
    -- * ConnectReturnCode
    ConnectReturnCode
      ( ReturnAccepted,
        ReturnUnacceptableProtocolLevel,
        ReturnIdentifierRejected,
        ReturnServerUnavailable,
        ReturnBadUserNameOrPassword,
        ReturnNotAuthorized,
        ..
      ),
    -- * ConnAckProperties
    ConnAckProperties (..),
    -- ** Basic Operations
    defaultConnAckProperties,
  )
where

import Control.DeepSeq (NFData)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Data (Data)
import Data.Default (Default (..))
import Data.Hashable (Hashable)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word8)

import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Core (ClientId, QoS (..))
import Network.MQTT.Property (PacketSize (..), ReasonString (..), ReceiveMaximum, SessionExpiryInterval, KeepAlive, TopicAliasMaximum)
import Network.MQTT.ReasonCode (ReasonCode)

-- ConnAck ---------------------------------------------------------------------

-- | CONNACK (v3 §3.2; v5 §3.2).
data ConnAck = ConnAck
  { connAckSessionPresent :: Bool
    -- ^ the server still holds session state for this client; encoded as 0
    -- when the result is a refusal
  , connAckResult :: ConnAckResult
    -- ^ the return code (MQTT 3.1.1) or reason code (MQTT 5.0)
  , connAckProperties :: ConnAckProperties
    -- ^ MQTT 5.0 properties; empty for MQTT 3.1.1
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Show)
  deriving anyclass (NFData)

-- ConnAckResult ---------------------------------------------------------------

-- | The result code in CONNACK. The constructor follows the protocol version.
data ConnAckResult
  = ConnAckV311 ConnectReturnCode
  | ConnAckV50 ReasonCode
  deriving stock (Data, Eq, Generic, Lift, Ord, Show)
  deriving anyclass (NFData)

-- ConnectReturnCode -----------------------------------------------------------

-- | MQTT 3.1.1 CONNACK return code (v3 §3.2.2.3, Table 3.1), as the byte on
-- the wire. The codes from 0x06 to 0xFF are reserved.
newtype ConnectReturnCode = ConnectReturnCode
  { getConnectReturnCode :: Word8 }
  deriving newtype (Bounded, Enum, Eq, Hashable, Ord)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

instance Show ConnectReturnCode where
  showsPrec _ ReturnAccepted = showString "ReturnAccepted"
  showsPrec _ ReturnUnacceptableProtocolLevel = showString "ReturnUnacceptableProtocolLevel"
  showsPrec _ ReturnIdentifierRejected = showString "ReturnIdentifierRejected"
  showsPrec _ ReturnServerUnavailable = showString "ReturnServerUnavailable"
  showsPrec _ ReturnBadUserNameOrPassword = showString "ReturnBadUserNameOrPassword"
  showsPrec _ ReturnNotAuthorized = showString "ReturnNotAuthorized"
  showsPrec p (ConnectReturnCode code) = showParen (p > 10) (showString "ConnectReturnCode " . showsPrec 11 code)

-- | 0x00
pattern ReturnAccepted :: ConnectReturnCode
pattern ReturnAccepted = ConnectReturnCode { getConnectReturnCode = 0x00 }

-- | 0x01
pattern ReturnUnacceptableProtocolLevel :: ConnectReturnCode
pattern ReturnUnacceptableProtocolLevel = ConnectReturnCode { getConnectReturnCode = 0x01 }

-- | 0x02
pattern ReturnIdentifierRejected :: ConnectReturnCode
pattern ReturnIdentifierRejected = ConnectReturnCode { getConnectReturnCode = 0x02 }

-- | 0x03
pattern ReturnServerUnavailable :: ConnectReturnCode
pattern ReturnServerUnavailable = ConnectReturnCode { getConnectReturnCode = 0x03 }

-- | 0x04
pattern ReturnBadUserNameOrPassword :: ConnectReturnCode
pattern ReturnBadUserNameOrPassword = ConnectReturnCode { getConnectReturnCode = 0x04 }

-- | 0x05
pattern ReturnNotAuthorized :: ConnectReturnCode
pattern ReturnNotAuthorized = ConnectReturnCode { getConnectReturnCode = 0x05 }

{-# COMPLETE
  ReturnAccepted,
  ReturnUnacceptableProtocolLevel,
  ReturnIdentifierRejected,
  ReturnServerUnavailable,
  ReturnBadUserNameOrPassword,
  ReturnNotAuthorized,
  ConnectReturnCode
  #-}

-- ConnAckProperties -----------------------------------------------------------

-- | The properties allowed in a CONNACK packet (v5 §3.2.2.3, Table 2-4).
data ConnAckProperties = ConnAckProperties
  { propSessionExpiryInterval :: Maybe SessionExpiryInterval
    -- ^ 0x11, Four Byte Integer. 'Nothing' is the absence of the property:
    -- the Session Expiry Interval sent in CONNECT stands.
    --
    -- Default: 'Nothing'.
  , propAssignedClientIdentifier :: ClientId
    -- ^ 0x12, UTF-8 string. 'emptyClientId' is the same as the property being
    -- absent.
    --
    -- Default: 'emptyClientId'.
  , propServerKeepAlive :: Maybe KeepAlive
    -- ^ 0x13, Two Byte Integer. 'Nothing' is the absence of the property:
    -- the Keep Alive the client sent in CONNECT stands.
    --
    -- Default: 'Nothing'.
  , propAuthenticationMethod :: Text
    -- ^ 0x15, UTF-8 string. An empty 'propAuthenticationMethod' (i.e. the bytes
    -- @15 00 00@ or the absence of a value) is interpreted as the absence of
    -- a 'propAuthenticationMethod' property.
    --
    -- Default: @Text.empty@.
  , propAuthenticationData :: ByteString
    -- ^ 0x16, Binary Data. An empty 'propAuthenticationData' (i.e. the bytes
    -- @16 00 00@ per the MQTT 5.0 specification) is interpreted as the absence
    -- of a 'propAuthenticationData' property.
    --
    -- Default: @ByteString.empty@.
  , propResponseInformation :: Text
    -- ^ 0x1A, UTF-8 string. An empty 'propResponseInformation' (i.e. the bytes
    -- @1A 00 00@ per the MQTT 5.0 specification) is interpreted as the absence
    -- of a 'propResponseInformation' property.
    --
    -- Default: @Text.empty@.
  , propServerReference :: Text
    -- ^ 0x1C, UTF-8 string. An empty 'propServerReference' (i.e. the bytes
    -- @1C 00 00@ per the MQTT 5.0 specification) is interpreted as the absence
    -- of a 'propServerReference' property.
    --
    -- Default: @Text.empty@.
  , propReasonString :: ReasonString
    -- ^ 0x1F, UTF-8 string. @ReasonString (Just Text.empty)@ is an empty Reason
    -- String, distinct from the absence of a 'propReasonString' property.
    --
    -- Default: @ReasonString Nothing@.
  , propReceiveMaximum :: ReceiveMaximum
    -- ^ 0x21, Two Byte Integer
    --
    -- Default: @65_535@.
  , propTopicAliasMaximum :: TopicAliasMaximum
    -- ^ 0x22, Two Byte Integer
    --
    -- Default: 'NoTopicAliasMaximum', so no Topic Aliases.
  , propMaximumQoS :: QoS
    -- ^ 0x24, Byte; the QoS levels the server accepts
    --
    -- Default: @ExactlyOnce@.
  , propRetainAvailable :: Bool
    -- ^ 0x25, Byte
    --
    -- Default: 'True', retained messages are supported.
  , propUserProperties :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
    --
    -- Default: the empty list, @[]@.
  , propMaximumPacketSize :: PacketSize
    -- ^ 0x27, Four Byte Integer
    --
    -- Default: @PacketSizeUnspecified@, no limit beyond the protocol's own.
  , propWildcardSubscriptionAvailable :: Bool
    -- ^ 0x28, Byte
    --
    -- Default: 'True', Wildcard Subscriptions are supported.
  , propSubscriptionIdentifierAvailable :: Bool
    -- ^ 0x29, Byte
    --
    -- Default: 'True', Subscription Identifiers are supported.
  , propSharedSubscriptionAvailable :: Bool
    -- ^ 0x2A, Byte
    --
    -- Default: 'True', Shared Subscriptions are supported.
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Show)
  deriving anyclass (NFData)

-- | Implemented via 'defaultConnAckProperties'
--
-- @since 1.0.0
instance Default ConnAckProperties where
  def = defaultConnAckProperties

-- ConnAckProperties - Basic Operations ----------------------------------------

defaultConnAckProperties :: ConnAckProperties
defaultConnAckProperties =
  ConnAckProperties
    { propSessionExpiryInterval = def
    , propAssignedClientIdentifier = def
    , propServerKeepAlive = def
    , propAuthenticationMethod = Text.empty
    , propAuthenticationData = ByteString.empty
    , propResponseInformation = Text.empty
    , propServerReference = Text.empty
    , propReasonString = def
    , propReceiveMaximum = def
    , propTopicAliasMaximum = def
    , propMaximumQoS = ExactlyOnce
    , propRetainAvailable = True
    , propUserProperties = []
    , propMaximumPacketSize = def
    , propWildcardSubscriptionAvailable = True
    , propSubscriptionIdentifierAvailable = True
    , propSharedSubscriptionAvailable = True
    }