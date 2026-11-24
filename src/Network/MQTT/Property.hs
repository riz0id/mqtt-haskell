-- | MQTT 5.0 properties (v5 §2.2.2.2, Table 2-4), one field per identifier.
--
-- Properties that may appear once are 'Maybe'. Properties that may repeat are
-- lists. MQTT 3.1.1 has no properties, so every field stays empty for it.
module Network.MQTT.Property
  ( -- * Properties
    Properties (..)
  )
where

import Data.ByteString (ByteString)
import Data.Text (Text)
import Data.Word (Word16, Word32, Word8)

-- Properties ------------------------------------------------------------------

data Properties = Properties
  { propPayloadFormatIndicator :: Maybe Word8
    -- ^ 0x01, Byte
  , propMessageExpiryInterval :: Maybe Word32
    -- ^ 0x02, Four Byte Integer
  , propContentType :: Maybe Text
    -- ^ 0x03, UTF-8 string
  , propResponseTopic :: Maybe Text
    -- ^ 0x08, UTF-8 string
  , propCorrelationData :: Maybe ByteString
    -- ^ 0x09, Binary Data
  , propSubscriptionIdentifiers :: [Word32]
    -- ^ 0x0B, Variable Byte Integer; repeatable
  , propSessionExpiryInterval :: Maybe Word32
    -- ^ 0x11, Four Byte Integer
  , propAssignedClientIdentifier :: Maybe Text
    -- ^ 0x12, UTF-8 string
  , propServerKeepAlive :: Maybe Word16
    -- ^ 0x13, Two Byte Integer
  , propAuthenticationMethod :: Maybe Text
    -- ^ 0x15, UTF-8 string
  , propAuthenticationData :: Maybe ByteString
    -- ^ 0x16, Binary Data
  , propRequestProblemInformation :: Maybe Word8
    -- ^ 0x17, Byte
  , propWillDelayInterval :: Maybe Word32
    -- ^ 0x18, Four Byte Integer
  , propRequestResponseInformation :: Maybe Word8
    -- ^ 0x19, Byte
  , propResponseInformation :: Maybe Text
    -- ^ 0x1A, UTF-8 string
  , propServerReference :: Maybe Text
    -- ^ 0x1C, UTF-8 string
  , propReasonString :: Maybe Text
    -- ^ 0x1F, UTF-8 string
  , propReceiveMaximum :: Maybe Word16
    -- ^ 0x21, Two Byte Integer
  , propTopicAliasMaximum :: Maybe Word16
    -- ^ 0x22, Two Byte Integer
  , propTopicAlias :: Maybe Word16
    -- ^ 0x23, Two Byte Integer
  , propMaximumQoS :: Maybe Word8
    -- ^ 0x24, Byte
  , propRetainAvailable :: Maybe Word8
    -- ^ 0x25, Byte
  , propUserProperties :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
  , propMaximumPacketSize :: Maybe Word32
    -- ^ 0x27, Four Byte Integer
  , propWildcardSubscriptionAvailable :: Maybe Word8
    -- ^ 0x28, Byte
  , propSubscriptionIdentifierAvailable :: Maybe Word8
    -- ^ 0x29, Byte
  , propSharedSubscriptionAvailable :: Maybe Word8
    -- ^ 0x2A, Byte
  }
  deriving stock (Eq, Show)
