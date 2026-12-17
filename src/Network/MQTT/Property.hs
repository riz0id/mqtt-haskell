{-# LANGUAGE CPP               #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE PatternSynonyms   #-}

#include "MachDeps.h"

module Network.MQTT.Property
  ( -- * PropertyIdentifier
    PropertyIdentifier (..),
    -- ** Basic Operations
    propertyIdentifierToWord8,
    word8ToPropertyIdentifier,
    -- ** Query
    propertyName,
    -- * PacketSize
    PacketSize (PacketSizeUnspecified, ..),
    -- ** Basic Operations
    packetSizeToWord32,
    word32ToPacketSize,
    integralToPacketSize,
    -- * SessionExpiryInterval
    SessionExpiryInterval (SessionEndsOnClose, SessionNeverExpires, ..),
    -- ** Basic Operations
    defaultSessionExpiryInterval,
    -- * WillDelayInterval
    WillDelayInterval (..),
    -- * KeepAlive
    KeepAlive (KeepAliveDisabled, ..),
    -- * MessageExpiryInterval
    MessageExpiryInterval (..),
    -- ** Basic Operations
    getMessageExpiryInterval,
    integralToMessageExpiryInterval,
    -- * TopicAlias
    TopicAlias (NoTopicAlias, ..),
    -- * TopicAliasMaximum
    TopicAliasMaximum (NoTopicAliasMaximum, ..),
    -- * ReceiveMaximum
    ReceiveMaximum (..),
    -- ** Basic Operations
    mkReceiveMaximum,
    integralToReceiveMaximum,
    -- * ReasonString
    ReasonString (NoReasonString, ..),
    -- ** Basic Operations
    textToReasonString,
    -- * SubscriptionIdentifier
    SubscriptionIdentifier (NoSubscriptionIdentifier, ..),
    -- ** Basic Operations
    mkSubscriptionIdentifier,
    integralToSubscriptionIdentifier,
    -- * Authentication
    Authentication (..),
    -- ** Basic Operations
    defaultAuthentication,
    -- * JSON
    omitDefault,
    encodeBase64Text,
    decodeBase64Text,
  )
where

import Control.Applicative (Alternative (..))

import Control.DeepSeq (NFData)
import Data.Aeson.Key (Key)
import Data.Aeson.Types (FromJSON (..), Pair, Parser, ToJSON (..), Value (Null),
                         object, withObject, withScientific, withText, (.!=),
                         (.:?), (.=))
import Data.Bits (Bits, toIntegralSized)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.ByteString.Base64 qualified as Base64
import Data.Coerce (coerce)
import Data.Data (Data)
import Data.Default (Default (..))
import Data.Hashable (Hashable)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe)
import Data.Scientific (toBoundedInteger)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Encoding (decodeLatin1, encodeUtf8)
import Data.Text.Foreign (lengthWord8)
import Data.Word (Word16, Word32, Word8)
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)

-- Enum helpers ----------------------------------------------------------------

enumFromBounded :: (Enum a, Bounded a) => a -> [a]
enumFromBounded x = enumFromTo x maxBound

enumFromThenBounded :: (Enum a, Bounded a) => a -> a -> [a]
enumFromThenBounded x y = enumFromThenTo x y (if fromEnum y >= fromEnum x then maxBound else minBound)

word32Limit :: Integer
word32Limit = 0x100000000

-- PropertyIdentifier ----------------------------------------------------------

-- | The properties of MQTT 5.0 (v5 §2.2.2.2, Table 2-4).
data PropertyIdentifier
  = PropPayloadFormatIndicator
  | PropMessageExpiryInterval
  | PropContentType
  | PropResponseTopic
  | PropCorrelationData
  | PropSubscriptionIdentifier
  | PropSessionExpiryInterval
  | PropAssignedClientIdentifier
  | PropServerKeepAlive
  | PropAuthenticationMethod
  | PropAuthenticationData
  | PropRequestProblemInformation
  | PropWillDelayInterval
  | PropRequestResponseInformation
  | PropResponseInformation
  | PropServerReference
  | PropReasonString
  | PropReceiveMaximum
  | PropTopicAliasMaximum
  | PropTopicAlias
  | PropMaximumQoS
  | PropRetainAvailable
  | PropUserProperty
  | PropMaximumPacketSize
  | PropWildcardSubscriptionAvailable
  | PropSubscriptionIdentifierAvailable
  | PropSharedSubscriptionAvailable
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable PropertyIdentifier

-- | @since 1.0.0
instance ToJSON PropertyIdentifier where
  toJSON = toJSON . propertyName

-- | @since 1.0.0
instance FromJSON PropertyIdentifier where
  parseJSON = withText "PropertyIdentifier" \name ->
    maybe (fail ("unknown property: " <> Text.unpack name)) pure
      (Map.lookup name (Map.fromList [(propertyName property, property) | property <- [minBound .. maxBound]]))


-- PropertyIdentifier - Basic Operations ---------------------------------------

-- | The identifier of a property as its value on the wire.
--
-- @since 1.0.0
propertyIdentifierToWord8 :: PropertyIdentifier -> Word8
propertyIdentifierToWord8 property =
  case property of
    PropPayloadFormatIndicator          -> 0x01
    PropMessageExpiryInterval           -> 0x02
    PropContentType                     -> 0x03
    PropResponseTopic                   -> 0x08
    PropCorrelationData                 -> 0x09
    PropSubscriptionIdentifier          -> 0x0B
    PropSessionExpiryInterval           -> 0x11
    PropAssignedClientIdentifier        -> 0x12
    PropServerKeepAlive                 -> 0x13
    PropAuthenticationMethod            -> 0x15
    PropAuthenticationData              -> 0x16
    PropRequestProblemInformation       -> 0x17
    PropWillDelayInterval               -> 0x18
    PropRequestResponseInformation      -> 0x19
    PropResponseInformation             -> 0x1A
    PropServerReference                 -> 0x1C
    PropReasonString                    -> 0x1F
    PropReceiveMaximum                  -> 0x21
    PropTopicAliasMaximum               -> 0x22
    PropTopicAlias                      -> 0x23
    PropMaximumQoS                      -> 0x24
    PropRetainAvailable                 -> 0x25
    PropUserProperty                    -> 0x26
    PropMaximumPacketSize               -> 0x27
    PropWildcardSubscriptionAvailable   -> 0x28
    PropSubscriptionIdentifierAvailable -> 0x29
    PropSharedSubscriptionAvailable     -> 0x2A

-- | The property with this identifier on the wire. There is none for a value
-- that Table 2-4 does not list.
--
-- @since 1.0.0
word8ToPropertyIdentifier :: Alternative m => Word8 -> m PropertyIdentifier
word8ToPropertyIdentifier 0x01 = pure PropPayloadFormatIndicator
word8ToPropertyIdentifier 0x02 = pure PropMessageExpiryInterval
word8ToPropertyIdentifier 0x03 = pure PropContentType
word8ToPropertyIdentifier 0x08 = pure PropResponseTopic
word8ToPropertyIdentifier 0x09 = pure PropCorrelationData
word8ToPropertyIdentifier 0x0B = pure PropSubscriptionIdentifier
word8ToPropertyIdentifier 0x11 = pure PropSessionExpiryInterval
word8ToPropertyIdentifier 0x12 = pure PropAssignedClientIdentifier
word8ToPropertyIdentifier 0x13 = pure PropServerKeepAlive
word8ToPropertyIdentifier 0x15 = pure PropAuthenticationMethod
word8ToPropertyIdentifier 0x16 = pure PropAuthenticationData
word8ToPropertyIdentifier 0x17 = pure PropRequestProblemInformation
word8ToPropertyIdentifier 0x18 = pure PropWillDelayInterval
word8ToPropertyIdentifier 0x19 = pure PropRequestResponseInformation
word8ToPropertyIdentifier 0x1A = pure PropResponseInformation
word8ToPropertyIdentifier 0x1C = pure PropServerReference
word8ToPropertyIdentifier 0x1F = pure PropReasonString
word8ToPropertyIdentifier 0x21 = pure PropReceiveMaximum
word8ToPropertyIdentifier 0x22 = pure PropTopicAliasMaximum
word8ToPropertyIdentifier 0x23 = pure PropTopicAlias
word8ToPropertyIdentifier 0x24 = pure PropMaximumQoS
word8ToPropertyIdentifier 0x25 = pure PropRetainAvailable
word8ToPropertyIdentifier 0x26 = pure PropUserProperty
word8ToPropertyIdentifier 0x27 = pure PropMaximumPacketSize
word8ToPropertyIdentifier 0x28 = pure PropWildcardSubscriptionAvailable
word8ToPropertyIdentifier 0x29 = pure PropSubscriptionIdentifierAvailable
word8ToPropertyIdentifier 0x2A = pure PropSharedSubscriptionAvailable
word8ToPropertyIdentifier _    = empty
{-# INLINE word8ToPropertyIdentifier #-}

-- PropertyIdentifier - Query --------------------------------------------------

-- | The name of a property, as Table 2-4 gives it.
propertyName :: PropertyIdentifier -> Text
propertyName PropPayloadFormatIndicator          = "Payload Format Indicator"
propertyName PropMessageExpiryInterval           = "Message Expiry Interval"
propertyName PropContentType                     = "Content Type"
propertyName PropResponseTopic                   = "Response Topic"
propertyName PropCorrelationData                 = "Correlation Data"
propertyName PropSubscriptionIdentifier          = "Subscription Identifier"
propertyName PropSessionExpiryInterval           = "Session Expiry Interval"
propertyName PropAssignedClientIdentifier        = "Assigned Client Identifier"
propertyName PropServerKeepAlive                 = "Server Keep Alive"
propertyName PropAuthenticationMethod            = "Authentication Method"
propertyName PropAuthenticationData              = "Authentication Data"
propertyName PropRequestProblemInformation       = "Request Problem Information"
propertyName PropWillDelayInterval               = "Will Delay Interval"
propertyName PropRequestResponseInformation      = "Request Response Information"
propertyName PropResponseInformation             = "Response Information"
propertyName PropServerReference                 = "Server Reference"
propertyName PropReasonString                    = "Reason String"
propertyName PropReceiveMaximum                  = "Receive Maximum"
propertyName PropTopicAliasMaximum               = "Topic Alias Maximum"
propertyName PropTopicAlias                      = "Topic Alias"
propertyName PropMaximumQoS                      = "Maximum QoS"
propertyName PropRetainAvailable                 = "Retain Available"
propertyName PropUserProperty                    = "User Property"
propertyName PropMaximumPacketSize               = "Maximum Packet Size"
propertyName PropWildcardSubscriptionAvailable   = "Wildcard Subscription Available"
propertyName PropSubscriptionIdentifierAvailable = "Subscription Identifier Available"
propertyName PropSharedSubscriptionAvailable     = "Shared Subscription Available"

-- PacketSize ------------------------------------------------------------------

newtype PacketSize = PacketSize
  { getPacketSize :: Word32 }
  deriving newtype (Bits, Eq, FromJSON, Hashable, Read, ToJSON)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Bounded PacketSize where
  minBound = PacketSize { getPacketSize = 1 }

  maxBound = PacketSizeUnspecified

-- | Implemented via 'PacketSizeUnspecified'.
--
-- @since 1.0.0
instance Default PacketSize where
  def = PacketSizeUnspecified

-- | 'PacketSizeUnspecified' comes last, as in 'Ord'.
--
-- @since 1.0.0
instance Enum PacketSize where
#if WORD_SIZE_IN_BITS < 64
  fromEnum PacketSizeUnspecified = error "fromEnum: 'PacketSizeUnspecified' out of 'Int' range"
  fromEnum (PacketSize n)
    | toInteger n <= toInteger (maxBound :: Int) = fromIntegral n
    | otherwise = error "fromEnum: 'PacketSize' out of 'Int' range"
#else
  fromEnum PacketSizeUnspecified = fromInteger word32Limit
  fromEnum (PacketSize n) = fromIntegral n
#endif

  toEnum n
    | toInteger n == word32Limit = PacketSizeUnspecified
    | 1 <= n = fromMaybe invalid (integralToPacketSize n)
    | otherwise = invalid
    where
      invalid :: PacketSize
      invalid = error "toEnum: not a 'PacketSize'"

  enumFrom = enumFromBounded

  enumFromThen = enumFromThenBounded

-- | @since 1.0.0
instance Ord PacketSize where
  compare (PacketSize a) (PacketSize b) = compare (a - 1) (b - 1)

  PacketSize a < PacketSize b = a - 1 < b - 1

  PacketSize a <= PacketSize b = a - 1 <= b - 1

  PacketSize a > PacketSize b = a - 1 > b - 1

  PacketSize a >= PacketSize b = a - 1 >= b - 1

-- | @since 1.0.0
instance Show PacketSize where
  showsPrec _ PacketSizeUnspecified = showString "PacketSizeUnspecified"
  showsPrec p (PacketSize n)        = showsConstructor "PacketSize" p n

pattern PacketSizeUnspecified :: PacketSize
pattern PacketSizeUnspecified = PacketSize { getPacketSize = 0 }

-- PacketSize - Basic Operations -----------------------------------------------

-- | Convert 'PacketSize' to a 'Word32' that is the size of the packet in bytes,
-- or 'Nothing' if the given 'PacketSize' is unspecified.
--
-- @since 1.0.0
packetSizeToWord32 :: Alternative m => PacketSize -> m Word32
packetSizeToWord32 (PacketSize 0) = empty
packetSizeToWord32 (PacketSize n) = pure n
{-# INLINE packetSizeToWord32 #-}

-- | Convert a 'Word32' to a 'PacketSize'. The inverse of 'packetSizeToWord32'.
--
-- @since 1.0.0
word32ToPacketSize :: Word32 -> PacketSize
word32ToPacketSize = coerce

-- | Convert some @('Integral' a)@ to a 'PacketSize'.
--
-- @since 1.0.0
integralToPacketSize :: (Alternative m, Bits a, Integral a) => a -> m PacketSize
integralToPacketSize = maybe empty (pure . word32ToPacketSize) . toIntegralSized
{-# INLINE integralToPacketSize #-}

-- SessionExpiryInterval -------------------------------------------------------

newtype SessionExpiryInterval = SessionExpiryInterval
  { getSessionExpiryInterval :: Word32 }
  deriving newtype (Bounded, Enum, Eq, FromJSON, Hashable, Ord, Read, ToJSON)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | Implemented via 'SessionEndsOnClose'.
--
-- @since 1.0.0
instance Default SessionExpiryInterval where
  def = defaultSessionExpiryInterval

-- | @since 1.0.0
instance Show SessionExpiryInterval where
  showsPrec _ SessionEndsOnClose = showString "SessionEndsOnClose"
  showsPrec _ SessionNeverExpires = showString "SessionNeverExpires"
  showsPrec p (SessionExpiryInterval n) = showsConstructor "SessionExpiryInterval" p n

pattern SessionEndsOnClose :: SessionExpiryInterval
pattern SessionEndsOnClose = SessionExpiryInterval { getSessionExpiryInterval = 0 }

pattern SessionNeverExpires :: SessionExpiryInterval
pattern SessionNeverExpires = SessionExpiryInterval { getSessionExpiryInterval = 0xFFFFFFFF }

{-# COMPLETE SessionEndsOnClose, SessionNeverExpires, SessionExpiryInterval #-}

-- SessionExpiryInterval - Basic Operations ------------------------------------

-- | @since 1.0.0
defaultSessionExpiryInterval :: SessionExpiryInterval
defaultSessionExpiryInterval = SessionEndsOnClose

-- WillDelayInterval -----------------------------------------------------------

-- | The Will Delay Interval property (v5 §3.1.3.2): how many seconds the server
-- waits after the connection closes before publishing the Will Message.
--
-- @since 1.0.0
newtype WillDelayInterval = WillDelayInterval
  { getWillDelayInterval :: Word32 }
  deriving newtype (Bounded, Enum, Eq, FromJSON, Hashable, Ord, Read, ToJSON)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | Implemented via @'WillDelayInterval' 0@, which publishes at once.
--
-- @since 1.0.0
instance Default WillDelayInterval where
  def = WillDelayInterval 0

-- | @since 1.0.0
instance Show WillDelayInterval where
  showsPrec p (WillDelayInterval n) = showsConstructor "WillDelayInterval" p n

-- KeepAlive -------------------------------------------------------------------

newtype KeepAlive = KeepAlive
  { getKeepAlive :: Word16 }
  deriving newtype (Bounded, Enum, Eq, FromJSON, Hashable, Ord, Read, ToJSON)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | Implemented via 'KeepAliveDisabled'.
--
-- @since 1.0.0
instance Default KeepAlive where
  def = KeepAliveDisabled

-- | @since 1.0.0
instance Show KeepAlive where
  showsPrec _ KeepAliveDisabled = showString "KeepAliveDisabled"
  showsPrec p (KeepAlive n)     = showsConstructor "KeepAlive" p n

pattern KeepAliveDisabled :: KeepAlive
pattern KeepAliveDisabled = KeepAlive { getKeepAlive = 0 }

{-# COMPLETE KeepAliveDisabled, KeepAlive #-}

-- MessageExpiryInterval -------------------------------------------------------

-- | The Message Expiry Interval property (MQTT 5.0 §3.3.2.3.3): how long, in
-- seconds, an Application Message may wait before it is discarded. When the
-- property is absent the message does not expire, which is represented by
-- 'NoMessageExpiryInterval'.
--
-- Ordering puts every finite interval before 'NoMessageExpiryInterval', so
-- the value that never expires compares greatest.
--
-- @since 1.0.0
data MessageExpiryInterval
  = MessageExpiryInterval {-# UNPACK #-} !Word32
    -- ^ A finite interval in seconds, encoded on the wire as a four-byte integer.
  | NoMessageExpiryInterval
    -- ^ The message never expires; the property is absent on the wire.
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | The smallest interval, zero seconds, which expires the message at once.
--
-- @since 1.0.0
instance Bounded MessageExpiryInterval where
  minBound = MessageExpiryInterval 0

  maxBound = NoMessageExpiryInterval

-- | Implemented via 'NoMessageExpiryInterval'.
--
-- @since 1.0.0
instance Default MessageExpiryInterval where
  def = NoMessageExpiryInterval

-- | Ordered by the interval, with 'NoMessageExpiryInterval' last.
--
-- @since 1.0.0
instance Enum MessageExpiryInterval where
#if WORD_SIZE_IN_BITS < 64
  fromEnum NoMessageExpiryInterval = error "fromEnum: 'NoMessageExpiryInterval' out of 'Int' range"
  fromEnum (MessageExpiryInterval n)
    | toInteger n <= toInteger (maxBound :: Int) = fromIntegral n
    | otherwise = error "fromEnum: 'MessageExpiryInterval' out of 'Int' range"
#else
  fromEnum NoMessageExpiryInterval = fromInteger word32Limit
  fromEnum (MessageExpiryInterval n) = fromIntegral n
#endif

  toEnum n
    | toInteger n == word32Limit = NoMessageExpiryInterval
    | otherwise = fromMaybe (error "toEnum: not a 'MessageExpiryInterval'") (integralToMessageExpiryInterval n)

  enumFrom = enumFromBounded

  enumFromThen = enumFromThenBounded

-- | @since 1.0.0
instance Hashable MessageExpiryInterval

-- | 'NoMessageExpiryInterval' is @null@.
--
-- @since 1.0.0
instance ToJSON MessageExpiryInterval where
  toJSON = toJSON . getMessageExpiryInterval @Maybe

-- | @since 1.0.0
instance FromJSON MessageExpiryInterval where
  parseJSON Null = pure NoMessageExpiryInterval
  parseJSON v = withScientific "MessageExpiryInterval" (maybe (fail "MessageExpiryInterval: out of range") (pure . MessageExpiryInterval) . toBoundedInteger) v

-- MessageExpiryInterval - Basic Operations ------------------------------------

-- | The interval in seconds, or 'empty' for 'NoMessageExpiryInterval'.
--
-- @since 1.0.0
getMessageExpiryInterval :: Alternative m => MessageExpiryInterval -> m Word32
getMessageExpiryInterval (MessageExpiryInterval n) = pure n
getMessageExpiryInterval NoMessageExpiryInterval   = empty

-- | Convert any 'Integral' value that fits in a 'Word32' to a 'MessageExpiryInterval'.
--
-- @since 1.0.0
integralToMessageExpiryInterval :: (Alternative m, Bits a, Integral a) => a -> m MessageExpiryInterval
integralToMessageExpiryInterval = maybe empty (pure . MessageExpiryInterval) . toIntegralSized
{-# INLINE integralToMessageExpiryInterval #-}

-- TopicAlias------------------------------------------------------------------

newtype TopicAlias = TopicAlias
  { getTopicAlias :: Word16 }
  deriving newtype (Enum, Eq, Hashable, Ord, Read, ToJSON)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Bounded TopicAlias where
  minBound = TopicAlias { getTopicAlias = 1 }

  maxBound = TopicAlias { getTopicAlias = 65_535 }

-- | No Topic Alias. Never encoded or decoded: the encoder omits it, and the
-- decoder rejects a wire value of 0. Outside the range of 'Bounded'.
--
-- @since 1.0.0
pattern NoTopicAlias :: TopicAlias
pattern NoTopicAlias = TopicAlias { getTopicAlias = 0 }

{-# COMPLETE NoTopicAlias, TopicAlias #-}

-- | Implemented via 'NoTopicAlias'.
--
-- @since 1.0.0
instance Default TopicAlias where
  def = NoTopicAlias

-- | @since 1.0.0
instance Show TopicAlias where
  showsPrec _ NoTopicAlias   = showString "NoTopicAlias"
  showsPrec p (TopicAlias n) = showsConstructor "TopicAlias" p n

-- | @since 1.0.0
instance FromJSON TopicAlias where
  parseJSON = withScientific "TopicAlias" \n -> do
    w <- maybe (fail "TopicAlias: out of range") pure (toBoundedInteger n)
    if w == 0
      then fail "TopicAlias: 0 is not a Topic Alias"
      else pure TopicAlias { getTopicAlias = w }

-- TopicAliasMaximum -----------------------------------------------------------

-- | The Topic Alias Maximum property (v5 §3.1.2.11.5): the highest Topic Alias
-- value the sender will accept. Zero means no Topic Aliases.
--
-- Unlike 'TopicAlias', zero is a valid value here, so it is not a
-- protocol error.
--
-- @since 1.0.0
newtype TopicAliasMaximum = TopicAliasMaximum
  { getTopicAliasMaximum :: Word16 }
  deriving newtype (Bounded, Enum, Eq, FromJSON, Hashable, Ord, Read, ToJSON)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | No Topic Aliases.
--
-- @since 1.0.0
pattern NoTopicAliasMaximum :: TopicAliasMaximum
pattern NoTopicAliasMaximum = TopicAliasMaximum { getTopicAliasMaximum = 0 }

{-# COMPLETE NoTopicAliasMaximum, TopicAliasMaximum #-}

-- | Implemented via 'NoTopicAliasMaximum'.
--
-- @since 1.0.0
instance Default TopicAliasMaximum where
  def = NoTopicAliasMaximum

-- | @since 1.0.0
instance Show TopicAliasMaximum where
  showsPrec _ NoTopicAliasMaximum   = showString "NoTopicAliasMaximum"
  showsPrec p (TopicAliasMaximum n) = showsConstructor "TopicAliasMaximum" p n

-- ReceiveMaximum --------------------------------------------------------------

newtype ReceiveMaximum = ReceiveMaximum
  { getReceiveMaximum :: Word16 }
  deriving newtype (Eq, Hashable, Ord, Read, ToJSON)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Bounded ReceiveMaximum where
  minBound = ReceiveMaximum { getReceiveMaximum = 1 }

  maxBound = ReceiveMaximum { getReceiveMaximum = 65_535 }

-- | Implemented via 'maxBound'.
--
-- @since 1.0.0
instance Default ReceiveMaximum where
  def = ReceiveMaximum { getReceiveMaximum = 65_535 }

-- | @since 1.0.0
instance Enum ReceiveMaximum where
  fromEnum = fromIntegral . getReceiveMaximum

  toEnum = fromMaybe (error "toEnum: not a 'ReceiveMaximum'") . integralToReceiveMaximum

  enumFrom = enumFromBounded

  enumFromThen = enumFromThenBounded

-- | @since 1.0.0
instance Show ReceiveMaximum where
  showsPrec p (ReceiveMaximum n) = showsConstructor "ReceiveMaximum" p n

-- | @since 1.0.0
instance FromJSON ReceiveMaximum where
  parseJSON = withScientific "ReceiveMaximum" \n ->
    maybe (fail "ReceiveMaximum: 0 is not a Receive Maximum") pure (toBoundedInteger n >>= mkReceiveMaximum)

-- ReceiveMaximum - Basic Operations -------------------------------------------

-- |  Convert an @('Integral' a)@ in to a 'ReceiveMaximum' if within
--
-- @
-- ('minBound', 'maxBound') :: ('ReceiveMaximum', 'ReceiveMaximum')
-- @
--
-- Otherwise, return 'empty'.
--
-- @since 1.0.0
integralToReceiveMaximum :: (Alternative m, Bits a, Integral a) => a -> m ReceiveMaximum
integralToReceiveMaximum = maybe empty mkReceiveMaximum . toIntegralSized
{-# INLINE integralToReceiveMaximum #-}

-- |  Convert a @(x :: 'Word16')@ in to a 'ReceiveMaximum' if @x > 0@, otherwise
-- return 'empty'.
--
-- @since 1.0.0
mkReceiveMaximum :: Alternative m => Word16 -> m ReceiveMaximum
mkReceiveMaximum 0 = empty
mkReceiveMaximum n = pure ReceiveMaximum { getReceiveMaximum = n }
{-# INLINE mkReceiveMaximum #-}

-- ReasonString ----------------------------------------------------------------

newtype ReasonString = ReasonString
  { getReasonString :: Maybe Text }
  deriving newtype (Eq, Hashable, Monoid, Ord, Read, Semigroup, ToJSON)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | No Reason String. The property is absent on the wire.
--
-- @since 1.0.0
pattern NoReasonString :: ReasonString
pattern NoReasonString = ReasonString { getReasonString = Nothing }

{-# COMPLETE NoReasonString, ReasonString #-}

-- | @since 1.0.0
instance Show ReasonString where
  showsPrec _ NoReasonString   = showString "NoReasonString"
  showsPrec p (ReasonString n) = showsConstructor "ReasonString" p n

-- | @since 1.0.0
instance FromJSON ReasonString where
  parseJSON Null = pure NoReasonString
  parseJSON v = withText "ReasonString" (maybe (fail "ReasonString: longer than 65,535 bytes") pure . textToReasonString) v

-- | Implemented via 'NoReasonString'.
--
-- @since 1.0.0
instance Default ReasonString where
  def = NoReasonString

-- ReasonString - Basic Operations ---------------------------------------------

-- | Construct a 'ReasonString' from 'Text'. The UTF-8 encoding must fit in
-- 65,535 bytes, the largest UTF-8 Encoded String, so longer text is rejected.
--
-- @since 1.0.0
textToReasonString :: Alternative m => Text -> m ReasonString
textToReasonString txt
  | lengthWord8 txt > 65_535 = empty
  | otherwise = pure ReasonString { getReasonString = Just txt }
{-# INLINE textToReasonString #-}

-- SubscriptionIdentifier ------------------------------------------------------

newtype SubscriptionIdentifier = SubscriptionIdentifier
  { getSubscriptionIdentifier :: Word32 }
  deriving newtype (Eq, Hashable, Ord, Read, ToJSON)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Bounded SubscriptionIdentifier where
  minBound = SubscriptionIdentifier { getSubscriptionIdentifier = 1 }

  maxBound = SubscriptionIdentifier { getSubscriptionIdentifier = 268_435_455 }

-- | @since 1.0.0
instance Enum SubscriptionIdentifier where
  fromEnum = fromIntegral . getSubscriptionIdentifier

  toEnum = fromMaybe (error "toEnum: not a 'SubscriptionIdentifier'") . integralToSubscriptionIdentifier

  enumFrom = enumFromBounded

  enumFromThen = enumFromThenBounded

-- | No Subscription Identifier. Never encoded or decoded: the encoder omits it.
-- Outside the range of 'Bounded'.
--
-- @since 1.0.0
pattern NoSubscriptionIdentifier :: SubscriptionIdentifier
pattern NoSubscriptionIdentifier = SubscriptionIdentifier { getSubscriptionIdentifier = 0 }

{-# COMPLETE NoSubscriptionIdentifier, SubscriptionIdentifier #-}

-- | Implemented via 'NoSubscriptionIdentifier'.
--
-- @since 1.0.0
instance Default SubscriptionIdentifier where
  def = NoSubscriptionIdentifier

-- | @since 1.0.0
instance Show SubscriptionIdentifier where
  showsPrec _ NoSubscriptionIdentifier = showString "NoSubscriptionIdentifier"
  showsPrec p (SubscriptionIdentifier n) = showsConstructor "SubscriptionIdentifier" p n

-- | @since 1.0.0
instance FromJSON SubscriptionIdentifier where
  parseJSON = withScientific "SubscriptionIdentifier" \n ->
    maybe (fail "SubscriptionIdentifier: out of range") pure (toBoundedInteger n >>= mkSubscriptionIdentifier)

-- SubscriptionIdentifier - Basic Operations -----------------------------------

-- | @since 1.0.0
integralToSubscriptionIdentifier :: (Alternative m, Bits a, Integral a) => a -> m SubscriptionIdentifier
integralToSubscriptionIdentifier = maybe empty mkSubscriptionIdentifier . toIntegralSized
{-# INLINE integralToSubscriptionIdentifier #-}

-- | @since 1.0.0
mkSubscriptionIdentifier :: Alternative m => Word32 -> m SubscriptionIdentifier
mkSubscriptionIdentifier n
  | getSubscriptionIdentifier maxBound < n || n < getSubscriptionIdentifier minBound = empty
  | otherwise = pure SubscriptionIdentifier { getSubscriptionIdentifier = n }
{-# INLINE mkSubscriptionIdentifier #-}

-- Authentication --------------------------------------------------------------

-- | The Authentication Method and Authentication Data properties (v5
-- §3.1.2.11.9, §3.1.2.11.10), which a CONNECT, CONNACK or AUTH packet carries
-- together. It is a Protocol Error to include Authentication Data if there is
-- no Authentication Method.
--
-- @since 1.0.0
data Authentication = Authentication
  { propAuthenticationData   :: !ByteString
    -- ^ 0x16, Binary Data. An empty 'propAuthenticationData' (i.e. the bytes
    -- @16 00 00@ per the MQTT 5.0 specification) is interpreted as the absence
    -- of a 'propAuthenticationData' property.
    --
    -- Default: @ByteString.empty@.
  , propAuthenticationMethod :: !Text
    -- ^ 0x15, UTF-8 string. An empty 'propAuthenticationMethod' (i.e. the bytes
    -- @15 00 00@ or the absence of a value) is interpreted as the absence of
    -- a 'propAuthenticationMethod' property.
    --
    -- Default: @Text.empty@.
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | Implemented via an empty method and empty data, so neither property is on
-- the wire.
--
-- @since 1.0.0
instance Default Authentication where
  def = defaultAuthentication

-- Authentication - Basic Operations -------------------------------------------

defaultAuthentication :: Authentication
defaultAuthentication =
  Authentication
    { propAuthenticationData = ByteString.empty
    , propAuthenticationMethod = Text.empty
    }

-- | @since 1.0.0
instance Hashable Authentication

-- | @since 1.0.0
instance ToJSON Authentication where
  toJSON auth =
    object
      ( omitDefault "propAuthenticationData" Text.empty (encodeBase64Text (propAuthenticationData auth))
          <> omitDefault "propAuthenticationMethod" Text.empty (propAuthenticationMethod auth)
      )

-- | @since 1.0.0
instance FromJSON Authentication where
  parseJSON = withObject "Authentication" \obj -> do
    dat <- obj .:? "propAuthenticationData" .!= Text.empty
    method <- obj .:? "propAuthenticationMethod" .!= Text.empty
    Authentication <$> decodeBase64Text dat <*> pure method

encodeBase64Text :: ByteString -> Text
encodeBase64Text = decodeLatin1 . Base64.encode

decodeBase64Text :: Text -> Parser ByteString
decodeBase64Text txt =
  either (fail . ("Authentication Data is not base64: " <>)) pure (Base64.decode (encodeUtf8 txt))

-- JSON - Records --------------------------------------------------------------

-- | The pair for a record field, or no pair when the value is its default.
-- The 'ToJSON' instances of property records use this to leave default fields
-- out; the matching 'FromJSON' reads a missing field as its default.
omitDefault :: (Eq a, ToJSON a) => Key -> a -> a -> [Pair]
omitDefault key def' x
  | x == def' = []
  | otherwise = [key .= x]

-- Show ------------------------------------------------------------------------

showsConstructor :: Show a => String -> Int -> a -> ShowS
showsConstructor name p x = showParen (p > 10) (showString name . showChar ' ' . showsPrec 11 x)
