{-# LANGUAGE PatternSynonyms #-}

module Network.MQTT.Property
  ( -- * PacketSize
    PacketSize (PacketSizeUnspecified, ..),
    -- ** Basic Operations
    packetSizeToWord32,
    word32ToPacketSize,
    -- * SessionExpiryInterval
    SessionExpiryInterval (SessionEndsOnClose, SessionNeverExpires, ..),
    -- * KeepAlive
    KeepAlive (KeepAliveDisabled, ..),
    -- * MessageExpiryInterval
    MessageExpiryInterval (NoMessageExpiryInterval, ..),
    -- * TopicAlias
    TopicAlias (NoTopicAlias, ..),
    -- * ReceiveMaximum
    ReceiveMaximum (..),
    mkReceiveMaximum,
    -- * SubscriptionIdentifier
    SubscriptionIdentifier (..),
    mkSubscriptionIdentifier,
  )
where

import Control.Applicative (Alternative (..))

import Data.Coerce (coerce)
import Data.Default (Default (..))
import Data.Word (Word16, Word32)

-- PacketSize ------------------------------------------------------------------

newtype PacketSize = PacketSize
  { getPacketSize :: Word32 }
  deriving newtype (Bounded, Eq)

-- | Implemented via 'PacketSizeUnspecified'.
--
-- @since 1.0.0
instance Default PacketSize where
  def = PacketSizeUnspecified

-- | @since 1.0.0
instance Ord PacketSize where
  compare PacketSizeUnspecified PacketSize {} = GT
  compare PacketSize {} PacketSizeUnspecified = LT
  compare (PacketSize a) (PacketSize b) = compare a b

-- | @since 1.0.0
instance Show PacketSize where
  show PacketSizeUnspecified = "PacketSizeUnspecified"
  show (PacketSize n) = showString "PacketSize " (show n)

pattern PacketSizeUnspecified :: PacketSize
pattern PacketSizeUnspecified = PacketSize { getPacketSize = 0 }

-- PacketSize - Basic Operations -----------------------------------------------

-- | Convert 'PacketSize' to a 'Word32' that is the size of the packet in bytes,
-- or 'Nothing' if the given 'PacketSize' is unspecified.
packetSizeToWord32 :: Alternative m => PacketSize -> m Word32
packetSizeToWord32 (PacketSize 0) = empty
packetSizeToWord32 (PacketSize n) = pure n

-- | Construct a 'PacketSize' from the given 'Word32'.
word32ToPacketSize :: Word32 -> PacketSize
word32ToPacketSize = coerce

-- SessionExpiryInterval -------------------------------------------------------

-- | The Session Expiry Interval in seconds (v5 §3.1.2.11.2). '
-- 'SessionEndsOnClose' (0) ends the Session when the Network Connection closes,
-- and 'SessionNeverExpires' (0xFFFFFFFF) means the Session does not expire.
-- Absence is not a value of this type; a field that can be absent is a
-- @'Maybe' 'SessionExpiryInterval'@.
newtype SessionExpiryInterval = SessionExpiryInterval
  { getSessionExpiryInterval :: Word32 }
  deriving newtype (Bounded, Eq, Ord)

-- | @since 1.0.0
instance Show SessionExpiryInterval where
  show SessionEndsOnClose = "SessionEndsOnClose"
  show SessionNeverExpires = "SessionNeverExpires"
  show (SessionExpiryInterval n) = showString "SessionExpiryInterval " (show n)

-- | The Session ends when the Network Connection closes (0 seconds).
pattern SessionEndsOnClose :: SessionExpiryInterval
pattern SessionEndsOnClose = SessionExpiryInterval { getSessionExpiryInterval = 0 }

-- | The Session does not expire (0xFFFFFFFF seconds).
pattern SessionNeverExpires :: SessionExpiryInterval
pattern SessionNeverExpires = SessionExpiryInterval { getSessionExpiryInterval = 0xFFFFFFFF }

{-# COMPLETE SessionEndsOnClose, SessionNeverExpires, SessionExpiryInterval #-}

-- KeepAlive -------------------------------------------------------------------

-- | A Keep Alive time in seconds (v5 §3.1.2.10). 'KeepAliveDisabled' (0) turns
-- the Keep Alive mechanism off. Absence is not a value of this type; a field
-- that can be absent is a @'Maybe' 'KeepAlive'@.
newtype KeepAlive = KeepAlive
  { getKeepAlive :: Word16 }
  deriving newtype (Bounded, Eq, Ord)

-- | Implemented via 'KeepAliveDisabled'.
--
-- @since 1.0.0
instance Default KeepAlive where
  def = KeepAliveDisabled

-- | @since 1.0.0
instance Show KeepAlive where
  show KeepAliveDisabled = "KeepAliveDisabled"
  show (KeepAlive n) = showString "KeepAlive " (show n)

-- | The Keep Alive mechanism is turned off. A synonym for @('KeepAlive' 0)@.
pattern KeepAliveDisabled :: KeepAlive
pattern KeepAliveDisabled = KeepAlive { getKeepAlive = 0 }

{-# COMPLETE KeepAliveDisabled, KeepAlive #-}

-- MessageExpiryInterval -------------------------------------------------------

-- | The Message Expiry Interval in seconds (v5 §3.3.2.3.3).
-- 'NoMessageExpiryInterval' means the Application Message does not expire.
newtype MessageExpiryInterval = MessageExpiryInterval
  { getMessageExpiryInterval :: Maybe Word32 }
  deriving newtype (Eq)

-- | @since 1.0.0
instance Ord MessageExpiryInterval where
  compare NoMessageExpiryInterval (MessageExpiryInterval (Just _)) = GT
  compare (MessageExpiryInterval (Just _)) NoMessageExpiryInterval = LT
  compare (MessageExpiryInterval a) (MessageExpiryInterval b) = compare a b

-- | Implemented via 'NoMessageExpiryInterval'.
--
-- @since 1.0.0
instance Default MessageExpiryInterval where
  def = NoMessageExpiryInterval

-- | @since 1.0.0
instance Show MessageExpiryInterval where
  show NoMessageExpiryInterval = "NoMessageExpiryInterval"
  show (MessageExpiryInterval n) = showString "MessageExpiryInterval " (show n)

-- | The Application Message does not expire.
pattern NoMessageExpiryInterval :: MessageExpiryInterval
pattern NoMessageExpiryInterval = MessageExpiryInterval { getMessageExpiryInterval = Nothing }

{-# COMPLETE NoMessageExpiryInterval, MessageExpiryInterval #-}

-- TopicAlias ------------------------------------------------------------------

-- | A Topic Alias (v5 §3.3.2.3.4), a Two Byte Integer. 'NoTopicAlias' (0) means
-- the PUBLISH uses no alias. A sender MUST NOT send 0 [MQTT-3.3.2-8].
newtype TopicAlias = TopicAlias
  { getTopicAlias :: Word16 }
  deriving newtype (Eq, Ord)

-- | Implemented via 'NoTopicAlias'.
--
-- @since 1.0.0
instance Default TopicAlias where
  def = NoTopicAlias

-- | @since 1.0.0
instance Show TopicAlias where
  show NoTopicAlias = "NoTopicAlias"
  show (TopicAlias n) = showString "TopicAlias " (show n)

-- | No Topic Alias is used.
pattern NoTopicAlias :: TopicAlias
pattern NoTopicAlias = TopicAlias { getTopicAlias = 0 }

{-# COMPLETE NoTopicAlias, TopicAlias #-}

-- ReceiveMaximum --------------------------------------------------------------

-- | A Receive Maximum (v5 §3.1.2.11.3, §3.2.2.3.3), a Two Byte Integer that is
-- never 0. Absence means 65,535, which is the 'Default'.
newtype ReceiveMaximum = ReceiveMaximum
  { getReceiveMaximum :: Word16 }
  deriving newtype (Eq, Ord)

-- | Implemented via @'ReceiveMaximum' 65535@.
--
-- @since 1.0.0
instance Default ReceiveMaximum where
  def = ReceiveMaximum 65_535

-- | @since 1.0.0
instance Show ReceiveMaximum where
  show (ReceiveMaximum n) = showString "ReceiveMaximum " (show n)

-- | Construct a 'ReceiveMaximum' from the given 'Word16', or fail with 'empty'
-- when it is 0.
mkReceiveMaximum :: Alternative m => Word16 -> m ReceiveMaximum
mkReceiveMaximum 0 = empty
mkReceiveMaximum n = pure ReceiveMaximum { getReceiveMaximum = n }

-- SubscriptionIdentifier ------------------------------------------------------

-- | A Subscription Identifier (v5 §3.3.2.3.8), a Variable Byte Integer from 1
-- to 268,435,455. Absence is the empty list of Subscription Identifiers.
newtype SubscriptionIdentifier = SubscriptionIdentifier
  { getSubscriptionIdentifier :: Word32 }
  deriving newtype (Eq, Ord)

-- | @since 1.0.0
instance Show SubscriptionIdentifier where
  show (SubscriptionIdentifier n) = showString "SubscriptionIdentifier " (show n)

-- | Construct a 'SubscriptionIdentifier' from the given 'Word32', or 'empty'
-- when it is 0 or above 268,435,455.
mkSubscriptionIdentifier :: Alternative m => Word32 -> m SubscriptionIdentifier
mkSubscriptionIdentifier n
  | n <= 0 || 268_435_455 < n = empty
  | otherwise = pure SubscriptionIdentifier { getSubscriptionIdentifier = n }
