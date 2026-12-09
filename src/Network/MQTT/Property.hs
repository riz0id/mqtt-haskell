{-# LANGUAGE PatternSynonyms #-}

module Network.MQTT.Property
  ( -- * PacketSize
    PacketSize (PacketSizeUnspecified, ..),
    -- ** Basic Operations
    packetSizeToWord32,
    word32ToPacketSize,
    -- * SessionExpiryInterval
    SessionExpiryInterval (SessionEndsOnClose, SessionNeverExpires, ..),
    -- ** Basic Operations
    defaultSessionExpiryInterval,
    -- * KeepAlive
    KeepAlive (KeepAliveDisabled, ..),
    -- * MessageExpiryInterval
    MessageExpiryInterval (NoMessageExpiryInterval, ..),
    -- ** Basic Operations
    integralToMessageExpiryInterval,
    -- * TopicAlias
    TopicAlias (NoTopicAlias, ..),
    -- * ReceiveMaximum
    ReceiveMaximum (..),
    -- ** Basic Operations
    mkReceiveMaximum,
    integralToReceiveMaximum,
    -- * SubscriptionIdentifier
    SubscriptionIdentifier (..),
    -- ** Basic Operations
    mkSubscriptionIdentifier,
    integralToSubscriptionIdentifier,
  )
where

import Control.Applicative (Alternative (..))

import Data.Bits (Bits, toIntegralSized)
import Data.Coerce (coerce)
import Data.Default (Default (..))
import Data.Maybe (fromMaybe)
import Data.Word (Word16, Word32)

-- PacketSize ------------------------------------------------------------------

newtype PacketSize = PacketSize
  { getPacketSize :: Word32 }
  deriving newtype (Eq)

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
  fromEnum PacketSizeUnspecified = fromIntegral (maxBound :: Word32) + 1
  fromEnum (PacketSize n) = fromIntegral n

  toEnum n
    | n == fromEnum PacketSizeUnspecified = PacketSizeUnspecified
    | 1 <= n && n < fromEnum PacketSizeUnspecified = PacketSize { getPacketSize = fromIntegral n }
    | otherwise = error "toEnum: not a 'PacketSize'"

  enumFrom x = enumFromTo x maxBound

  enumFromThen x y = enumFromThenTo x y (if fromEnum y >= fromEnum x then maxBound else minBound)

-- | @since 1.0.0
instance Ord PacketSize where
  compare PacketSizeUnspecified PacketSizeUnspecified = EQ
  compare PacketSizeUnspecified PacketSize {} = GT
  compare PacketSize {} PacketSizeUnspecified = LT
  compare (PacketSize a) (PacketSize b) = compare a b

-- | @since 1.0.0
instance Show PacketSize where
  showsPrec _ PacketSizeUnspecified = showString "PacketSizeUnspecified"
  showsPrec p (PacketSize n) = showsConstructor "PacketSize" p n

pattern PacketSizeUnspecified :: PacketSize
pattern PacketSizeUnspecified = PacketSize { getPacketSize = 0 }

-- PacketSize - Basic Operations -----------------------------------------------

-- | Convert 'PacketSize' to a 'Word32' that is the size of the packet in bytes,
-- or 'Nothing' if the given 'PacketSize' is unspecified.
packetSizeToWord32 :: Alternative m => PacketSize -> m Word32
packetSizeToWord32 (PacketSize 0) = empty
packetSizeToWord32 (PacketSize n) = pure n

word32ToPacketSize :: Word32 -> PacketSize
word32ToPacketSize = coerce

-- SessionExpiryInterval -------------------------------------------------------

newtype SessionExpiryInterval = SessionExpiryInterval
  { getSessionExpiryInterval :: Word32 }
  deriving newtype (Bounded, Enum, Eq, Ord)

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

defaultSessionExpiryInterval :: SessionExpiryInterval
defaultSessionExpiryInterval = SessionEndsOnClose

-- KeepAlive -------------------------------------------------------------------

newtype KeepAlive = KeepAlive
  { getKeepAlive :: Word16 }
  deriving newtype (Bounded, Enum, Eq, Ord)

-- | Implemented via 'KeepAliveDisabled'.
--
-- @since 1.0.0
instance Default KeepAlive where
  def = KeepAliveDisabled

-- | @since 1.0.0
instance Show KeepAlive where
  showsPrec _ KeepAliveDisabled = showString "KeepAliveDisabled"
  showsPrec p (KeepAlive n) = showsConstructor "KeepAlive" p n

pattern KeepAliveDisabled :: KeepAlive
pattern KeepAliveDisabled = KeepAlive { getKeepAlive = 0 }

{-# COMPLETE KeepAliveDisabled, KeepAlive #-}

-- MessageExpiryInterval -------------------------------------------------------

newtype MessageExpiryInterval = MessageExpiryInterval
  { getMessageExpiryInterval :: Maybe Word32 }
  deriving newtype (Eq)

instance Bounded MessageExpiryInterval where
  minBound = MessageExpiryInterval { getMessageExpiryInterval = Just 0 }

  maxBound = NoMessageExpiryInterval

-- | Implemented via 'NoMessageExpiryInterval'.
--
-- @since 1.0.0
instance Default MessageExpiryInterval where
  def = NoMessageExpiryInterval

-- | @since 1.0.0
instance Ord MessageExpiryInterval where
  compare NoMessageExpiryInterval (MessageExpiryInterval (Just _)) = GT
  compare (MessageExpiryInterval (Just _)) NoMessageExpiryInterval = LT
  compare (MessageExpiryInterval a) (MessageExpiryInterval b) = compare a b

-- | @since 1.0.0
instance Show MessageExpiryInterval where
  showsPrec _ NoMessageExpiryInterval = showString "NoMessageExpiryInterval"
  showsPrec p (MessageExpiryInterval n) = showsConstructor "MessageExpiryInterval" p n

pattern NoMessageExpiryInterval :: MessageExpiryInterval
pattern NoMessageExpiryInterval = MessageExpiryInterval { getMessageExpiryInterval = Nothing }

{-# COMPLETE NoMessageExpiryInterval, MessageExpiryInterval #-}

-- MessageExpiryInterval - Basic Operations ------------------------------------

integralToMessageExpiryInterval :: (Alternative m, Bits a, Integral a) => a -> m MessageExpiryInterval
integralToMessageExpiryInterval = maybe empty (pure . MessageExpiryInterval . Just) . toIntegralSized

-- TopicAlias------------------------------------------------------------------

newtype TopicAlias = TopicAlias
  { getTopicAlias :: Word16 }
  deriving newtype (Bounded, Enum, Eq, Ord)

-- | Implemented via 'NoTopicAlias'.
--
-- @since 1.0.0
instance Default TopicAlias where
  def = NoTopicAlias

-- | @since 1.0.0
instance Show TopicAlias where
  showsPrec _ NoTopicAlias = showString "NoTopicAlias"
  showsPrec p (TopicAlias n) = showsConstructor "TopicAlias" p n

pattern NoTopicAlias :: TopicAlias
pattern NoTopicAlias = TopicAlias { getTopicAlias = 0 }

{-# COMPLETE NoTopicAlias, TopicAlias #-}

-- ReceiveMaximum --------------------------------------------------------------

newtype ReceiveMaximum = ReceiveMaximum
  { getReceiveMaximum :: Word16 }
  deriving newtype (Eq, Ord)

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

  enumFrom x = enumFromTo x maxBound

  enumFromThen x y = enumFromThenTo x y (if fromEnum y >= fromEnum x then maxBound else minBound)

-- | @since 1.0.0
instance Show ReceiveMaximum where
  showsPrec p (ReceiveMaximum n) = showsConstructor "ReceiveMaximum" p n

-- ReceiveMaximum - Basic Operations -------------------------------------------

integralToReceiveMaximum :: (Alternative m, Bits a, Integral a) => a -> m ReceiveMaximum
integralToReceiveMaximum = maybe empty mkReceiveMaximum . toIntegralSized

mkReceiveMaximum :: Alternative m => Word16 -> m ReceiveMaximum
mkReceiveMaximum 0 = empty
mkReceiveMaximum n = pure ReceiveMaximum { getReceiveMaximum = n }

-- SubscriptionIdentifier ------------------------------------------------------

newtype SubscriptionIdentifier = SubscriptionIdentifier
  { getSubscriptionIdentifier :: Word32 }
  deriving newtype (Eq, Ord)

-- | @since 1.0.0
instance Bounded SubscriptionIdentifier where
  minBound = SubscriptionIdentifier { getSubscriptionIdentifier = 1 }

  maxBound = SubscriptionIdentifier { getSubscriptionIdentifier = 268_435_455 }

-- | @since 1.0.0
instance Enum SubscriptionIdentifier where
  fromEnum = fromIntegral . getSubscriptionIdentifier

  toEnum = fromMaybe (error "toEnum: not a 'SubscriptionIdentifier'") . integralToSubscriptionIdentifier

  enumFrom x = enumFromTo x maxBound

  enumFromThen x y = enumFromThenTo x y (if fromEnum y >= fromEnum x then maxBound else minBound)

-- | @since 1.0.0
instance Show SubscriptionIdentifier where
  showsPrec p (SubscriptionIdentifier n) = showsConstructor "SubscriptionIdentifier" p n

-- SubscriptionIdentifier - Basic Operations -----------------------------------

integralToSubscriptionIdentifier :: (Alternative m, Bits a, Integral a) => a -> m SubscriptionIdentifier
integralToSubscriptionIdentifier = maybe empty mkSubscriptionIdentifier . toIntegralSized

mkSubscriptionIdentifier :: Alternative m => Word32 -> m SubscriptionIdentifier
mkSubscriptionIdentifier n
  | getSubscriptionIdentifier maxBound < n || n < getSubscriptionIdentifier minBound = empty
  | otherwise = pure SubscriptionIdentifier { getSubscriptionIdentifier = n }

-- Show ------------------------------------------------------------------------

showsConstructor :: Show a => String -> Int -> a -> ShowS
showsConstructor name p x = showParen (p > 10) (showString name . showChar ' ' . showsPrec 11 x)
