module Network.MQTT.Core
  ( -- * ProtocolVersion
    ProtocolVersion (..),
    -- ** Basic Operations
    defaultProtocolVersion,
    -- * QoS
    QoS (..),
    -- * ClientId
    ClientId (..),
    -- ** Basic Operations
    emptyClientId,
    mkClientId,
    -- ** Query
    nullClientId,
    lengthClientId,
    -- * PacketId
    PacketId (..),
    -- ** Basic Operations
    integralToPacketId,
    word16ToPacketId,
  )
where

import Control.Applicative (Alternative (..))
import Control.Monad (guard)

import Data.Bits (Bits, toIntegralSized)
import Data.ByteString qualified as ByteString
import Data.Coerce (coerce)
import Data.Default (Default (..))
import Data.Maybe (fromMaybe)
import Data.String (IsString)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Encoding qualified as Text
import Data.Word (Word16)

-- ProtocolVersion -------------------------------------------------------------

-- | The MQTT protocol version.
data ProtocolVersion
  = MQTT311
    -- ^ MQTT protocol 3.1.1
  | MQTT50
    -- ^ MQTT protocol 5.0
  deriving stock (Bounded, Enum, Eq, Ord, Show)

-- | Implemented via 'ProtocolVersion'
--
-- @since 1.0.0
instance Default ProtocolVersion where
  def = defaultProtocolVersion

-- ProtocolVersion - Basic Operations ------------------------------------------

defaultProtocolVersion :: ProtocolVersion
defaultProtocolVersion = MQTT50

-- QoS -------------------------------------------------------------------------

-- | TODO: docs
data QoS
  = AtMostOnce
    -- ^ TODO: docs
  | AtLeastOnce
    -- ^ TODO: docs
  | ExactlyOnce
    -- ^ TODO: docs
  deriving stock (Bounded, Enum, Eq, Ord, Show)

-- ClientId --------------------------------------------------------------------

-- | Client identifier. Empty is allowed in MQTT 5.0, where the server may
-- assign one.
newtype ClientId = ClientId
  { getClientId :: Text }
  deriving newtype (Eq, IsString, Monoid, Ord, Semigroup, Show)

-- | Implemented via 'emptyClientId'.
--
-- @since 1.0.0
instance Default ClientId where
  def = emptyClientId

-- ClientId - Basic Operations -------------------------------------------------

-- | The empty 'ClientId'.
emptyClientId :: ClientId
emptyClientId = coerce Text.empty

-- | Validate a client identifier. Any UTF-8 string of at most 65,535 bytes
-- with no U+0000 is accepted, including the empty string. The 1 to 23
-- character rule of v3 §3.1.3.1 is a server requirement, so this stays
-- permissive.
mkClientId :: Alternative m => Text -> m ClientId
mkClientId txt = ClientId { getClientId = txt } <$ guard (len <= 65535 && not (Text.elem '\0' txt))
  where
    len :: Int
    len = ByteString.length (Text.encodeUtf8 txt)

-- ClientId - Query ------------------------------------------------------------

-- | Is the given 'ClientId' empty?
nullClientId :: ClientId -> Bool
nullClientId = coerce Text.null

-- | Obtain the length of a 'ClientId' in UTF-8 characters.
lengthClientId :: ClientId -> Int
lengthClientId = coerce Text.length

-- PacketId --------------------------------------------------------------------

newtype PacketId = PacketId
  { getPacketId :: Word16 }
  deriving stock (Eq, Ord, Show)

-- | @since 1.0.0
instance Bounded PacketId where
  minBound = PacketId { getPacketId = 1 }

  maxBound = PacketId { getPacketId = maxBound }

-- | @since 1.0.0
instance Enum PacketId where
  fromEnum = fromIntegral . getPacketId

  toEnum = fromMaybe (error "toEnum: not a 'PacketId'") . integralToPacketId

  enumFrom x = enumFromTo x maxBound

  enumFromThen x y = enumFromThenTo x y (if fromEnum y >= fromEnum x then maxBound else minBound)

-- PacketId - Basic Operations -------------------------------------------------

integralToPacketId :: (Alternative m, Bits a, Integral a) => a -> m PacketId
integralToPacketId = maybe empty word16ToPacketId . toIntegralSized

word16ToPacketId :: Alternative m => Word16 -> m PacketId
word16ToPacketId 0 = empty
word16ToPacketId n = pure PacketId { getPacketId = n }
