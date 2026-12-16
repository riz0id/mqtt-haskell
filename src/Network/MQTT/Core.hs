module Network.MQTT.Core
  ( -- * ProtocolVersion
    ProtocolVersion (..),
    -- ** Basic Operations
    defaultProtocolVersion,
    protocolLevel,
    -- * QoS
    QoS (..),
    -- ** Basic Operations
    qosToWord8,
    word8ToQoS,
    -- * ClientId
    ClientId (..),
    -- ** Basic Operations
    emptyClientId,
    mkClientId,
    -- ** Query
    nullClientId,
    lengthClientId,
    -- * ClientIdError
    ClientIdError (..),
    -- * PacketId
    PacketId (..),
    -- ** Basic Operations
    integralToPacketId,
    word16ToPacketId,
  )
where

import Control.Applicative (Alternative (..))
import Control.DeepSeq (NFData)
import Control.Monad (when, (>=>))
import Control.Monad.Except (MonadError (..))

import Data.Aeson.Types (FromJSON (..), ToJSON (..), withScientific)
import Data.Bits (Bits, toIntegralSized)
import Data.Coerce (coerce)
import Data.Data (Data)
import Data.Default (Default (..))
import Data.Hashable (Hashable)
import Data.Maybe (fromMaybe)
import Data.Scientific (toBoundedInteger)
import Data.String (IsString)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Foreign (lengthWord8)
import Data.Word (Word16, Word8)

import GHC.Generics (Generic)

import Language.Haskell.TH.Syntax (Lift)

-- ProtocolVersion -------------------------------------------------------------

-- | The MQTT protocol version.
data ProtocolVersion
  = MQTT311
    -- ^ MQTT protocol 3.1.1
  | MQTT50
    -- ^ MQTT protocol 5.0
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable ProtocolVersion

-- | Implemented via 'ProtocolVersion'
--
-- @since 1.0.0
instance Default ProtocolVersion where
  def = defaultProtocolVersion

-- ProtocolVersion - Basic Operations ------------------------------------------

defaultProtocolVersion :: ProtocolVersion
defaultProtocolVersion = MQTT50

-- | The Protocol Level of CONNECT (v3 §3.1.2.2; v5 §3.1.2.2).
protocolLevel :: ProtocolVersion -> Word8
protocolLevel MQTT311 = 4
protocolLevel MQTT50  = 5

-- QoS -------------------------------------------------------------------------

-- | The Quality of Service of a PUBLISH (v3 §4.3; v5 §4.3).
data QoS
  = AtMostOnce
    -- ^ QoS 0: delivered at most once, with no acknowledgement and no retry.
  | AtLeastOnce
    -- ^ QoS 1: delivered at least once, acknowledged by PUBACK.
  | ExactlyOnce
    -- ^ QoS 2: delivered exactly once, through PUBREC, PUBREL and PUBCOMP.
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable QoS

-- | @since 1.0.0
instance ToJSON QoS where
  toJSON = toJSON . qosToWord8

-- | @since 1.0.0
instance FromJSON QoS where
  parseJSON = withScientific "QoS" (maybe (fail "QoS: not 0, 1 or 2") pure . (toBoundedInteger >=> word8ToQoS))

-- QoS - Basic Operations ------------------------------------------------------

-- | The QoS as its value on the wire.
qosToWord8 :: QoS -> Word8
qosToWord8 = fromIntegral . fromEnum

-- | The QoS with this value on the wire. There is none for 3 and above.
word8ToQoS :: Alternative m => Word8 -> m QoS
word8ToQoS 0 = pure AtMostOnce
word8ToQoS 1 = pure AtLeastOnce
word8ToQoS 2 = pure ExactlyOnce
word8ToQoS _ = empty

-- ClientId --------------------------------------------------------------------

-- | Client identifier. Empty is allowed in MQTT 5.0, where the server may
-- assign one.
newtype ClientId = ClientId
  { getClientId :: Text }
  deriving newtype (Eq, FromJSON, Hashable, IsString, Monoid, Ord, Read, Semigroup, Show, ToJSON)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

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
mkClientId :: MonadError ClientIdError m => Text -> m ClientId
mkClientId txt = do
  when (Text.elem '\0' txt) (throwError ClientIdContainsNull)
  when (len > 65535) (throwError (ClientIdTooLong len))
  pure ClientId { getClientId = txt }
  where
    len :: Int
    len = lengthWord8 txt

-- ClientId - Query ------------------------------------------------------------

-- | Is the given 'ClientId' empty?
nullClientId :: ClientId -> Bool
nullClientId = coerce Text.null

-- | Obtain the length of a 'ClientId' in UTF-8 characters.
lengthClientId :: ClientId -> Int
lengthClientId = coerce Text.length

-- ClientIdError ---------------------------------------------------------------

-- | The reason a 'Text' is not a valid client identifier.
data ClientIdError
  = ClientIdContainsNull
    -- ^ the identifier contains U+0000
  | ClientIdTooLong Int
    -- ^ the UTF-8 encoding is over 65,535 bytes; carries the actual length
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- PacketId --------------------------------------------------------------------

newtype PacketId = PacketId
  { getPacketId :: Word16 }
  deriving stock (Data, Eq, Generic, Lift, Ord, Show)
  deriving anyclass (NFData)
  deriving newtype (Hashable, Read)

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
