module Network.MQTT.ClientId
  ( -- * ClientId
    ClientId (..),
    -- ** Basic Operations
    emptyClientId,
    mkClientId,
    -- ** Query
    nullClientId,
    lengthClientId,
  )
where

import Control.Applicative (Alternative (..))
import Control.Monad (guard)

import Data.ByteString qualified as ByteString
import Data.Coerce (coerce)
import Data.Default (Default (..))
import Data.String (IsString)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Encoding qualified as Text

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