module Network.MQTT.ClientId
  ( -- * ClientId
    ClientId (..),
    -- ** Basic Operations
    mkClientId,
  )
where

import Control.Applicative (Alternative (..))

import Data.ByteString qualified as ByteString
import Data.Text (Text)
import Data.Text.Encoding qualified as Text

-- ClientId --------------------------------------------------------------------

-- | Client identifier. Empty is allowed in MQTT 5.0, where the server may
-- assign one.
newtype ClientId = ClientId
  { getClientId :: Text }
  deriving stock (Eq, Ord, Show)

-- ClientId - Basic Operations -------------------------------------------------

-- | Validate a client identifier. Any UTF-8 string of at most 65,535 bytes is
-- accepted, including the empty string. The 1 to 23 character rule of v3
-- §3.1.3.1 is a server requirement, so this stays permissive.
mkClientId :: Alternative m => Text -> m ClientId
mkClientId txt
  | n > 65535 = empty
  | otherwise = pure (ClientId txt)
  where
    n :: Int
    n = ByteString.length (Text.encodeUtf8 txt)
