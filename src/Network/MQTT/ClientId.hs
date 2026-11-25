module Network.MQTT.ClientId
  ( -- * ClientId
    ClientId (..),
    mkClientId,
    -- * ClientIdError
    ClientIdError (..)
  )
where

import Data.ByteString qualified as ByteString
import Data.Text (Text)
import Data.Text.Encoding qualified as Text

-- ClientId --------------------------------------------------------------------

-- | Client identifier. Empty is allowed in MQTT 5.0, where the server may
-- assign one.
newtype ClientId = ClientId
  { getClientId :: Text }
  deriving stock (Eq, Ord, Show)

-- | Validate a client identifier. Any UTF-8 string of at most 65,535 bytes is
-- accepted, including the empty string. The 1 to 23 character rule of v3
-- §3.1.3.1 is a server requirement, so this stays permissive.
mkClientId :: Text -> Either ClientIdError ClientId
mkClientId txt
  | n > 65535 = Left (ClientIdTooLong n)
  | otherwise = Right (ClientId txt)
  where
    n = ByteString.length (Text.encodeUtf8 txt)

-- ClientIdError ---------------------------------------------------------------

-- | The reason a 'Text' is not a valid client identifier.
newtype ClientIdError
  = ClientIdTooLong Int
    -- ^ the UTF-8 encoding is over 65,535 bytes; carries the actual length
  deriving stock (Eq, Show)
