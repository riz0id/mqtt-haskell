module Network.MQTT.ClientId
  ( -- * ClientId
    ClientId (..)
  )
where

import Data.Text (Text)

-- ClientId --------------------------------------------------------------------

-- | Client identifier. Empty is allowed in MQTT 5.0, where the server may
-- assign one.
newtype ClientId = ClientId
  { getClientId :: Text }
  deriving stock (Eq, Ord, Show)
