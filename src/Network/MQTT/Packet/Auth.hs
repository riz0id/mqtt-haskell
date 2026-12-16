{-# LANGUAGE OverloadedStrings #-}

{-# LANGUAGE DerivingVia #-}

module Network.MQTT.Packet.Auth
  ( -- * Auth
    Auth (..),
    -- * AuthProperties
    AuthProperties (..),
    -- ** Basic Operations
    defaultAuthProperties
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data)
import Data.Aeson.Types (FromJSON (..), ToJSON (..), object, withObject, (.!=), (.:?))
import Data.Default (Default (..))
import Data.Text (Text)

import GHC.Generics (Generic, Generically (..))
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Codec.Property (Properties)
import Network.MQTT.Property (Authentication, ReasonString (..), omitDefault)
import Network.MQTT.ReasonCode (ReasonCode)

-- Auth ------------------------------------------------------------------------

-- | AUTH (v5 §3.15). MQTT 5.0 only.
data Auth = Auth
  { authReason     :: ReasonCode
    -- ^ 0x00 success, 0x18 continue authentication, 0x19 re-authenticate
  , authProperties :: AuthProperties
    -- ^ authentication method and data, plus other MQTT 5.0 properties
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- AuthProperties --------------------------------------------------------------

-- | The properties allowed in an AUTH packet (v5 §3.15.2.2, Table 2-4).
data AuthProperties = AuthProperties
  { propAuthentication :: Authentication
    -- ^ 0x15 and 0x16, the Authentication Method and Authentication Data
    --
    -- Default: neither.
  , propReasonString   :: ReasonString
    -- ^ 0x1F, UTF-8 string
  , propUserProperties :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
    --
    -- Default: the empty list, @[]@.
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)
  deriving (Properties) via Generically AuthProperties

-- | Implemented via 'defaultAuthProperties'
--
-- @since 1.0.0
instance Default AuthProperties where
  def = defaultAuthProperties

-- | @since 1.0.0
instance ToJSON AuthProperties where
  toJSON r =
    object
      ( omitDefault "propAuthentication" (propAuthentication def) (propAuthentication r)
          <> omitDefault "propReasonString" (propReasonString def) (propReasonString r)
          <> omitDefault "propUserProperties" (propUserProperties def) (propUserProperties r)
      )
-- | @since 1.0.0
instance FromJSON AuthProperties where
  parseJSON = withObject "AuthProperties" \o ->
    AuthProperties
      <$> (o .:? "propAuthentication" .!= propAuthentication def)
      <*> (o .:? "propReasonString" .!= propReasonString def)
      <*> (o .:? "propUserProperties" .!= propUserProperties def)

-- AuthProperties - Basic Operations -------------------------------------------

defaultAuthProperties :: AuthProperties
defaultAuthProperties =
  AuthProperties
    { propAuthentication = def
    , propReasonString = def
    , propUserProperties = def
    }
