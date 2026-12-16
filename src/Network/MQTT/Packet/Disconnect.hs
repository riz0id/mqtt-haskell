{-# LANGUAGE OverloadedStrings #-}

{-# LANGUAGE DerivingVia #-}

module Network.MQTT.Packet.Disconnect
  ( -- * Disconnect
    Disconnect (..),
    -- * DisconnectProperties
    DisconnectProperties (..),
    -- ** Basic Operations
    defaultDisconnectProperties
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data)
import Data.Aeson.Types (FromJSON (..), ToJSON (..), object, withObject, (.!=), (.:?))
import Data.Default (Default (..))
import Data.Text (Text)
import Data.Text qualified as Text

import GHC.Generics (Generic, Generically (..))
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Codec.Property (Properties)
import Network.MQTT.Property (ReasonString (..), SessionExpiryInterval, omitDefault)
import Network.MQTT.ReasonCode (ReasonCode)

-- Disconnect ------------------------------------------------------------------

-- | DISCONNECT (v3 §3.14; v5 §3.14). MQTT 3.1.1 has no body, so the reason is 0x00.
data Disconnect = Disconnect
  { disconnectReason     :: ReasonCode
    -- ^ why the connection is closing
  , disconnectProperties :: DisconnectProperties
    -- ^ MQTT 5.0 properties
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- DisconnectProperties --------------------------------------------------------

-- | The properties allowed in a DISCONNECT packet (v5 §3.14.2.2, Table 2-4).
data DisconnectProperties = DisconnectProperties
  { propSessionExpiryInterval :: Maybe SessionExpiryInterval
    -- ^ 0x11, Four Byte Integer. 'Nothing' is the absence of the property:
    -- the Session Expiry Interval sent in CONNECT stands.
    --
    -- Default: 'Nothing'.
  , propServerReference       :: Text
    -- ^ 0x1C, UTF-8 string. An empty @propServerReference@ (i.e. the bytes
    -- @1C 00 00@ per the MQTT 5.0 specification) is interpreted as the absence
    -- of 'propServerReference'.
    --
    -- Default: @Text.empty@.
  , propReasonString          :: ReasonString
    -- ^ 0x1F, UTF-8 string
  , propUserProperties        :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
    --
    -- Default: the empty list, @[]@.
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)
  deriving (Properties) via Generically DisconnectProperties

-- | Implemented via 'defaultDisconnectProperties'.
--
-- @since 1.0.0
instance Default DisconnectProperties where
  def = defaultDisconnectProperties

-- | @since 1.0.0
instance ToJSON DisconnectProperties where
  toJSON r =
    object
      ( omitDefault "propSessionExpiryInterval" (propSessionExpiryInterval def) (propSessionExpiryInterval r)
          <> omitDefault "propServerReference" (propServerReference def) (propServerReference r)
          <> omitDefault "propReasonString" (propReasonString def) (propReasonString r)
          <> omitDefault "propUserProperties" (propUserProperties def) (propUserProperties r)
      )
-- | @since 1.0.0
instance FromJSON DisconnectProperties where
  parseJSON = withObject "DisconnectProperties" \o ->
    DisconnectProperties
      <$> (o .:? "propSessionExpiryInterval" .!= propSessionExpiryInterval def)
      <*> (o .:? "propServerReference" .!= propServerReference def)
      <*> (o .:? "propReasonString" .!= propReasonString def)
      <*> (o .:? "propUserProperties" .!= propUserProperties def)

-- DisconnectProperties - Basic Operations -------------------------------------

defaultDisconnectProperties :: DisconnectProperties
defaultDisconnectProperties =
  DisconnectProperties
    { propSessionExpiryInterval = def
    , propServerReference = Text.empty
    , propReasonString = def
    , propUserProperties = def
    }
