{-# LANGUAGE OverloadedStrings #-}

{-# LANGUAGE DerivingVia           #-}
{-# LANGUAGE DuplicateRecordFields #-}

module Network.MQTT.Packet.Connect
  ( -- * Connect
    Connect (..),
    -- * ConnectProperties
    ConnectProperties (..),
    -- ** Basic Operations
    defaultConnectProperties,
    -- * WillProperties
    WillProperties (..),
    -- ** Basic Operations
    defaultWillProperties
  )
where

import Control.DeepSeq (NFData)
import Data.ByteString (ByteString)
import Data.Data (Data)
import Data.Aeson.Types (FromJSON (..), ToJSON (..), object, withObject, (.!=), (.:?))
import Data.Default (Default (..))
import Data.Text (Text)

import GHC.Generics (Generic, Generically (..))
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Codec.Property (Properties)
import Network.MQTT.Core (ClientId, ProtocolVersion)
import Network.MQTT.Message (Message)
import Network.MQTT.Property (Authentication, KeepAlive, MessageExpiryInterval,
                              PacketSize, ReceiveMaximum, SessionExpiryInterval,
                              TopicAliasMaximum (NoTopicAliasMaximum),
                              WillDelayInterval, decodeBase64Text,
                              encodeBase64Text, omitDefault)
import Network.MQTT.Topic (Topic)

-- Connect ---------------------------------------------------------------------

-- | CONNECT (v3 §3.1; v5 §3.1).
data Connect = Connect
  { connectVersion    :: ProtocolVersion
    -- ^ protocol version the packet is encoded for
  , connectCleanStart :: Bool
    -- ^ MQTT 3.1.1 calls this CleanSession
  , connectKeepAlive  :: KeepAlive
    -- ^ seconds; 0 disables keep-alive
  , connectClientId   :: ClientId
    -- ^ client identifier; may be empty in MQTT 5.0
  , connectWill       :: Maybe (Message Topic WillProperties)
    -- ^ Will message, published by the server if the connection ends abnormally
  , connectUserName   :: Maybe Text
    -- ^ user name, if the client supplies one
  , connectPassword   :: Maybe ByteString
    -- ^ password, if the client supplies one
  , connectProperties :: ConnectProperties
    -- ^ MQTT 5.0 properties; must be empty for MQTT 3.1.1
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- ConnectProperties -----------------------------------------------------------

-- | The properties allowed in a CONNECT packet (v5 §3.1.2.11, Table 2-4).
data ConnectProperties = ConnectProperties
  { propSessionExpiryInterval      :: SessionExpiryInterval
    -- ^ 0x11, Four Byte Integer
    --
    -- Default: 0.
  , propAuthentication             :: Authentication
    -- ^ 0x15 and 0x16, the Authentication Method and Authentication Data
    --
    -- Default: neither.
  , propRequestProblemInformation  :: Bool
    -- ^ 0x17, Byte
    --
    -- Default: 'True'.
  , propRequestResponseInformation :: Bool
    -- ^ 0x19, Byte
    --
    -- Default: 'False'.
  , propReceiveMaximum             :: ReceiveMaximum
    -- ^ 0x21, Two Byte Integer
    --
    -- Default: @65_535@.
  , propTopicAliasMaximum          :: TopicAliasMaximum
    -- ^ 0x22, Two Byte Integer
    --
    -- Default: 'NoTopicAliasMaximum', so no Topic Aliases.
  , propUserProperties             :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
    --
    -- Default: the empty list, @[]@.
  , propMaximumPacketSize          :: PacketSize
    -- ^ 0x27, Four Byte Integer
    --
    -- Default: @PacketSizeUnspecified@, no limit beyond the protocol's own.
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)
  deriving (Properties) via Generically ConnectProperties

-- | Implemented via 'defaultConnectProperties'
--
-- @since 1.0.0
instance Default ConnectProperties where
  def = defaultConnectProperties

-- | The User Properties of a 'ConnectProperties'. A record pattern, because
-- 'WillProperties' has a field of the same name in this module.
connectUserProperties :: ConnectProperties -> [(Text, Text)]
connectUserProperties ConnectProperties {propUserProperties = ups} = ups

-- | @since 1.0.0
instance ToJSON ConnectProperties where
  toJSON r =
    object
      ( omitDefault "propSessionExpiryInterval" (propSessionExpiryInterval def) (propSessionExpiryInterval r)
          <> omitDefault "propAuthentication" (propAuthentication def) (propAuthentication r)
          <> omitDefault "propRequestProblemInformation" (propRequestProblemInformation def) (propRequestProblemInformation r)
          <> omitDefault "propRequestResponseInformation" (propRequestResponseInformation def) (propRequestResponseInformation r)
          <> omitDefault "propReceiveMaximum" (propReceiveMaximum def) (propReceiveMaximum r)
          <> omitDefault "propTopicAliasMaximum" (propTopicAliasMaximum def) (propTopicAliasMaximum r)
          <> omitDefault "propUserProperties" (connectUserProperties def) (connectUserProperties r)
          <> omitDefault "propMaximumPacketSize" (propMaximumPacketSize def) (propMaximumPacketSize r)
      )
-- | @since 1.0.0
instance FromJSON ConnectProperties where
  parseJSON = withObject "ConnectProperties" \o ->
    ConnectProperties
      <$> (o .:? "propSessionExpiryInterval" .!= propSessionExpiryInterval def)
      <*> (o .:? "propAuthentication" .!= propAuthentication def)
      <*> (o .:? "propRequestProblemInformation" .!= propRequestProblemInformation def)
      <*> (o .:? "propRequestResponseInformation" .!= propRequestResponseInformation def)
      <*> (o .:? "propReceiveMaximum" .!= propReceiveMaximum def)
      <*> (o .:? "propTopicAliasMaximum" .!= propTopicAliasMaximum def)
      <*> (o .:? "propUserProperties" .!= connectUserProperties def)
      <*> (o .:? "propMaximumPacketSize" .!= propMaximumPacketSize def)

-- ConnectProperties - Basic Operations ----------------------------------------

defaultConnectProperties :: ConnectProperties
defaultConnectProperties =
  ConnectProperties
    { propSessionExpiryInterval = def
    , propAuthentication = def
    , propRequestProblemInformation = True
    , propRequestResponseInformation = False
    , propReceiveMaximum = def
    , propTopicAliasMaximum = NoTopicAliasMaximum
    , propUserProperties = def
    , propMaximumPacketSize = def
    }

-- WillProperties --------------------------------------------------------------

-- | The Will Properties of a CONNECT packet (v5 §3.1.3.2, Table 2-4).
data WillProperties = WillProperties
  { propPayloadFormatIndicator :: Bool
    -- ^ 0x01, Byte; True means UTF-8
    --
    -- Default: False, unspecified bytes.
  , propMessageExpiryInterval  :: MessageExpiryInterval
    -- ^ 0x02, Four Byte Integer. The lifetime of the Will Message in seconds
    -- (v5 §3.1.3.2.4), sent as the Message Expiry Interval when the server
    -- publishes the Will Message.
  , propContentType            :: Maybe Text
    -- ^ 0x03, UTF-8 string
  , propResponseTopic          :: Maybe Topic
    -- ^ 0x08, UTF-8 string
  , propCorrelationData        :: Maybe ByteString
    -- ^ 0x09, Binary Data
  , propWillDelayInterval      :: WillDelayInterval
    -- ^ 0x18, Four Byte Integer
    --
    -- Default: 0.
  , propUserProperties         :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
    --
    -- Default: the empty list, @[]@.
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)
  deriving (Properties) via Generically WillProperties

-- | Implemented via 'defaultWillProperties'
--
-- @since 1.0.0
instance Default WillProperties where
  def = defaultWillProperties

-- | The User Properties of a 'WillProperties', see 'connectUserProperties'.
willUserProperties :: WillProperties -> [(Text, Text)]
willUserProperties WillProperties {propUserProperties = ups} = ups

-- | @since 1.0.0
instance ToJSON WillProperties where
  toJSON r =
    object
      ( omitDefault "propPayloadFormatIndicator" (propPayloadFormatIndicator def) (propPayloadFormatIndicator r)
          <> omitDefault "propMessageExpiryInterval" (propMessageExpiryInterval def) (propMessageExpiryInterval r)
          <> omitDefault "propContentType" (propContentType def) (propContentType r)
          <> omitDefault "propResponseTopic" (propResponseTopic def) (propResponseTopic r)
          <> omitDefault "propCorrelationData" Nothing (encodeBase64Text <$> propCorrelationData r)
          <> omitDefault "propWillDelayInterval" (propWillDelayInterval def) (propWillDelayInterval r)
          <> omitDefault "propUserProperties" (willUserProperties def) (willUserProperties r)
      )
-- | @since 1.0.0
instance FromJSON WillProperties where
  parseJSON = withObject "WillProperties" \o -> do
    payloadFormat <- o .:? "propPayloadFormatIndicator" .!= propPayloadFormatIndicator def
    expiry <- o .:? "propMessageExpiryInterval" .!= propMessageExpiryInterval def
    contentType <- o .:? "propContentType" .!= propContentType def
    responseTopic <- o .:? "propResponseTopic" .!= propResponseTopic def
    correlation <- o .:? "propCorrelationData" >>= traverse decodeBase64Text
    delay <- o .:? "propWillDelayInterval" .!= propWillDelayInterval def
    userProperties <- o .:? "propUserProperties" .!= willUserProperties def
    pure WillProperties
      { propPayloadFormatIndicator = payloadFormat
      , propMessageExpiryInterval = expiry
      , propContentType = contentType
      , propResponseTopic = responseTopic
      , propCorrelationData = correlation
      , propWillDelayInterval = delay
      , propUserProperties = userProperties
      }

-- WillProperties - Basic Operations -------------------------------------------

defaultWillProperties :: WillProperties
defaultWillProperties =
  WillProperties
    { propPayloadFormatIndicator = def
    , propMessageExpiryInterval = def
    , propContentType = def
    , propResponseTopic = def
    , propCorrelationData = def
    , propWillDelayInterval = def
    , propUserProperties = def
    }
