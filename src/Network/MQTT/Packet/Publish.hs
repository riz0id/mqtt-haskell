{-# LANGUAGE OverloadedStrings #-}

{-# LANGUAGE DerivingVia #-}

module Network.MQTT.Packet.Publish
  ( -- * Publish
    Publish (..),
    -- * PublishTopic
    PublishTopic (..),
    -- * PublishProperties
    PublishProperties (..),
    -- ** Basic Operations
    defaultPublishProperties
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
import Network.MQTT.Core (PacketId)
import Network.MQTT.Message (Message)
import Network.MQTT.Property (MessageExpiryInterval, SubscriptionIdentifier,
                              TopicAlias, decodeBase64Text, encodeBase64Text,
                              omitDefault)
import Network.MQTT.Topic (Topic)

-- Publish ---------------------------------------------------------------------

-- | PUBLISH (v3 §3.3; v5 §3.3).
data Publish = Publish
  { publishDup      :: Bool
    -- ^ set only when the packet is a redelivery
  , publishPacketId :: Maybe PacketId
    -- ^ 'Nothing' exactly when the QoS is 0
  , publishMessage  :: Message PublishTopic PublishProperties
    -- ^ the message carried by the packet
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- PublishTopic ----------------------------------------------------------------

-- | The topic of a PUBLISH on the wire. A Topic Alias (v5 §3.3.2.3.4) can
-- stand in for the topic name, so the topic is a name, an alias, or both.
data PublishTopic
  = Named Topic
    -- ^ the topic name, with no alias
  | NamedWithAlias Topic TopicAlias
    -- ^ the topic name, and an alias to define for it
  | AliasOnly TopicAlias
    -- ^ an empty topic name, with an alias the receiver already holds
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- PublishProperties -----------------------------------------------------------

-- | The properties allowed in a PUBLISH packet (v5 §3.3.2.3, Table 2-4).
data PublishProperties = PublishProperties
  { propPayloadFormatIndicator  :: Bool
    -- ^ 0x01, Byte; True means UTF-8
    --
    -- Default: False, unspecified bytes.
  , propMessageExpiryInterval   :: MessageExpiryInterval
    -- ^ 0x02, Four Byte Integer. The lifetime of the Application Message in
    -- seconds (v5 §3.3.2.3.3). A server must delete an expired copy
    -- [MQTT-3.3.2-5].
    --
    -- @Just 0@ means the message has already expired. This library does not
    -- send it: the publish fails with @MessageExpired@, and nothing is sent.
  , propContentType             :: Maybe Text
    -- ^ 0x03, UTF-8 string
  , propResponseTopic           :: Maybe Topic
    -- ^ 0x08, UTF-8 string
  , propCorrelationData         :: Maybe ByteString
    -- ^ 0x09, Binary Data
  , propSubscriptionIdentifiers :: [SubscriptionIdentifier]
    -- ^ 0x0B, Variable Byte Integer; repeatable
  , propUserProperties          :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
    --
    -- Default: the empty list, @[]@.
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)
  deriving (Properties) via Generically PublishProperties

-- | Implemented via 'defaultPublishProperties'
--
-- @since 1.0.0
instance Default PublishProperties where
  def = defaultPublishProperties

-- | @since 1.0.0
instance ToJSON PublishProperties where
  toJSON r =
    object
      ( omitDefault "propPayloadFormatIndicator" (propPayloadFormatIndicator def) (propPayloadFormatIndicator r)
          <> omitDefault "propMessageExpiryInterval" (propMessageExpiryInterval def) (propMessageExpiryInterval r)
          <> omitDefault "propContentType" (propContentType def) (propContentType r)
          <> omitDefault "propResponseTopic" (propResponseTopic def) (propResponseTopic r)
          <> omitDefault "propCorrelationData" Nothing (encodeBase64Text <$> propCorrelationData r)
          <> omitDefault "propSubscriptionIdentifiers" (propSubscriptionIdentifiers def) (propSubscriptionIdentifiers r)
          <> omitDefault "propUserProperties" (propUserProperties def) (propUserProperties r)
      )
-- | @since 1.0.0
instance FromJSON PublishProperties where
  parseJSON = withObject "PublishProperties" \o -> do
    payloadFormat <- o .:? "propPayloadFormatIndicator" .!= propPayloadFormatIndicator def
    expiry <- o .:? "propMessageExpiryInterval" .!= propMessageExpiryInterval def
    contentType <- o .:? "propContentType" .!= propContentType def
    responseTopic <- o .:? "propResponseTopic" .!= propResponseTopic def
    correlation <- o .:? "propCorrelationData" >>= traverse decodeBase64Text
    subscriptionIds <- o .:? "propSubscriptionIdentifiers" .!= propSubscriptionIdentifiers def
    userProperties <- o .:? "propUserProperties" .!= propUserProperties def
    pure PublishProperties
      { propPayloadFormatIndicator = payloadFormat
      , propMessageExpiryInterval = expiry
      , propContentType = contentType
      , propResponseTopic = responseTopic
      , propCorrelationData = correlation
      , propSubscriptionIdentifiers = subscriptionIds
      , propUserProperties = userProperties
      }

-- PublishProperties - Basic Operations ----------------------------------------

defaultPublishProperties :: PublishProperties
defaultPublishProperties =
  PublishProperties
    { propPayloadFormatIndicator = False
    , propMessageExpiryInterval = def
    , propContentType = def
    , propResponseTopic = def
    , propCorrelationData = def
    , propSubscriptionIdentifiers = def
    , propUserProperties = def
    }
