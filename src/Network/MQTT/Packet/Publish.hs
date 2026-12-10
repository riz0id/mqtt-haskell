module Network.MQTT.Packet.Publish
  ( -- * Publish
    Publish (..),
    -- * PublishProperties
    PublishProperties (..),
    -- ** Basic Operations
    defaultPublishProperties
  )
where

import Data.ByteString (ByteString)
import Data.Default (Default (..))
import Data.Text (Text)

import Network.MQTT.Core (PacketId)
import Network.MQTT.Message (Message)
import Network.MQTT.Property (MessageExpiryInterval, SubscriptionIdentifier, TopicAlias)
import Network.MQTT.Topic (TopicName)

-- Publish ---------------------------------------------------------------------

-- | PUBLISH (v3 §3.3; v5 §3.3).
data Publish = Publish
  { publishDup :: Bool
    -- ^ set only when the packet is a redelivery
  , publishPacketId :: Maybe PacketId
    -- ^ 'Nothing' exactly when the QoS is 0
  , publishMessage :: Message PublishProperties
    -- ^ the message carried by the packet
  }
  deriving stock (Eq, Ord, Show)

-- PublishProperties -----------------------------------------------------------

-- | The properties allowed in a PUBLISH packet (v5 §3.3.2.3, Table 2-4).
data PublishProperties = PublishProperties
  { propPayloadFormatIndicator :: Bool
    -- ^ 0x01, Byte; True means UTF-8
    --
    -- Default: False, unspecified bytes.
  , propMessageExpiryInterval :: MessageExpiryInterval
    -- ^ 0x02, Four Byte Integer. The lifetime of the Application Message in
    -- seconds (v5 §3.3.2.3.3). A server must delete an expired copy
    -- [MQTT-3.3.2-5].
    --
    -- @Just 0@ means the message has already expired. This library does not
    -- send it: the publish fails with @MessageExpired@, and nothing is sent.
  , propContentType :: Maybe Text
    -- ^ 0x03, UTF-8 string
  , propResponseTopic :: Maybe TopicName
    -- ^ 0x08, UTF-8 string
  , propCorrelationData :: Maybe ByteString
    -- ^ 0x09, Binary Data
  , propSubscriptionIdentifiers :: [SubscriptionIdentifier]
    -- ^ 0x0B, Variable Byte Integer; repeatable
  , propTopicAlias :: TopicAlias
    -- ^ 0x23, Two Byte Integer
  , propUserProperties :: [(Text, Text)]
    -- ^ 0x26, UTF-8 string pair; repeatable
    --
    -- Default: the empty list, @[]@.
  }
  deriving stock (Eq, Ord, Show)

-- | Implemented via 'defaultPublishProperties'
--
-- @since 1.0.0
instance Default PublishProperties where
  def = defaultPublishProperties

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
    , propTopicAlias = def
    , propUserProperties = def
    }
