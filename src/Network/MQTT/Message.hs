module Network.MQTT.Message
  ( -- * Payload
    Payload (..),
    -- ** Basic Operations
    defaultPayload,
    -- * Message
    Message (..)
  )
where

import Data.ByteString (ByteString)
import Data.Default (Default (..))

import Network.MQTT.QoS (QoS)
import Network.MQTT.TopicName (TopicName)

-- Payload ---------------------------------------------------------------------

-- | Application message body. May be empty.
newtype Payload = Payload
  { getPayload :: ByteString }
  deriving newtype (Eq, Ord, Show)

-- | Implemented via 'defaultPayload'.
--
-- @since 1.0.0
instance Default Payload where
  def = defaultPayload


-- Payload - Basic Operations --------------------------------------------------

defaultPayload :: Payload
defaultPayload = Payload { getPayload = mempty }

-- Message ---------------------------------------------------------------------

-- | An application message. Also used for the Will message in CONNECT.
data Message props = Message
  { messageTopic :: TopicName
    -- ^ topic the message is published to
  , messagePayload :: Payload
    -- ^ application data
  , messageQoS :: QoS
    -- ^ delivery guarantee
  , messageRetain :: Bool
    -- ^ whether the server keeps this as the retained message for the topic
  , messageProperties :: props
    -- ^ the properties of the packet the message travels in
  }
  deriving stock (Eq, Ord, Show)

