module Network.MQTT.Message
  ( -- * Payload
    Payload (..),
    -- * Message
    Message (..)
  )
where

import Data.ByteString (ByteString)

import Network.MQTT.QoS (QoS)
import Network.MQTT.TopicName (TopicName)

-- Payload ---------------------------------------------------------------------

-- | Application message body. May be empty.
newtype Payload = Payload
  { getPayload :: ByteString }
  deriving stock (Eq, Show)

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
  deriving stock (Eq, Show)
