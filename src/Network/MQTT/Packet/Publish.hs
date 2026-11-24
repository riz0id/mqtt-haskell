module Network.MQTT.Packet.Publish
  ( -- * Publish
    Publish (..)
  )
where

import Network.MQTT.Message (Message)
import Network.MQTT.PacketId (PacketId)

-- Publish ---------------------------------------------------------------------

-- | PUBLISH (v3 §3.3; v5 §3.3).
data Publish = Publish
  { publishDup :: Bool
    -- ^ set only when the packet is a redelivery
  , publishPacketId :: Maybe PacketId
    -- ^ 'Nothing' exactly when the QoS is 0
  , publishMessage :: Message
    -- ^ the message carried by the packet
  }
  deriving stock (Eq, Show)
