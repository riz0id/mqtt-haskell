-- | The MQTT control packet model, shared by both protocol versions.
--
-- Fields that exist only in MQTT 5.0 are empty (or zero) when the packet is
-- used with MQTT 3.1.1. The codec enforces that, and the version it encodes
-- for decides which result type a packet carries.
module Network.MQTT.Packet
  ( -- * Packet
    Packet (..)
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data)
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Packet.Ack (Ack, SubAck, UnsubAck)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.ConnAck (ConnAck)
import Network.MQTT.Packet.Connect (Connect)
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.Packet.Publish (Publish)
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..))

-- Packet ----------------------------------------------------------------------

-- | Every control packet. Constructors carry a @Packet@ suffix because the
-- record types above share their names.
data Packet
  = ConnectPacket Connect
  | ConnAckPacket ConnAck
  | PublishPacket Publish
  | PubAckPacket Ack
  | PubRecPacket Ack
  | PubRelPacket Ack
  | PubCompPacket Ack
  | SubscribePacket Subscribe
  | SubAckPacket SubAck
  | UnsubscribePacket Unsubscribe
  | UnsubAckPacket UnsubAck
  | PingReqPacket
  | PingRespPacket
  | DisconnectPacket Disconnect
  | AuthPacket Auth
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)
