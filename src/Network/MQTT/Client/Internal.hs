module Network.MQTT.Client.Internal
  ( -- * Client
    Client (..),
    -- ** Basic Operations
    clientTransport,
    clientVersion,
    clientSessionStore,
    clientAuth,
    clientInboxLimit,
    clientReceiveLimit,
    deliveryCapacity,
    -- * Write
    Write (..),
  )
where

import Control.Concurrent.Async (Async)
import Control.Concurrent.STM (STM, TBQueue, TMVar, TQueue, TVar)
import Data.Map.Strict (Map)
import Data.Word (Word64)

import Network.MQTT.Client.ConnectOptions (AuthHandler, ConnectOptions (..), Transport)
import Network.MQTT.Engine (Engine)
import Network.MQTT.Engine.Input (Input)
import Network.MQTT.Engine.Outcome (Outcome)
import Network.MQTT.Engine.Output (CloseReason)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Connect (ConnectProperties (..))
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.Property (packetSizeToWord32)
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.Session (SessionStore)

-- Client ----------------------------------------------------------------------
data Client = Client
  { clientOptions :: ConnectOptions
  , clientEvents :: TQueue Input
  , clientPending :: TVar (Map RequestId (TMVar Outcome))
  , clientNextRequest :: TVar Word64
  , clientDelivery :: TBQueue (Message PublishProperties)
  , clientInbox :: TQueue (Maybe PacketId, Message PublishProperties)
  , clientInboxSize :: TVar Int
  , clientOutbox :: TQueue Write
  , clientWriterDone :: TMVar ()
  , clientClosed :: TVar (Maybe CloseReason)
  , clientEnded :: TMVar ()
  , clientFinished :: TMVar ()
  , clientWorkers :: TVar [Async ()]
  , clientStop :: TMVar ()
  , clientFinalEngine :: TMVar Engine
  }

-- Client - Basic Operations ---------------------------------------------------

clientTransport :: Client -> Transport
clientTransport = optionsTransport . clientOptions

clientVersion :: Client -> ProtocolVersion
clientVersion = optionsVersion . clientOptions

clientSessionStore :: Client -> Maybe SessionStore
clientSessionStore = optionsSessionStore . clientOptions

clientAuth :: Client -> Maybe AuthHandler
clientAuth = optionsAuth . clientOptions

clientInboxLimit :: Client -> Int
clientInboxLimit = deliveryCapacity . clientOptions

clientReceiveLimit :: Client -> Maybe Int
clientReceiveLimit client =
  case optionsVersion options of
    MQTT50 -> fromIntegral <$> packetSizeToWord32 (propMaximumPacketSize (optionsProperties options))
    MQTT311 -> Nothing
  where
    options :: ConnectOptions
    options = clientOptions client

deliveryCapacity :: ConnectOptions -> Int
deliveryCapacity options = max 1 (optionsDeliveryCapacity options)

-- Write -----------------------------------------------------------------------

-- | What the writer thread does next, in order.
data Write
  = WritePacket Packet
  | WriteDone (Bool -> STM ())
    -- ^ run once everything queued before it has been dealt with: with True
    -- when all of it was written, with False when a write failed
