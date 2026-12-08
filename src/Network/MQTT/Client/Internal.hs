module Network.MQTT.Client.Internal
  (
    Client (..)
  )
where

import Control.Concurrent.Async (Async)
import Control.Concurrent.STM (TBQueue, TMVar, TQueue, TVar)
import Data.Map.Strict (Map)
import Data.Word (Word64)

import Network.MQTT.Client.ConnectOptions (AuthHandler, Transport)
import Network.MQTT.Engine (Engine)
import Network.MQTT.Engine.Input (Input)
import Network.MQTT.Engine.Outcome (Outcome)
import Network.MQTT.Engine.Output (CloseReason)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.ProtocolVersion (ProtocolVersion)
import Network.MQTT.Session (SessionStore)

data Client = Client
  { clientEvents :: TQueue Input
  , clientPending :: TVar (Map RequestId (TMVar Outcome))
  , clientNextRequest :: TVar Word64
  , clientDelivery :: TBQueue (Message PublishProperties)
  , clientInbox :: TQueue (Maybe PacketId, Message PublishProperties)
  , clientInboxSize :: TVar Int
  , clientInboxLimit :: Int
  , clientClosed :: TVar (Maybe CloseReason)
  , clientFinished :: TMVar ()
  , clientWorkers :: TVar [Async ()]
  , clientEngineThread :: TMVar (Async ())
  , clientFinalEngine :: TMVar Engine
  , clientTransport :: Transport
  , clientVersion :: ProtocolVersion
  , clientReceiveLimit :: Maybe Int
  , clientSessionStore :: Maybe SessionStore
  , clientAuth :: Maybe AuthHandler
  }
