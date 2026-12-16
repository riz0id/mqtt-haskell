module Network.MQTT.Engine.Session
  (
    endSession,
    discardSession,
    sessionOutlives,
    SavedFlow (..),
    savedFlows,
    Snapshot (..),
    snapshot,
    restoredEngine,
    forgetInbound
  )
where

import Control.DeepSeq (NFData)
import Control.Monad (guard)
import Data.Data (Data)
import Data.Default (Default (..))
import Data.Foldable (toList)
import Data.IntMap.Strict qualified as IntMap
import Data.Maybe (mapMaybe)
import Data.Set qualified as Set
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Nanotime (MonoTime)

import Network.MQTT.Core (ClientId, PacketId, ProtocolVersion)
import Network.MQTT.Engine.Expiry (ageSent, expiryDeadline, remainingExpiry)
import Network.MQTT.Engine.State
import Network.MQTT.Message (Message)
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.Property (SessionExpiryInterval (..))
import Network.MQTT.Topic (Topic)

endSession :: Engine -> Engine
endSession engine
  | engineConnState engine == Connected && not (sessionOutlives engine) = discardSession engine
  | otherwise = engine

sessionOutlives :: Engine -> Bool
sessionOutlives engine = sessionExpiry (engineSession engine) /= SessionEndsOnClose

discardSession :: Engine -> Engine
discardSession engine =
  (forgetFlows engine)
    { engineAliasSend = mempty
    , engineAliasReceive = mempty
    , engineSession = (engineSession engine) {sessionExists = False}
    }

-- | An outbound flow of a session: a PUBLISH with its message, or the
-- PUBREL of one the server has received.
data SavedFlow
  = SavedPublish PublishWait PacketId (Message Topic PublishProperties)
  | SavedRelease PacketId
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

savedFlows :: Engine -> [SavedFlow]
savedFlows engine = mapMaybe saved (toList (engineInFlight engine))
  where
    saved :: InFlight -> Maybe SavedFlow
    saved inFlight =
      case flightStage inFlight of
        Published wait message deadline
          | flightHold inFlight /= Dropped ->
              SavedPublish wait packetId <$> ageSent wait (remainingExpiry engine deadline) message
        AwaitingPubcomp -> Just (SavedRelease packetId)
        _ -> Nothing
      where
        packetId :: PacketId
        packetId = flightPacketId inFlight

-- | The session state that outlives a connection.
data Snapshot = Snapshot
  { snapshotClientId :: ClientId
  , snapshotExpiry   :: SessionExpiryInterval
  , snapshotFlows    :: [SavedFlow]
  , snapshotInbound  :: [PacketId]
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | The session to keep, when the engine holds one that outlives its
-- connection.
snapshot :: Engine -> Maybe Snapshot
snapshot engine = do
  guard (sessionExists session && sessionOutlives engine)
  clientId <- sessionClientId session
  pure
    Snapshot
      { snapshotClientId = clientId
      , snapshotExpiry = sessionExpiry session
      , snapshotFlows = savedFlows engine
      , snapshotInbound = Set.toList (engineInboundQoS2 engine)
      }
  where
    session :: SessionState
    session = engineSession engine

-- | The engine that holds this session, restored at this time. Nobody waits
-- for its publishes, so they have no request.
restoredEngine :: ProtocolVersion -> MonoTime -> Snapshot -> Engine
restoredEngine version restoredAt snap =
  (setFlights (IntMap.fromDistinctAscList (zip [0 ..] (map inFlightOf (snapshotFlows snap)))) defaultEngine)
    { engineVersion = version
    , engineInboundQoS2 = Set.fromList (snapshotInbound snap)
    , engineSession =
        def
          { sessionClientId = Just (snapshotClientId snap)
          , sessionExpiry = snapshotExpiry snap
          , sessionExists = True
          }
    }
  where
    inFlightOf :: SavedFlow -> InFlight
    inFlightOf flow =
      case flow of
        SavedPublish wait packetId message -> restored packetId (Published wait message (expiryDeadline restoredAt message))
        SavedRelease packetId -> restored packetId AwaitingPubcomp

    restored :: PacketId -> Stage -> InFlight
    restored packetId stage =
      InFlight
        { flightRequestId = Nothing,
          flightPacketId = packetId,
          flightStage = stage,
          flightHold = NotHolding
        }

-- | Forget inbound QoS 2 messages by their identifiers: the next PUBLISH
-- with one of them is a new message.
forgetInbound :: [PacketId] -> Engine -> Engine
forgetInbound packetIds engine =
  engine {engineInboundQoS2 = foldr Set.delete (engineInboundQoS2 engine) packetIds}
