module Network.MQTT.Engine.Session
  (
    endSession,
    discardSession,
    sessionOutlives,
    PublishWait (..),
    SavedFlow (..),
    savedFlows,
    Snapshot (..),
    snapshot,
    restoredEngine,
    forgetInbound
  )
where

import Control.Monad (guard)
import Data.Foldable (toList)
import Data.Maybe (mapMaybe)
import Data.Sequence qualified as Seq
import Data.Set qualified as Set
import Data.Word (Word32)
import Nanotime (MonoTime)

import Network.MQTT.Core (ClientId, PacketId, ProtocolVersion)
import Network.MQTT.Engine.Expiry (ageMessage, expiryDeadline, remainingExpiry)
import Network.MQTT.Engine.State
import Network.MQTT.Message (Message)
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties)
import Data.Default (Default(..))

endSession :: Engine -> Engine
endSession engine
  | engineConnState engine == Connected && not (sessionOutlives engine) = discardSession engine
  | otherwise = engine

sessionOutlives :: Engine -> Bool
sessionOutlives engine = sessionExpiry (engineSession engine) > 0

discardSession :: Engine -> Engine
discardSession engine =
  (forgetFlows engine)
    { engineAliasSend = mempty
    , engineAliasReceive = mempty
    , engineSession = (engineSession engine) {sessionExists = False}
    }

data PublishWait = AwaitingAck | AwaitingRec
  deriving stock (Eq, Show)

data SavedFlow
  = SavedPublish PublishWait PacketId Publish
  | SavedRelease PacketId
  deriving stock (Eq, Show)

savedFlows :: Engine -> [SavedFlow]
savedFlows engine = mapMaybe saved (toList (engineInFlight engine))
  where
    saved :: InFlight -> Maybe SavedFlow
    saved inFlight =
      case flightStage inFlight of
        AwaitingPuback message deadline | kept -> publishFlow AwaitingAck packetId message deadline
        AwaitingPubrec message deadline | kept -> publishFlow AwaitingRec packetId message deadline
        AwaitingPubcomp -> Just (SavedRelease packetId)
        _ -> Nothing
      where
        packetId :: PacketId
        packetId = flightPacketId inFlight

        kept :: Bool
        kept = not (flightDropped inFlight)

    publishFlow :: PublishWait -> PacketId -> Message PublishProperties -> Maybe MonoTime -> Maybe SavedFlow
    publishFlow wait packetId message deadline =
      ( \aged ->
          SavedPublish wait packetId Publish {publishDup = False, publishPacketId = Just packetId, publishMessage = aged}
      )
        <$> ageMessage (wait == AwaitingRec) (remainingExpiry engine deadline) message

-- | The session state that outlives a connection.
data Snapshot = Snapshot
  { snapshotClientId :: ClientId
  , snapshotExpiry :: Word32
  , snapshotFlows :: [SavedFlow]
  , snapshotInbound :: [PacketId]
  }
  deriving stock (Eq, Show)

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
  (setFlights (Seq.fromList (map inFlightOf (snapshotFlows snap))) defaultEngine)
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
        SavedPublish AwaitingRec packetId publish -> restored packetId (AwaitingPubrec (publishMessage publish) (deadlineOf publish))
        SavedPublish AwaitingAck packetId publish -> restored packetId (AwaitingPuback (publishMessage publish) (deadlineOf publish))
        SavedRelease packetId -> restored packetId AwaitingPubcomp

    deadlineOf :: Publish -> Maybe MonoTime
    deadlineOf publish = expiryDeadline restoredAt (publishMessage publish)

    restored :: PacketId -> Stage -> InFlight
    restored packetId stage =
      InFlight
        { flightRequestId = Nothing,
          flightPacketId = packetId,
          flightStage = stage,
          flightHoldsQuota = False,
          flightDropped = False
        }

-- | Forget inbound QoS 2 messages by their identifiers: the next PUBLISH
-- with one of them is a new message.
forgetInbound :: [PacketId] -> Engine -> Engine
forgetInbound packetIds engine =
  engine {engineInboundQoS2 = foldr Set.delete (engineInboundQoS2 engine) packetIds}
