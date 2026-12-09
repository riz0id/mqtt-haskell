module Network.MQTT.Engine.Session
  (
    endSession,
    discardSession,
    sessionOutlives,
    PublishWait (..),
    SavedFlow (..),
    savedFlows,
    restoredEngine,
    forgetInbound
  )
where

import Data.Foldable (toList)
import Data.Maybe (mapMaybe)
import Data.Sequence qualified as Seq
import Data.Set qualified as Set
import Data.Word (Word32)

import Network.MQTT.ClientId (ClientId)
import Network.MQTT.Engine.Expiry (ageMessage, expiryDeadline, remainingExpiry)
import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.State
import Network.MQTT.Message (Message)
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties)
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.ProtocolVersion (ProtocolVersion)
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
      case (flightRequestId inFlight, flightStage inFlight) of
        (Just _, AwaitingPuback message deadline) -> publishFlow AwaitingAck packetId message deadline
        (Just _, AwaitingPubrec message deadline) -> publishFlow AwaitingRec packetId message deadline
        (_, AwaitingPubcomp) -> Just (SavedRelease packetId)
        _ -> Nothing
      where
        packetId = flightPacketId inFlight

    publishFlow :: PublishWait -> PacketId -> Message PublishProperties -> Maybe MonoTime -> Maybe SavedFlow
    publishFlow wait packetId message deadline =
      ( \aged ->
          SavedPublish wait packetId Publish {publishDup = False, publishPacketId = Just packetId, publishMessage = aged}
      )
        <$> ageMessage (wait == AwaitingRec) (remainingExpiry engine deadline) message

restoredEngine :: ProtocolVersion -> ClientId -> Word32 -> MonoTime -> [RequestId] -> [SavedFlow] -> [PacketId] -> Engine
restoredEngine version clientId expiry restoredAt requests flows inbound =
  (setFlights (Seq.fromList (zipWith inFlightOf requests flows)) defaultEngine)
    { engineVersion = version
    , engineInboundQoS2 = Set.fromList inbound
    , engineSession =
        def
          { sessionClientId = Just clientId
          , sessionExpiry = expiry
          , sessionExists = True
          }
    }
  where
    inFlightOf :: RequestId -> SavedFlow -> InFlight
    inFlightOf requestId flow =
      case flow of
        SavedPublish AwaitingRec packetId publish -> restored requestId packetId (AwaitingPubrec (publishMessage publish) (deadlineOf publish))
        SavedPublish AwaitingAck packetId publish -> restored requestId packetId (AwaitingPuback (publishMessage publish) (deadlineOf publish))
        SavedRelease packetId -> restored requestId packetId AwaitingPubcomp

    deadlineOf :: Publish -> Maybe MonoTime
    deadlineOf publish = expiryDeadline (Just restoredAt) (publishMessage publish)

    restored :: RequestId -> PacketId -> Stage -> InFlight
    restored requestId packetId stage =
      InFlight
        { flightRequestId = Just requestId,
          flightPacketId = packetId,
          flightStage = stage,
          flightHoldsQuota = False
        }

-- | Forget inbound QoS 2 messages by their identifiers: the next PUBLISH
-- with one of them is a new message.
forgetInbound :: [PacketId] -> Engine -> Engine
forgetInbound packetIds engine =
  engine {engineInboundQoS2 = foldr Set.delete (engineInboundQoS2 engine) packetIds}
