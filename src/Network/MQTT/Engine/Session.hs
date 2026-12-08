module Network.MQTT.Engine.Session
  (
    endSession,
    discardSession,
    sessionOutlives,
    SavedFlow (..),
    savedFlows,
    restoredEngine
  )
where

import Data.Foldable (toList)
import Data.Maybe (mapMaybe)
import Data.Sequence qualified as Seq
import Data.Set qualified as Set
import Data.Word (Word32)

import Network.MQTT.ClientId (ClientId)
import Network.MQTT.Engine.Expiry (ageMessage, remainingExpiry)
import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.State
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.ProtocolVersion (ProtocolVersion)

endSession :: Engine -> Engine
endSession engine
  | engineConnState engine == Connected && not (sessionOutlives engine) = discardSession engine
  | otherwise = engine

sessionOutlives :: Engine -> Bool
sessionOutlives engine = engineSessionExpiry engine > 0

discardSession :: Engine -> Engine
discardSession engine =
  (forgetFlows engine)
    { engineQuotaHeld = mempty
    , engineAliasSend = mempty
    , engineAliasReceive = mempty
    , engineHasSession = False
    }

data SavedFlow
  = SavedPublish Bool PacketId Publish
  | SavedRelease PacketId
  deriving stock (Eq, Show)

savedFlows :: Engine -> [SavedFlow]
savedFlows engine = mapMaybe saved (toList (engineInFlight engine))
  where
    saved inFlight =
      case inFlight of
        AwaitingPuback _ packetId publish requested -> publishFlow False packetId publish requested
        AwaitingPubrec _ packetId publish requested -> publishFlow True packetId publish requested
        AwaitingPubcomp _ packetId -> Just (SavedRelease packetId)

    publishFlow awaitingRec packetId publish requested =
      (\message -> SavedPublish awaitingRec packetId publish {publishMessage = message})
        <$> ageMessage awaitingRec (remainingExpiry engine requested) (publishMessage publish)

restoredEngine :: ProtocolVersion -> ClientId -> Word32 -> MonoTime -> [RequestId] -> [SavedFlow] -> [PacketId] -> Engine
restoredEngine version clientId expiry restoredAt requests flows inbound =
  (newEngine version)
    { engineInFlight = Seq.fromList (zipWith inFlightOf requests flows)
    , engineInboundQoS2 = Set.fromList inbound
    , engineSessionClientId = Just clientId
    , engineSessionExpiry = expiry
    , engineHasSession = True
    }
  where
    inFlightOf requestId flow =
      case flow of
        SavedPublish False packetId publish -> AwaitingPuback requestId packetId publish (Just restoredAt)
        SavedPublish True packetId publish -> AwaitingPubrec requestId packetId publish (Just restoredAt)
        SavedRelease packetId -> AwaitingPubcomp requestId packetId
