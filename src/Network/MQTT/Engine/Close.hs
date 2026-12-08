{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Engine.Close
  (
    closeWith,
    closeWithDisconnect,
    closeProtocolError,
    closeConnAckError,
    protocolError,
    startDisconnect,
    onMalformed,
    onOversized,
    onTransportFailed
  )
where

import Control.Monad (when)
import Control.Monad.Trans.RWS.Strict (get, put, tell)
import Data.Sequence qualified as Seq
import Data.Text (Text)

import Network.MQTT.Codec (DecodeError (..), ErrorClass (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.Session (endSession)
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.ReasonCode
  ( ReasonCode,
    clientDisconnectReason,
    reasonMalformedPacket,
    reasonPacketTooLarge,
    reasonProtocolError,
    reasonTopicAliasInvalid
  )

closeWith :: CloseReason -> Transition ()
closeWith reason = do
  engine <- get
  mapM_ (\requestId -> complete requestId (LocalFailure NotConnected)) (engineConnectRequest engine)
  abandonSubRequests
  update (\e -> (toIdle (endSession e)) {engineConnectRequest = Nothing})
  tell [Close reason]

closeWithDisconnect :: Bool -> ReasonCode -> CloseReason -> Transition ()
closeWithDisconnect sendDisconnect code reason = do
  when sendDisconnect (send (DisconnectPacket (disconnectWith code)))
  closeWith reason

closeProtocolError :: ReasonCode -> Text -> Transition ()
closeProtocolError code detail = do
  engine <- get
  closeWithDisconnect
    (engineVersion engine == MQTT50 && engineConnState engine == Connected)
    code
    (ClosedProtocolError code detail)

closeConnAckError :: Text -> Transition ()
closeConnAckError detail = do
  engine <- get
  closeWithDisconnect
    (engineVersion engine == MQTT50)
    reasonProtocolError
    (ClosedProtocolError reasonProtocolError detail)

protocolError :: Text -> Transition ()
protocolError = closeProtocolError reasonProtocolError

-- | Fail the outstanding subscribe, unsubscribe, publish and re-authentication
-- requests, which cannot finish on a closed connection.
abandonSubRequests :: Transition ()
abandonSubRequests = do
  engine <- get
  let subscribes, flights :: Seq.Seq InFlight
      (subscribes, flights) = Seq.partition ((`elem` [SubackStage, UnsubackStage]) . stageKind . flightStage) (engineInFlight engine)
      publishes, others :: Seq.Seq Waiting
      (publishes, others) = Seq.partition isWaitingPublish (engineWaiting engine)
  put
    ( engine
        { engineInFlight = flights,
          engineWaiting = publishes,
          engineAuthExchange = NoExchange,
          engineAuthPending = False
        }
    )
  mapM_ (\flight -> complete (flightRequestId flight) (LocalFailure NotConnected)) subscribes
  mapM_ (\w -> complete (waitingRequestId w) (LocalFailure NotConnected)) others
  case engineAuthExchange engine of
    ReauthExchange requestId -> complete requestId (LocalFailure NotConnected)
    _ -> pure ()

startDisconnect :: RequestId -> Disconnect -> Transition ()
startDisconnect requestId disconnect = do
  engine <- get
  case engineConnState engine of
    Connected
      | engineVersion engine == MQTT50, not (clientDisconnectReason reason) ->
          refuse (InvalidDisconnectReason reason)
      | Just err <- checkOutbound engine (DisconnectPacket disconnect) -> refuse err
      | otherwise -> do
          send (DisconnectPacket disconnect)
          complete requestId DisconnectDone
          abandonSubRequests
          update (\e -> (resetTimers (endSession e)) {engineConnState = Disconnecting})
          tell [Close ClosedByUser]
    Connecting -> do
      complete requestId DisconnectDone
      closeWith ClosedByUser
    Idle -> complete requestId DisconnectDone
    Disconnecting -> complete requestId DisconnectDone
  where
    reason = disconnectReason disconnect
    refuse err = complete requestId (LocalFailure err)

onMalformed :: DecodeError -> Transition ()
onMalformed err = do
  engine <- get
  when (live engine) (closeProtocolError (classReason (decodeErrorClass err)) (decodeErrorDetail err))
  where
    classReason MalformedPacket = reasonMalformedPacket
    classReason ProtocolError = reasonProtocolError
    classReason TopicAliasInvalid = reasonTopicAliasInvalid

onOversized :: Transition ()
onOversized = do
  engine <- get
  when
    (live engine)
    (closeProtocolError reasonPacketTooLarge "inbound packet larger than our Maximum Packet Size")

onTransportFailed :: IOError -> Transition ()
onTransportFailed err = do
  engine <- get
  if live engine
    then closeWith (ClosedTransport err)
    else put (toIdle engine)
