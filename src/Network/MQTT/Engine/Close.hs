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
import Network.MQTT.Packet.Disconnect (Disconnect (..), DisconnectProperties (..))
import Network.MQTT.Property (SessionExpiryInterval (..))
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

-- | Fail the requests that cannot finish on a closed connection: the
-- subscribes and unsubscribes sent, every request not yet sent, and a
-- re-authentication. A publish already sent stays in flight, to be resent if
-- the session resumes.
abandonSubRequests :: Transition ()
abandonSubRequests = do
  engine <- get
  let subscribes, flights :: Seq.Seq InFlight
      (subscribes, flights) = Seq.partition ((`elem` [SubackStage, UnsubackStage]) . stageKind . flightStage) (engineInFlight engine)
  put
    ( (setFlights flights engine)
        { engineWaitingPublishes = mempty,
          engineWaitingRequests = mempty,
          engineAuthExchange = NoExchange
        }
    )
  mapM_ (mapM_ notConnected . flightRequestId) subscribes
  mapM_ (notConnected . waitingRequestId) (engineWaitingRequests engine)
  mapM_ (notConnected . waitingRequestId) (engineWaitingPublishes engine)
  case engineAuthExchange engine of
    Exchange (Reauth requestId) _ -> notConnected requestId
    _ -> pure ()
  where
    notConnected :: RequestId -> Transition ()
    notConnected requestId = complete requestId (LocalFailure NotConnected)

startDisconnect :: RequestId -> Disconnect -> Transition ()
startDisconnect requestId disconnect = do
  engine <- get
  case engineConnState engine of
    Connected
      | engineVersion engine == MQTT50, not (clientDisconnectReason reason) ->
          refuse (InvalidDisconnectReason reason)
      | engineVersion engine == MQTT50, extends engine -> refuse SessionExpiryNotAllowed
      | Just err <- checkOutbound engine (DisconnectPacket disconnect) -> refuse err
      | otherwise -> do
          send (DisconnectPacket disconnect)
          complete requestId DisconnectDone
          abandonSubRequests
          update (\e -> (resetTimers (endSession (expiring e))) {engineConnState = Disconnecting})
          tell [Close ClosedByUser]
    Connecting -> do
      complete requestId DisconnectDone
      closeWith ClosedByUser
    Idle -> complete requestId DisconnectDone
    Disconnecting -> complete requestId DisconnectDone
  where
    reason = disconnectReason disconnect
    refuse err = complete requestId (LocalFailure err)

    -- A CONNECT with a Session Expiry Interval of 0 keeps it at 0 (v5
    -- §3.14.2.2.2).
    extends :: Engine -> Bool
    extends engine =
      negotiatedConnectExpiry (engineNegotiated engine) == 0
        && any (> SessionEndsOnClose) (propSessionExpiryInterval (disconnectProperties disconnect))

    -- A Session Expiry Interval in our DISCONNECT replaces the session's (v5
    -- §3.14.2.2.2).
    expiring :: Engine -> Engine
    expiring engine =
      case propSessionExpiryInterval (disconnectProperties disconnect) of
        Just interval | engineVersion engine == MQTT50 ->
          engine {engineSession = (engineSession engine) {sessionExpiry = getSessionExpiryInterval interval}}
        _ -> engine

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
