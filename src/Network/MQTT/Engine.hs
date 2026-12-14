module Network.MQTT.Engine
  (
    Engine (..),
    defaultEngine,
    step,
    AuthExchange (..),
    AuthKind (..),
    AuthTurn (..),
    ConnState (..),
    InFlight (..),
    Hold (..),
    Timers (..),
    Stage (..),
    FlightTotals (..),
    flightTotals,
    quotaLeft,
    Negotiated (..),
    PublishWait (..),
    SavedFlow (..),
    savedFlows,
    Snapshot (..),
    snapshot,
    restoredEngine,
    forgetInbound,
    sessionOutlives,
    SessionState (..),
    PendingAck (..),
    WaitingPublish (..),
    WaitingRequest (..)
  )
where

import Control.Monad (when)
import Control.Monad.Trans.RWS.Strict (get, gets, runRWS)
import Data.Maybe (isJust)
import Nanotime (MonoTime)

import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Engine.Auth (receiveAuth, startReauth, stepAuthAnswer,
                                 stepAuthFailed)
import Network.MQTT.Engine.Close (closeWith, onEncodeFailed, onMalformed,
                                  onOversized, onTransportFailed, protocolError,
                                  startDisconnect)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Connect (receiveConnAck, startConnect)
import Network.MQTT.Engine.Inbound (receivePubRel, receivePublish, stepEnqueued)
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Keepalive (stepTick)
import Network.MQTT.Engine.Outbound (drainWaiting, receivePubAck,
                                     receivePubComp, receivePubRec,
                                     receiveSubAck, receiveUnsubAck,
                                     startPublish, startRequest)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.Session (SavedFlow (..), Snapshot (..),
                                    forgetInbound, restoredEngine, savedFlows,
                                    sessionOutlives, snapshot)
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (AckProperties (..), SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Property (ReasonString (..))

-- | The engine's transition for one input at this time, in the order the
-- runtime must carry out its outputs.
step :: Config -> MonoTime -> Input -> Engine -> (Engine, [Output])
step config now input engine = (engine', outputs)
  where
    ((), engine', outputs) = runRWS (dispatch input) config engine {engineClock = now}

dispatch :: Input -> Transition ()
dispatch Oversized = onOversized
dispatch (Malformed err) = onMalformed err
dispatch (Command command) = dispatchCommand command
dispatch (Received packet) = receivePacket packet
dispatch (TransportFailed err) = onTransportFailed err
dispatch (EncodeFailed err) = onEncodeFailed err
dispatch (Enqueued packetId) = stepEnqueued packetId
dispatch (AuthAnswer answer) = stepAuthAnswer answer
dispatch (AuthFailed failure) = stepAuthFailed failure
dispatch ReadPaused = update (adjustTimers (\timers -> timers {timersReadPaused = True}))
dispatch ReadResumed = update resumeReading
dispatch Tick = stepTick

dispatchCommand :: Command -> Transition ()
dispatchCommand (CmdPublish requestId message) =
  startPublish requestId message
dispatchCommand (CmdSubscribe requestId subscriptions properties) =
  startRequest (WaitingSubscribe requestId subscriptions properties)
dispatchCommand (CmdUnsubscribe requestId filters properties) =
  startRequest (WaitingUnsubscribe requestId filters properties)
dispatchCommand (CmdReauthenticate requestId auth) =
  startReauth requestId auth
dispatchCommand (CmdDisconnect requestId disconnect) =
  startDisconnect requestId disconnect
dispatchCommand (CmdConnect requestId connect) = do
  engine <- get
  if live engine
    then complete requestId (LocalFailure AlreadyConnected)
    else startConnect requestId connect

receivePacket :: Packet -> Transition ()
receivePacket packet = do
  engine <- get
  when (live engine) (update heard)
  if live engine && negotiatedProblemInfoOff (engineNegotiated engine) && carriesReasonText packet
    then protocolError ReasonStringWithRequestProblemInfoZero
    else dispatchReceived packet

carriesReasonText :: Packet -> Bool
carriesReasonText packet =
  case packet of
    PubAckPacket ack        -> ackText ack
    PubRecPacket ack        -> ackText ack
    PubRelPacket ack        -> ackText ack
    PubCompPacket ack       -> ackText ack
    SubAckPacket subAck     -> ackText subAck
    UnsubAckPacket unsubAck -> ackText unsubAck
    AuthPacket auth         -> authText (authProperties auth)
    _                       -> False
  where
    ackText ack = hasText (getReasonString (propReasonString (ackProperties ack))) (propUserProperties (ackProperties ack))
    authText properties =
      hasText (getReasonString (Auth.propReasonString properties)) (Auth.propUserProperties properties)
    hasText reasonString userProperties = isJust reasonString || not (null userProperties)

dispatchReceived :: Packet -> Transition ()
dispatchReceived packet = do
  state <- gets engineConnState
  case state of
    Idle -> pure ()
    Connecting ->
      case packet of
        ConnAckPacket connAck -> receiveConnAck connAck >> drainWaiting
        AuthPacket auth       -> receiveAuth auth
        _                     -> protocolError PacketBeforeConnAck
    Connected ->
      case packet of
        PingRespPacket -> update (adjustTimers (\timers -> timers {timersPingSent = Nothing}))
        DisconnectPacket disconnect -> closeWith (ClosedByServer disconnect)
        PublishPacket publish -> receivePublish publish
        PubAckPacket ack -> receivePubAck ack
        PubRecPacket ack -> receivePubRec ack
        PubRelPacket ack -> receivePubRel ack
        PubCompPacket ack -> receivePubComp ack
        SubAckPacket subAck -> receiveSubAck subAck
        UnsubAckPacket unsubAck -> receiveUnsubAck unsubAck
        AuthPacket auth -> receiveAuth auth
        ConnAckPacket _ -> protocolError SecondConnAck
        ConnectPacket _ -> protocolError ConnectFromServer
        SubscribePacket _ -> protocolError SubscribeFromServer
        UnsubscribePacket _ -> protocolError UnsubscribeFromServer
        PingReqPacket -> protocolError PingReqFromServer
