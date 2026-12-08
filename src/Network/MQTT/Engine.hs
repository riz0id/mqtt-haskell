{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Engine
  (
    Engine (..),
    newEngine,
    step,
    AuthExchange (..),
    ConnState (..),
    InFlight (..),
    Negotiated (..),
    SavedFlow (..),
    savedFlows,
    restoredEngine,
    sessionOutlives,
    PendingAck (..),
    SubRequest (..),
    Waiting (..)
  )
where

import Control.Monad.Trans.RWS.Strict (get, gets, runRWS)
import Data.Maybe (isJust)

import Network.MQTT.Engine.Auth (receiveAuth, startReauth, stepAuthAnswer, stepAuthFailed)
import Network.MQTT.Engine.Close
  ( closeWith,
    onMalformed,
    onOversized,
    onTransportFailed,
    protocolError,
    startDisconnect
  )
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Connect (receiveConnAck, startConnect)
import Network.MQTT.Engine.Inbound (receivePublish, receivePubRel, stepEnqueued)
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Keepalive (stepTick)
import Network.MQTT.Engine.Outbound
  ( drainWaiting,
    receivePubAck,
    receivePubComp,
    receivePubRec,
    receiveSubAck,
    receiveUnsubAck,
    startPublish,
    startRequest,
    subscribePacket,
    unsubscribePacket
  )
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Session (SavedFlow (..), restoredEngine, savedFlows, sessionOutlives)
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (AckProperties (..), SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Auth qualified as Auth

-- | The engine's transition for one input, in the order the runtime must
-- carry out its outputs.
step :: Config -> Input -> Engine -> (Engine, [Output])
step config input engine =
  let ((), engine', outputs) = runRWS (dispatch input) config engine
   in (engine', outputs)

dispatch :: Input -> Transition ()
dispatch input =
  case input of
    Command command -> dispatchCommand command
    Received packet -> receivePacket packet
    Malformed err -> onMalformed err
    Tick now -> do
      update (\engine -> engine {engineClock = Just now})
      stepTick now
    TransportFailed err -> onTransportFailed err
    Enqueued packetId -> stepEnqueued packetId
    AuthAnswer answer -> stepAuthAnswer answer
    AuthFailed detail -> stepAuthFailed detail
    Oversized -> onOversized

dispatchCommand :: Command -> Transition ()
dispatchCommand command =
  case command of
    CmdConnect requestId connect -> do
      state <- gets engineConnState
      case state of
        Idle -> startConnect requestId connect
        Disconnecting -> startConnect requestId connect
        Connecting -> alreadyConnected requestId
        Connected -> alreadyConnected requestId
    CmdPublish requestId message -> startPublish requestId message
    CmdSubscribe requestId subscriptions properties ->
      startRequest
        requestId
        (subscribePacket subscriptions properties)
        (WaitingSubscribe requestId subscriptions properties)
    CmdUnsubscribe requestId filters properties ->
      startRequest
        requestId
        (unsubscribePacket filters properties)
        (WaitingUnsubscribe requestId filters properties)
    CmdReauthenticate requestId auth -> startReauth requestId auth
    CmdDisconnect requestId disconnect -> startDisconnect requestId disconnect
  where
    alreadyConnected requestId = complete requestId (LocalFailure AlreadyConnected)

receivePacket :: Packet -> Transition ()
receivePacket packet = do
  engine <- get
  if live engine && negotiatedProblemInfoOff (engineNegotiated engine) && carriesReasonText packet
    then protocolError "Reason String or User Property with Request Problem Information 0"
    else dispatchReceived packet

carriesReasonText :: Packet -> Bool
carriesReasonText packet =
  case packet of
    PubAckPacket ack -> ackText ack
    PubRecPacket ack -> ackText ack
    PubRelPacket ack -> ackText ack
    PubCompPacket ack -> ackText ack
    SubAckPacket subAck -> ackText subAck
    UnsubAckPacket unsubAck -> ackText unsubAck
    AuthPacket auth -> authText (authProperties auth)
    _ -> False
  where
    ackText ack = hasText (propReasonString (ackProperties ack)) (propUserProperties (ackProperties ack))
    authText properties =
      hasText (Auth.propReasonString properties) (Auth.propUserProperties properties)
    hasText reasonString userProperties = isJust reasonString || not (null userProperties)

dispatchReceived :: Packet -> Transition ()
dispatchReceived packet = do
  state <- gets engineConnState
  case state of
    Idle -> pure ()
    Disconnecting -> pure ()
    Connecting ->
      case packet of
        ConnAckPacket connAck -> receiveConnAck connAck >> drainWaiting
        AuthPacket auth -> receiveAuth auth
        _ -> protocolError "packet received before CONNACK"
    Connected ->
      case packet of
        PingRespPacket -> update (\engine -> engine {enginePingSent = Nothing})
        DisconnectPacket disconnect -> closeWith (ClosedByServer disconnect)
        PublishPacket publish -> receivePublish publish
        PubAckPacket ack -> receivePubAck ack
        PubRecPacket ack -> receivePubRec ack
        PubRelPacket ack -> receivePubRel ack
        PubCompPacket ack -> receivePubComp ack
        SubAckPacket subAck -> receiveSubAck subAck
        UnsubAckPacket unsubAck -> receiveUnsubAck unsubAck
        AuthPacket auth -> receiveAuth auth
        ConnAckPacket _ -> protocolError "second CONNACK"
        ConnectPacket _ -> protocolError "CONNECT from the server"
        SubscribePacket _ -> protocolError "SUBSCRIBE from the server"
        UnsubscribePacket _ -> protocolError "UNSUBSCRIBE from the server"
        PingReqPacket -> protocolError "PINGREQ from the server"
