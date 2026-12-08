{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Engine.Connect
  ( startConnect,
    receiveConnAck
  )
where

import Control.Monad (forM_)
import Control.Monad.Trans.RWS.Strict (get, put)
import Data.Foldable (toList)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word32)

import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Engine.Close (closeConnAckError, closeWith)
import Network.MQTT.Engine.Outbound (resumeSession)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.Session (discardSession)
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Connect (Connect (..), ConnectProperties (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckProperties, ConnAckResult (..), ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as CA
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.Property (KeepAlive (..), ReceiveMaximum (..), SessionExpiryInterval (..), packetSizeToWord32)
import Network.MQTT.ReasonCode (getReasonCode)

startConnect :: RequestId -> Connect -> Transition ()
startConnect requestId connect = do
  engine <- get
  put (connectingState requestId connect engine)
  send (ConnectPacket connect)

-- | The engine once a CONNECT is sent, before the CONNACK.
connectingState :: RequestId -> Connect -> Engine -> Engine
connectingState requestId connect engine =
  session
    { engineConnState = Connecting
    , engineConnectRequest = Just requestId
    , engineCleanStart = connectCleanStart connect
    , engineNegotiated =
        initialNegotiated
          { negotiatedKeepAlive = getKeepAlive (connectKeepAlive connect)
          , negotiatedReceiveMaxPacket = packetSizeToWord32 (propMaximumPacketSize properties)
          , negotiatedReceiveAliasMax = propTopicAliasMaximum properties
          , negotiatedReceiveQuota = getReceiveMaximum (propReceiveMaximum properties)
          , negotiatedAuthMethod = textToMaybe (propAuthenticationMethod properties)
          , negotiatedProblemInfoOff = not (propRequestProblemInformation properties)
          }
    , engineQuota = defaultReceiveMaximum
    , engineQuotaHeld = mempty
    , engineInboundUnacked = mempty
    , engineAliasSend = mempty
    , engineAliasReceive = mempty
    , engineAckQueue = mempty
    , engineLastSent = engineClock engine
    , enginePingSent = Nothing
    , engineSessionClientId =
        if Text.null (getClientId (connectClientId connect))
          then Nothing
          else Just (connectClientId connect)
    , engineSessionExpiry = sessionExpiryOf connect
    , engineAccepted = False
    , engineAuthExchange = exchange
    , engineAuthPending = False
    }
  where
    properties = connectProperties connect
    session
      | connectCleanStart connect = discardSession engine
      | otherwise = engine
    exchange
      | engineVersion engine == MQTT50
      , isJust (textToMaybe (propAuthenticationMethod properties)) =
          ConnectExchange
      | otherwise = NoExchange

sessionExpiryOf :: Connect -> Word32
sessionExpiryOf connect
  | connectVersion connect == MQTT50 = getSessionExpiryInterval (propSessionExpiryInterval (connectProperties connect))
  | connectCleanStart connect = 0
  | otherwise = maxBound

receiveConnAck :: ConnAck -> Transition ()
receiveConnAck connAck = do
  engine <- get
  let result = connAckResult connAck
      properties = connAckProperties connAck
      serverMethod = textToMaybe (CA.propAuthenticationMethod properties)
  forM_ (engineConnectRequest engine) (\requestId -> complete requestId (ConnectResult connAck))
  put (engine {engineConnectRequest = Nothing})
  if
    | not (accepted result), not (invalidConnAckCode result) ->
        closeWith (ClosedRefused connAck)
    | invalidConnAckCode result ->
        closeConnAckError "CONNACK reason code from 0x01 to 0x7F"
    | Just problem <- connAckPropertyError properties ->
        closeConnAckError problem
    | Just method <- negotiatedAuthMethod (engineNegotiated engine), serverMethod /= Just method ->
        closeConnAckError "CONNACK without the CONNECT's Authentication Method"
    | Nothing <- negotiatedAuthMethod (engineNegotiated engine), Just _ <- serverMethod ->
        closeConnAckError "CONNACK with an Authentication Method the CONNECT did not have"
    | connAckSessionPresent connAck && engineCleanStart engine ->
        closeConnAckError "Session Present 1 after a clean-session CONNECT"
    | connAckSessionPresent connAck && not (engineHasSession engine) ->
        closeConnAckError "Session Present 1 but the client has no session state"
    | connAckSessionPresent connAck -> do
        put (connectedState connAck engine)
        resumeSession
    | otherwise -> do
        put (forgetFlows (connectedState connAck engine))
        forM_ (toList (engineInFlight engine)) $ \inFlight ->
          complete (inFlightRequest inFlight) (LocalFailure SessionDiscarded)

-- | The engine once the CONNACK is accepted: connected, with the limits the
-- server states.
connectedState :: ConnAck -> Engine -> Engine
connectedState connAck engine =
  answering
    { engineConnState = Connected
    , engineHasSession = True
    , engineAccepted = True
    , engineSessionClientId =
        maybe
          (engineSessionClientId answering)
          (Just . ClientId)
          (textToMaybe (CA.propAssignedClientIdentifier properties))
    , engineNegotiated = serverLimits (serverKeepAlive (engineNegotiated engine))
    , engineQuota = serverReceiveMax
    , engineQuotaHeld = mempty
    , engineAuthExchange = NoExchange
    , engineAuthPending = False
    }
  where
    properties = connAckProperties connAck
    answering = engine {engineConnectRequest = Nothing}

    serverKeepAlive negotiated
      | keepAlive == KeepAliveDisabled = negotiated
      | otherwise = negotiated {negotiatedKeepAlive = getKeepAlive keepAlive}
      where
        keepAlive = CA.propServerKeepAlive properties

    serverLimits negotiated =
      negotiated
        { negotiatedSendMaxPacket = packetSizeToWord32 (CA.propMaximumPacketSize properties)
        , negotiatedSendAliasMax = CA.propTopicAliasMaximum properties
        , negotiatedMaxQoS = CA.propMaximumQoS properties
        , negotiatedRetainAvailable = CA.propRetainAvailable properties
        , negotiatedWildcardAvailable = CA.propWildcardSubscriptionAvailable properties
        , negotiatedSharedAvailable = CA.propSharedSubscriptionAvailable properties
        , negotiatedSubIdAvailable = CA.propSubscriptionIdentifierAvailable properties
        , negotiatedServerReceiveMax = serverReceiveMax
        }

    serverReceiveMax = getReceiveMaximum (CA.propReceiveMaximum properties)

connAckPropertyError :: ConnAckProperties -> Maybe Text
connAckPropertyError properties
  | getReceiveMaximum (CA.propReceiveMaximum properties) == 0 = Just "Receive Maximum 0 in CONNACK"
  | otherwise = Nothing

accepted :: ConnAckResult -> Bool
accepted (ConnAckV311 ReturnAccepted) = True
accepted (ConnAckV311 _) = False
accepted (ConnAckV50 code) = getReasonCode code == 0x00

invalidConnAckCode :: ConnAckResult -> Bool
invalidConnAckCode (ConnAckV50 code) = getReasonCode code > 0x00 && getReasonCode code < 0x80
invalidConnAckCode (ConnAckV311 _) = False
