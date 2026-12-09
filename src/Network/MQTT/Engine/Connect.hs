{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Engine.Connect
  ( startConnect,
    receiveConnAck
  )
where

import Control.Monad (forM_)
import Control.Monad.Trans.RWS.Strict (get, gets, put)
import Data.Foldable (toList)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Word (Word32)

import Network.MQTT.Core (ClientId (..), ProtocolVersion (..), nullClientId)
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
import Network.MQTT.Property (KeepAlive (..), ReceiveMaximum (..), SessionExpiryInterval (..), packetSizeToWord32)
import Network.MQTT.ReasonCode (ReasonCode (..), reasonIsFailure)
import Data.Default (Default(..))

startConnect :: RequestId -> Connect -> Transition ()
startConnect requestId connect = do
  engine <- get
  put (connectingState requestId connect engine)
  send (ConnectPacket connect)

-- | The engine once a CONNECT is sent, before the CONNACK.
connectingState :: RequestId -> Connect -> Engine -> Engine
connectingState requestId connect engine =
  startTimers
    (setFlights (fmap released (engineInFlight session)) session)
      { engineConnState = Connecting
      , engineConnectRequest = Just requestId
      , engineNegotiated =
          def
            { negotiatedKeepAlive = getKeepAlive (connectKeepAlive connect)
            , negotiatedReceiveMaxPacket = packetSizeToWord32 (propMaximumPacketSize properties)
            , negotiatedReceiveAliasMax = propTopicAliasMaximum properties
            , negotiatedReceiveQuota = getReceiveMaximum (propReceiveMaximum properties)
            , negotiatedAuthMethod = textToMaybe (propAuthenticationMethod properties)
            , negotiatedProblemInfoOff = not (propRequestProblemInformation properties)
            , negotiatedConnectExpiry = getSessionExpiryInterval (propSessionExpiryInterval properties)
            }
      , engineInboundUnacked = mempty
      , engineAliasSend = mempty
      , engineAliasReceive = mempty
      , engineAckQueue = mempty
      , engineSession =
          (engineSession session)
            { sessionCleanStart = connectCleanStart connect
            , sessionClientId =
                if nullClientId (connectClientId connect)
                  then Nothing
                  else Just (connectClientId connect)
            , sessionExpiry = sessionExpiryOf connect
            , sessionAccepted = False
            }
      , engineAuthExchange = exchange
      }
  where
    properties = connectProperties connect
    session
      | connectCleanStart connect = discardSession engine
      | otherwise = engine

    -- No flight holds quota on a new connection.
    released :: InFlight -> InFlight
    released flight
      | flightHold flight == Holding = flight {flightHold = NotHolding}
      | otherwise = flight
    exchange
      | engineVersion engine == MQTT50
      , isJust (textToMaybe (propAuthenticationMethod properties)) =
          Exchange ConnectAuth ServerTurn
      | otherwise = NoExchange

sessionExpiryOf :: Connect -> Word32
sessionExpiryOf connect
  | connectVersion connect == MQTT50 = getSessionExpiryInterval (propSessionExpiryInterval (connectProperties connect))
  | connectCleanStart connect = 0
  | otherwise = maxBound

receiveConnAck :: ConnAck -> Transition ()
receiveConnAck connAck = do
  request <- gets engineConnectRequest
  update (\e -> e {engineConnectRequest = Nothing})
  engine <- get

  let result :: ConnAckResult
      result = connAckResult connAck

  let properties :: ConnAckProperties
      properties = connAckProperties connAck

  let serverMethod :: Maybe Text
      serverMethod = textToMaybe (CA.propAuthenticationMethod properties)

  forM_ request (\requestId -> complete requestId (ConnectResult connAck))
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
    | connAckSessionPresent connAck && sessionCleanStart (engineSession engine) ->
        closeConnAckError "Session Present 1 after a clean-session CONNECT"
    | connAckSessionPresent connAck && not (sessionExists (engineSession engine)) ->
        closeConnAckError "Session Present 1 but the client has no session state"
    | connAckSessionPresent connAck -> do
        put (connectedState connAck engine)
        resumeSession
    | otherwise -> do
        put (forgetFlows (connectedState connAck engine))
        forM_ (toList (engineInFlight engine)) \flight ->
          forM_ (flightRequestId flight) \requestId ->
            complete requestId (LocalFailure SessionDiscarded)

-- | The engine once the CONNACK is accepted: connected, with the limits the
-- server states.
connectedState :: ConnAck -> Engine -> Engine
connectedState connAck engine =
  engine
    { engineConnState = Connected
    , engineSession =
        session
          { sessionExists = True
          , sessionAccepted = True
          , sessionExpiry =
              maybe (sessionExpiry session) getSessionExpiryInterval (CA.propSessionExpiryInterval properties)
          , sessionClientId =
              maybe
                (sessionClientId session)
                (Just . ClientId)
                (textToMaybe (CA.propAssignedClientIdentifier properties))
          }
    , engineNegotiated = serverLimits (serverKeepAlive (engineNegotiated engine))
    , engineAuthExchange = NoExchange
    }
  where
    properties = connAckProperties connAck
    session = engineSession engine

    serverKeepAlive negotiated =
      maybe
        negotiated
        (\keepAlive -> negotiated {negotiatedKeepAlive = getKeepAlive keepAlive})
        (CA.propServerKeepAlive properties)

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
accepted (ConnAckV50 code) = code == ReasonSuccess

invalidConnAckCode :: ConnAckResult -> Bool
invalidConnAckCode (ConnAckV50 code) = code /= ReasonSuccess && not (reasonIsFailure code)
invalidConnAckCode (ConnAckV311 _) = False
