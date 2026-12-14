{-# LANGUAGE MultiWayIf #-}

module Network.MQTT.Engine.Connect
  ( startConnect,
    receiveConnAck
  )
where

import Control.Monad (forM_)
import Control.Monad.Trans.RWS.Strict (get, put)
import Data.Default (Default (..))
import Data.Foldable (toList)
import Data.Maybe (fromMaybe)
import Data.Text qualified as Text

import Network.MQTT.Core (ProtocolVersion (..), nullClientId)
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Engine.Close (closeConnAckError, closeWith)
import Network.MQTT.Engine.Outbound (resumeSession)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.Session (discardSession)
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckProperties,
                                    ConnAckResult (..), ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as CA
import Network.MQTT.Packet.Connect (Connect (..), ConnectProperties (..))
import Network.MQTT.Property (Authentication (..), SessionExpiryInterval (..),
                              TopicAliasMaximum (..))
import Network.MQTT.ReasonCode (ReasonCode (..), reasonIsFailure)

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
            { negotiatedKeepAlive = connectKeepAlive connect
            , negotiatedReceiveMaxPacket = propMaximumPacketSize properties
            , negotiatedReceiveAliasMax = getTopicAliasMaximum (propTopicAliasMaximum properties)
            , negotiatedReceiveQuota = propReceiveMaximum properties
            , negotiatedAuthMethod = propAuthenticationMethod (propAuthentication properties)
            , negotiatedProblemInfoOff = not (propRequestProblemInformation properties)
            , negotiatedConnectExpiry = propSessionExpiryInterval properties
            }
      , engineInboundUnacked = mempty
      , engineAliasSend = mempty
      , engineAliasReceive = mempty
      , engineAckQueue = mempty
      , engineSession =
          (engineSession session)
            { sessionClientId =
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
      , not (Text.null (propAuthenticationMethod (propAuthentication properties))) =
          Exchange ConnectAuth ServerTurn
      | otherwise = NoExchange

sessionExpiryOf :: Connect -> SessionExpiryInterval
sessionExpiryOf connect
  | connectVersion connect == MQTT50 = propSessionExpiryInterval (connectProperties connect)
  | connectCleanStart connect = SessionEndsOnClose
  | otherwise = SessionNeverExpires

receiveConnAck :: ConnAck -> Transition ()
receiveConnAck connAck = do
  engine <- get

  let result :: ConnAckResult
      result = connAckResult connAck

  let properties :: ConnAckProperties
      properties = connAckProperties connAck

  -- The connect request of a CONNACK that closes the connection is failed by
  -- the close.
  let answer :: Transition ()
      answer = forM_ (engineConnectRequest engine) \requestId -> complete requestId (ConnectResult connAck)

  if
    | invalidConnAckCode result ->
        closeConnAckError ConnAckReasonCodeInvalid
    | not (accepted result) ->
        closeWith (ClosedRefused connAck)
    | propAuthenticationMethod (CA.propAuthentication properties) /= negotiatedAuthMethod (engineNegotiated engine) ->
        closeConnAckError ConnAckAuthMethodMismatch
    | connAckSessionPresent connAck && not (sessionExists (engineSession engine)) ->
        closeConnAckError SessionPresentWithoutSession
    | connAckSessionPresent connAck -> do
        answer
        put (connectedState connAck engine)
        resumeSession
    | otherwise -> do
        answer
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
    , engineConnectRequest = Nothing
    , engineSession =
        session
          { sessionExists = True
          , sessionAccepted = True
          , sessionExpiry = fromMaybe (sessionExpiry session) (CA.propSessionExpiryInterval properties)
          , sessionClientId =
              if nullClientId (CA.propAssignedClientIdentifier properties)
                then sessionClientId session
                else Just (CA.propAssignedClientIdentifier properties)
          }
    , engineNegotiated =
        negotiated
          { negotiatedKeepAlive = fromMaybe (negotiatedKeepAlive negotiated) (CA.propServerKeepAlive properties)
          , negotiatedSendMaxPacket = CA.propMaximumPacketSize properties
          , negotiatedSendAliasMax = getTopicAliasMaximum (CA.propTopicAliasMaximum properties)
          , negotiatedMaxQoS = CA.propMaximumQoS properties
          , negotiatedRetainAvailable = CA.propRetainAvailable properties
          , negotiatedWildcardAvailable = CA.propWildcardSubscriptionAvailable properties
          , negotiatedSharedAvailable = CA.propSharedSubscriptionAvailable properties
          , negotiatedSubIdAvailable = CA.propSubscriptionIdentifierAvailable properties
          , negotiatedServerReceiveMax = CA.propReceiveMaximum properties
          }
    , engineAuthExchange = NoExchange
    }
  where
    properties = connAckProperties connAck
    session = engineSession engine
    negotiated = engineNegotiated engine

accepted :: ConnAckResult -> Bool
accepted (ConnAckV311 ReturnAccepted) = True
accepted (ConnAckV311 _)              = False
accepted (ConnAckV50 code)            = code == ReasonSuccess

invalidConnAckCode :: ConnAckResult -> Bool
invalidConnAckCode (ConnAckV50 code) = code /= ReasonSuccess && not (reasonIsFailure code)
invalidConnAckCode (ConnAckV311 _) = False
