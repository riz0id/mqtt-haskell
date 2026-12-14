{-# LANGUAGE MultiWayIf #-}

module Network.MQTT.Engine.Auth
  ( startReauth,
    receiveAuth,
    stepAuthAnswer,
    stepAuthFailed
  )
where

import Control.Monad (when)
import Control.Monad.Trans.RWS.Strict (get, tell)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Text qualified as Text

import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Engine.Close (closeWithDisconnect, protocolError)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (AuthFailure (..), CloseReason (..),
                                   Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Auth (Auth (..), AuthProperties (..))
import Network.MQTT.Property (Authentication (..))
import Network.MQTT.ReasonCode (ReasonCode (..))

startReauth :: RequestId -> Auth -> Transition ()
startReauth requestId auth = do
  engine <- get

  let method :: Text
      method = negotiatedAuthMethod (engineNegotiated engine)

  let packet :: Packet
      packet = AuthPacket (authWith ReasonReAuthenticate method auth)

  if
    | engineConnState engine /= Connected -> refuse NotConnected
    | Text.null method -> refuse NotAuthenticated
    | engineAuthExchange engine /= NoExchange -> refuse AuthInProgress
    | Just err <- checkOutbound engine packet -> refuse err
    | otherwise -> do
        update (\e -> stamp e {engineAuthExchange = Exchange (Reauth requestId) ServerTurn})
        send packet
  where
    refuse err = complete requestId (LocalFailure err)

-- | The AUTH as the client sends it: with this reason code and the CONNECT's
-- Authentication Method, which every AUTH of the connection carries (v5
-- [MQTT-4.12.0-5]), whatever the AUTH given has for them.
authWith :: ReasonCode -> Text -> Auth -> Auth
authWith reason method auth =
  Auth
    { authReason = reason
    , authProperties = properties {propAuthentication = (propAuthentication properties) {propAuthenticationMethod = method}}
    }
  where
    properties :: AuthProperties
    properties = authProperties auth

receiveAuth :: Auth -> Transition ()
receiveAuth auth = do
  engine <- get

  let method = negotiatedAuthMethod (engineNegotiated engine)

  if
    | Text.null method ->
        protocolError AuthWithoutMethodInConnect
    | propAuthenticationMethod (propAuthentication (authProperties auth)) /= method ->
        protocolError AuthMethodMismatch
    | otherwise -> case (engineAuthExchange engine, authReason auth) of
        (Exchange _ HandlerTurn, _) ->
          protocolError AuthWhileAnswering
        (NoExchange, _) ->
          protocolError AuthWithoutExchange
        (Exchange kind ServerTurn, ReasonContinueAuthentication) -> do
          update (\e -> e {engineAuthExchange = Exchange kind HandlerTurn})
          tell [AuthChallenge auth]
        (Exchange (Reauth requestId) ServerTurn, ReasonSuccess) -> do
          update (\e -> e {engineAuthExchange = NoExchange})
          complete requestId (Reauthenticated auth)
        (Exchange ConnectAuth ServerTurn, _) ->
          protocolError AuthBeforeConnAckReason
        (Exchange (Reauth _) ServerTurn, _) ->
          protocolError AuthReauthenticationReason

stepAuthAnswer :: Auth -> Transition ()
stepAuthAnswer answer = do
  engine <- get

  let method = negotiatedAuthMethod (engineNegotiated engine)

  let packet = AuthPacket (authWith ReasonContinueAuthentication method answer)

  case awaitingAnswer engine of
    Nothing -> pure ()
    Just kind
      | Just err <- checkOutbound engine packet ->
          stepAuthFailed (AuthAnswerRefused err)
      | otherwise -> do
          update (\e -> stamp e {engineAuthExchange = Exchange kind ServerTurn})
          send packet

stepAuthFailed :: AuthFailure -> Transition ()
stepAuthFailed failure = do
  engine <- get
  when (isJust (awaitingAnswer engine)) $
    closeWithDisconnect
      (engineConnState engine == Connected)
      ReasonUnspecifiedError
      (ClosedAuthFailed failure)

-- | The exchange the handler has yet to answer, on an open connection.
awaitingAnswer :: Engine -> Maybe AuthKind
awaitingAnswer engine =
  case engineAuthExchange engine of
    Exchange kind HandlerTurn | live engine -> Just kind
    _                                       -> Nothing
