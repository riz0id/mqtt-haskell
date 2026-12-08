{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Engine.Auth
  ( startReauth,
    receiveAuth,
    stepAuthAnswer,
    stepAuthFailed
  )
where

import Control.Monad (when)
import Control.Monad.Trans.RWS.Strict (get, tell)
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as Text

import Network.MQTT.Engine.Close (closeWithDisconnect, protocolError)
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Auth (Auth (..), AuthProperties (..))
import Network.MQTT.ReasonCode
  ( ReasonCode,
    getReasonCode,
    reasonContinueAuthentication,
    reasonReAuthenticate,
    reasonUnspecifiedError
  )

startReauth :: RequestId -> Auth -> Transition ()
startReauth requestId auth = do
  engine <- get
  let method = negotiatedAuthMethod (engineNegotiated engine)
      packet = AuthPacket (authWith reasonReAuthenticate method auth)
  if
    | engineConnState engine /= Connected -> refuse NotConnected
    | Nothing <- method -> refuse NotAuthenticated
    | engineAuthExchange engine /= NoExchange -> refuse AuthInProgress
    | Just err <- checkOutbound engine packet -> refuse err
    | otherwise -> do
        update (\e -> stamp e {engineAuthExchange = ReauthExchange requestId, engineAuthPending = False})
        send packet
  where
    refuse err = complete requestId (LocalFailure err)

authWith :: ReasonCode -> Maybe Text -> Auth -> Auth
authWith reason method auth =
  Auth
    { authReason = reason
    , authProperties = (authProperties auth) {propAuthenticationMethod = fromMaybe Text.empty method}
    }

receiveAuth :: Auth -> Transition ()
receiveAuth auth = do
  engine <- get
  let method = negotiatedAuthMethod (engineNegotiated engine)
  if
    | Nothing <- method ->
        protocolError "AUTH without an Authentication Method in CONNECT"
    | textToMaybe (propAuthenticationMethod (authProperties auth)) /= method ->
        protocolError "AUTH with a different Authentication Method than CONNECT"
    | engineAuthPending engine ->
        protocolError "AUTH while the previous one is still being answered"
    | otherwise -> case (engineAuthExchange engine, getReasonCode (authReason auth)) of
        (NoExchange, _) ->
          protocolError "AUTH with no authentication exchange running"
        (_, 0x18) -> do
          update (\e -> e {engineAuthPending = True})
          tell [AuthChallenge auth]
        (ReauthExchange requestId, 0x00) -> do
          update (\e -> e {engineAuthExchange = NoExchange})
          complete requestId (Reauthenticated auth)
        (ConnectExchange, _) ->
          protocolError "AUTH before CONNACK with a reason other than 0x18"
        (ReauthExchange _, _) ->
          protocolError "AUTH during re-authentication with a reason other than 0x00 or 0x18"

stepAuthAnswer :: Auth -> Transition ()
stepAuthAnswer answer = do
  engine <- get
  let method = negotiatedAuthMethod (engineNegotiated engine)
      packet = AuthPacket (authWith reasonContinueAuthentication method answer)
  if
    | not (awaitingAnswer engine) -> pure ()
    | textToMaybe (propAuthenticationMethod (authProperties answer)) /= method ->
        protocolError "authentication handler answered with a different Authentication Method"
    | Just err <- checkOutbound engine packet ->
        stepAuthFailed ("authentication answer cannot be sent: " <> Text.pack (show err))
    | otherwise -> do
        update (\e -> stamp e {engineAuthPending = False})
        send packet

stepAuthFailed :: Text -> Transition ()
stepAuthFailed detail = do
  engine <- get
  when (awaitingAnswer engine) $
    closeWithDisconnect
      (engineConnState engine == Connected)
      reasonUnspecifiedError
      (ClosedAuthFailed detail)

awaitingAnswer :: Engine -> Bool
awaitingAnswer engine =
  live engine
    && engineAuthExchange engine /= NoExchange
    && engineAuthPending engine
