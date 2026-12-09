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
import Data.Maybe (fromMaybe, isJust)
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

  let method :: Maybe Text
      method = negotiatedAuthMethod (engineNegotiated engine)

  let packet :: Packet
      packet = AuthPacket (authWith reasonReAuthenticate method auth)

  if
    | engineConnState engine /= Connected -> refuse NotConnected
    | Nothing <- method -> refuse NotAuthenticated
    | engineAuthExchange engine /= NoExchange -> refuse AuthInProgress
    | Just err <- checkOutbound engine packet -> refuse err
    | otherwise -> do
        update (\e -> stamp e {engineAuthExchange = Exchange (Reauth requestId) ServerTurn})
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
    | otherwise -> case (engineAuthExchange engine, getReasonCode (authReason auth)) of
        (Exchange _ HandlerTurn, _) ->
          protocolError "AUTH while the previous one is still being answered"
        (NoExchange, _) ->
          protocolError "AUTH with no authentication exchange running"
        (Exchange kind ServerTurn, 0x18) -> do
          update (\e -> e {engineAuthExchange = Exchange kind HandlerTurn})
          tell [AuthChallenge auth]
        (Exchange (Reauth requestId) ServerTurn, 0x00) -> do
          update (\e -> e {engineAuthExchange = NoExchange})
          complete requestId (Reauthenticated auth)
        (Exchange ConnectAuth ServerTurn, _) ->
          protocolError "AUTH before CONNACK with a reason other than 0x18"
        (Exchange (Reauth _) ServerTurn, _) ->
          protocolError "AUTH during re-authentication with a reason other than 0x00 or 0x18"

stepAuthAnswer :: Auth -> Transition ()
stepAuthAnswer answer = do
  engine <- get

  let method = negotiatedAuthMethod (engineNegotiated engine)

  let packet = AuthPacket (authWith reasonContinueAuthentication method answer)

  case awaitingAnswer engine of
    Nothing -> pure ()
    Just kind
      | textToMaybe (propAuthenticationMethod (authProperties answer)) /= method ->
          protocolError "authentication handler answered with a different Authentication Method"
      | Just err <- checkOutbound engine packet ->
          stepAuthFailed ("authentication answer cannot be sent: " <> Text.pack (show err))
      | otherwise -> do
          update (\e -> stamp e {engineAuthExchange = Exchange kind ServerTurn})
          send packet

stepAuthFailed :: Text -> Transition ()
stepAuthFailed detail = do
  engine <- get
  when (isJust (awaitingAnswer engine)) $
    closeWithDisconnect
      (engineConnState engine == Connected)
      reasonUnspecifiedError
      (ClosedAuthFailed detail)

-- | The exchange the handler has yet to answer, on an open connection.
awaitingAnswer :: Engine -> Maybe AuthKind
awaitingAnswer engine =
  case engineAuthExchange engine of
    Exchange kind HandlerTurn | live engine -> Just kind
    _ -> Nothing
