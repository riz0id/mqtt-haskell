module Network.MQTT.Engine.Close
  (
    closeWith,
    closeWithDisconnect,
    closeForPacket,
    closeMalformed,
    closeConnAckError,
    protocolError,
    startDisconnect,
    onMalformed,
    onOversized,
    onTransportFailed,
    onEncodeFailed
  )
where

import Control.Monad (when)
import Control.Monad.Trans.RWS.Strict (get, put, tell)
import Data.IntMap.Strict (IntMap)
import Data.IntMap.Strict qualified as IntMap
import Data.Text (Text)

import Network.MQTT.Codec (DecodeError (..), EncodeError)
import Network.MQTT.Core (ProtocolVersion (..))
import Network.MQTT.Diagnostics (ProtocolError (..), protocolErrorReason)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.Session (endSession)
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Disconnect (Disconnect (..),
                                       DisconnectProperties (..))
import Network.MQTT.Property (SessionExpiryInterval (..))
import Network.MQTT.ReasonCode (ReasonCode (..), clientDisconnectReason)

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

-- | Close for what the server sent. On an open MQTT 5.0 connection a
-- DISCONNECT with the Reason Code is sent first.
closeForPacket :: ReasonCode -> CloseReason -> Transition ()
closeForPacket code reason = do
  engine <- get
  closeWithDisconnect
    (engineVersion engine == MQTT50 && engineConnState engine == Connected)
    code
    reason

closeMalformed :: Text -> Transition ()
closeMalformed detail = closeForPacket ReasonMalformedPacket (ClosedMalformedPacket detail)

closeConnAckError :: ProtocolError -> Transition ()
closeConnAckError err = do
  engine <- get
  closeWithDisconnect
    (engineVersion engine == MQTT50)
    (protocolErrorReason err)
    (ClosedProtocolError err)

protocolError :: ProtocolError -> Transition ()
protocolError err = closeForPacket (protocolErrorReason err) (ClosedProtocolError err)

-- | Fail the requests that cannot finish on a closed connection: the
-- subscribes and unsubscribes sent, every request not yet sent, and a
-- re-authentication. A publish already sent stays in flight, to be resent if
-- the session resumes.
abandonSubRequests :: Transition ()
abandonSubRequests = do
  engine <- get
  let subscribes, flights :: IntMap InFlight
      (subscribes, flights) = IntMap.partition subRequest (engineInFlight engine)
  put
    ( (setFlights flights engine)
        { engineWaitingPublishes = mempty,
          engineWaitingRequests = mempty,
          engineAuthExchange = NoExchange
        }
    )
  mapM_ (mapM_ notConnected . flightRequestId) subscribes
  mapM_ (notConnected . waitingRequestId) (engineWaitingRequests engine)
  mapM_ (notConnected . waitingPublishId) (engineWaitingPublishes engine)
  case engineAuthExchange engine of
    Exchange (Reauth requestId) _ -> notConnected requestId
    _                             -> pure ()
  where
    subRequest :: InFlight -> Bool
    subRequest flight =
      case flightStage flight of
        AwaitingSuback _   -> True
        AwaitingUnsuback _ -> True
        _                  -> False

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
          update expiring
          closeWith ClosedByUser
    Connecting -> do
      complete requestId DisconnectDone
      closeWith ClosedByUser
    Idle -> complete requestId DisconnectDone
  where
    reason = disconnectReason disconnect
    refuse err = complete requestId (LocalFailure err)

    -- A CONNECT with a Session Expiry Interval of 0 keeps it at 0 (v5
    -- §3.14.2.2.2).
    extends :: Engine -> Bool
    extends engine =
      negotiatedConnectExpiry (engineNegotiated engine) == SessionEndsOnClose
        && any (> SessionEndsOnClose) (propSessionExpiryInterval (disconnectProperties disconnect))

    -- A Session Expiry Interval in our DISCONNECT replaces the session's (v5
    -- §3.14.2.2.2).
    expiring :: Engine -> Engine
    expiring engine =
      case propSessionExpiryInterval (disconnectProperties disconnect) of
        Just interval | engineVersion engine == MQTT50 ->
          engine {engineSession = (engineSession engine) {sessionExpiry = interval}}
        _ -> engine

onMalformed :: DecodeError -> Transition ()
onMalformed err = do
  engine <- get
  when (live engine) case err of
    MalformedPacket detail      -> closeMalformed detail
    ProtocolViolation violation -> protocolError violation

onOversized :: Transition ()
onOversized = do
  engine <- get
  when (live engine) (protocolError InboundPacketTooLarge)

onTransportFailed :: IOError -> Transition ()
onTransportFailed err = do
  engine <- get
  when (live engine) (closeWith (ClosedTransport err))

onEncodeFailed :: EncodeError -> Transition ()
onEncodeFailed err = do
  engine <- get
  when (live engine) (closeWith (ClosedEncodeFailed err))
