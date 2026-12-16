module Network.MQTT.Client
  (
    Client (..),
    Phase (..),
    clientTransport,
    clientVersion,
    clientSessionStore,
    clientAuth,
    clientInboxLimit,
    clientInboxSize,
    clientReceiveLimit,
    connect,
    publish,
    subscribe,
    unsubscribe,
    receive,
    disconnect,
    disconnectWith,
    reconnect,
    reauthenticate,
    closeReason,
    serverReference,
    ConnectError (..),
    PublishResult (..),
    ConnectionClosed (..),
    tcpTransport
  )
where

import Control.Concurrent.Async (asyncWithUnmask)
import Control.Concurrent.STM (STM, TVar, atomically, check, modifyTVar',
                               newEmptyTMVar, newEmptyTMVarIO, newTBQueueIO,
                               newTQueueIO, newTVarIO, orElse, readTBQueue,
                               readTMVar, readTVar, readTVarIO, retry,
                               stateTVar, writeTQueue)
import Control.DeepSeq (NFData)
import Control.Exception (Exception, mask, onException, throwIO)
import Control.Monad (void, when)
import Data.Bifunctor (first)
import Data.Data (Data)
import Data.List.NonEmpty (NonEmpty)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Time.Clock (DiffTime, diffTimeToPicoseconds)
import Data.Word (Word64)
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Nanotime (TimeDelta, timeDeltaFromNanos)
import System.Timeout (timeout)

import Network.MQTT.Client.ConnectOptions (ConnectOptions (..),
                                           SessionPolicy (..), Transport)
import Network.MQTT.Client.Internal (Client (..), Phase (..), awaitClosed,
                                     awaitFinished, clientAuth,
                                     clientInboxLimit, clientInboxSize,
                                     clientReceiveLimit, clientSessionStore,
                                     clientTransport, clientVersion,
                                     deliveryCapacity, forcePacket, newInbox,
                                     phaseEnded, phaseReason, returnFinalEngine,
                                     takeFinalEngine, tryTakeInbox)
import Network.MQTT.Client.Session (resumedOptions, sameSession, startingEngine)
import Network.MQTT.Client.Threads (engineThread, microseconds, shutdown,
                                    tickInterval)
import Network.MQTT.Client.Transport (closeQuietly, tcpTransport)
import Network.MQTT.Codec (encodedLength)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), nullClientId)
import Network.MQTT.Engine (Engine)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Outbound (draftPublish, subscribePacket,
                                     unsubscribePacket)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Engine.State (textToMaybe)
import Network.MQTT.Engine.State qualified as State
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.ConnAck qualified as CA
import Network.MQTT.Packet.Connect (Connect (..), ConnectProperties (..))
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Disconnect qualified as Disconnect
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.Packet.Subscribe (SubscribeProperties)
import Network.MQTT.Packet.Unsubscribe (UnsubscribeProperties)
import Network.MQTT.Property (Authentication (..), ReceiveMaximum (..),
                              SessionExpiryInterval (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (Subscription, SubscriptionFilter)
import Network.MQTT.Topic (Topic)

connect :: ConnectOptions -> IO (Either ConnectError (Client, ConnAck))
connect options
  | Just err <- validateConnect options = refuseConnect options err
  | otherwise = do
      initial <- startingEngine options `onException` closeQuietly (optionsTransport options)
      next <- newTVarIO 0
      result <- connectFrom options next initial
      pure (first fst result)

connectFrom :: ConnectOptions -> TVar Word64 -> Engine -> IO (Either (ConnectError, Maybe Engine) (Client, ConnAck))
connectFrom options next initial = mask \restore -> do
  (client, connecting) <- start `onException` closeQuietly transport
  result <- restore (awaitConnack client connecting) `onException` shutdown client
  case result of
    Left err -> do
      final <- atomically (takeFinalEngine client)
      pure (Left (err, final))
    Right connected -> pure (Right connected)
  where
    transport :: Transport
    transport = optionsTransport options

    packet :: Connect
    packet = connectPacket options

    -- The CONNECT is queued before the threads start, so it is the engine's
    -- first input. An engine that has seen no CONNECT drops what the reader
    -- reports, an end of stream included.
    start :: IO (Client, STM Outcome)
    start = do
      client <- newClient options next
      connecting <- atomically (register client (`CmdConnect` packet))
      void (asyncWithUnmask (\unmask -> unmask (engineThread (optionsConfig options) client initial)))
      pure (client, connecting)

    awaitConnack :: Client -> STM Outcome -> IO (Either ConnectError (Client, ConnAck))
    awaitConnack client connecting = do
      outcome <- timeout (microseconds connectTimeout) (atomically connecting)
      case outcome of
        Just result -> awaitConnect client result
        Nothing -> do
          shutdown client
          pure (Left ConnectTimeout)

    connectTimeout :: TimeDelta
    connectTimeout = timeoutDelta (optionsConnectTimeout options)

refuseConnect :: ConnectOptions -> e -> IO (Either e a)
refuseConnect options err = Left err <$ closeQuietly (optionsTransport options)

-- | The refusals that need nothing sent. Checked before 'startingEngine',
-- which deletes the stored session of a clean connect.
validateConnect :: ConnectOptions -> Maybe ConnectError
validateConnect options
  | optionsVersion options == MQTT311
  , nullClientId (optionsClientId options)
  , PersistentSession _ <- optionsSession options =
      Just ConnectEmptyClientId
  | Just _ <- optionsAuth options
  , Text.null (propAuthenticationMethod (propAuthentication (optionsProperties options))) =
      Just ConnectAuthMethodMissing
  | Left err <- encodedLength (optionsVersion options) (ConnectPacket (connectPacket options)) =
      Just (ConnectLocalFailure (InvalidRequest err))
  | otherwise = Nothing

optionsConfig :: ConnectOptions -> Config
optionsConfig options =
  Config
    { configPingTimeout = timeoutDelta (optionsPingTimeout options)
    , configPingLead = tickInterval
    , configCheckPayloadFormat = optionsPayloadFormatCheck options
    }

defaultTimeout :: TimeDelta
defaultTimeout = timeDeltaFromNanos (30000000000 :: Word64)

timeoutDelta :: Maybe DiffTime -> TimeDelta
timeoutDelta (Just t)
  | t > 0 = timeDeltaFromNanos (min largest (diffTimeToPicoseconds t `div` 1000))
  where
    largest :: Integer
    largest = toInteger (maxBound :: Word64)
timeoutDelta _ = defaultTimeout

-- | The result of a connect, from the outcome of its CONNECT. An accepted
-- connection gives its handle even if it has closed since: what it received
-- is taken with 'receive', which then reports the close.
awaitConnect :: Client -> Outcome -> IO (Either ConnectError (Client, ConnAck))
awaitConnect client outcome =
  case outcome of
    ConnectResult connAck -> pure (Right (client, connAck))
    LocalFailure NotConnected -> do
      reason <- atomically (awaitClosed client)
      atomically (awaitFinished client)
      pure (Left (connectError reason))
    _ -> do
      shutdown client
      pure (Left (ConnectLocalFailure (failure outcome)))

-- | A close for silence is a timeout, like the one 'optionsConnectTimeout'
-- sets.
connectError :: CloseReason -> ConnectError
connectError ClosedPingTimeout    = ConnectTimeout
connectError ClosedConnectSilence = ConnectTimeout
connectError reason               = ConnectClosed reason

-- | The error of an outcome that is not the result its request asked for.
-- The engine answers a request with a result of its own kind or with a
-- 'LocalFailure', so the second equation is not reached.
failure :: Outcome -> LocalError
failure (LocalFailure err) = err
failure _                  = NotConnected

connectPacket :: ConnectOptions -> Connect
connectPacket options =
  Connect
    { connectVersion = optionsVersion options
    , connectCleanStart = cleanStart
    , connectKeepAlive = optionsKeepAlive options
    , connectClientId = optionsClientId options
    , connectWill = optionsWill options
    , connectUserName = optionsUserName options
    , connectPassword = optionsPassword options
    , connectProperties = properties
    }
  where
    cleanStart :: Bool
    expiry :: SessionExpiryInterval
    (cleanStart, expiry) =
      case optionsSession options of
        CleanSession              -> (True, SessionEndsOnClose)
        PersistentSession seconds -> (False, SessionExpiryInterval seconds)

    properties :: ConnectProperties
    properties =
      case optionsVersion options of
        MQTT311 -> optionsProperties options
        MQTT50 ->
          (optionsProperties options)
            { propSessionExpiryInterval = expiry
            , propReceiveMaximum = ReceiveMaximum (fromIntegral (deliveryCapacity options))
            }

newClient :: ConnectOptions -> TVar Word64 -> IO Client
newClient options next = do
  events <- newTQueueIO
  pending <- newTVarIO Map.empty
  delivery <- newTBQueueIO (fromIntegral (deliveryCapacity options))
  inbox <- newInbox
  outbox <- newTQueueIO
  challenges <- newTQueueIO
  phase <- newTVarIO Open
  stop <- newEmptyTMVarIO
  pure
    Client
      { clientOptions = options
      , clientEvents = events
      , clientPending = pending
      , clientNextRequest = next
      , clientDelivery = delivery
      , clientInbox = inbox
      , clientOutbox = outbox
      , clientChallenges = challenges
      , clientPhase = phase
      , clientStop = stop
      }

publish :: Client -> Message Topic PublishProperties -> IO (Either LocalError PublishResult)
publish client message = call client published (`CmdPublish` message)
  where
    published :: Outcome -> Maybe PublishResult
    published PublishSent                  = Just Sent
    published (PublishAcknowledged reason) = Just (Acknowledged reason)
    published (PublishRejected reason)     = Just (Rejected reason)
    published _                            = Nothing

-- | The reason code the server gave each subscription, in order.
subscribe :: Client -> NonEmpty Subscription -> SubscribeProperties -> IO (Either LocalError [ReasonCode])
subscribe client subscriptions properties =
  call client subscribed (\requestId -> CmdSubscribe requestId subscriptions properties)
  where
    subscribed :: Outcome -> Maybe [ReasonCode]
    subscribed (SubscribeResult reasons) = Just reasons
    subscribed _                         = Nothing

-- | The reason code the server gave each filter, in order. MQTT 3.1.1 has
-- none, so the list is empty.
unsubscribe :: Client -> NonEmpty SubscriptionFilter -> UnsubscribeProperties -> IO (Either LocalError [ReasonCode])
unsubscribe client filters properties =
  call client unsubscribed (\requestId -> CmdUnsubscribe requestId filters properties)
  where
    unsubscribed :: Outcome -> Maybe [ReasonCode]
    unsubscribed (UnsubscribeResult reasons) = Just reasons
    unsubscribed _                           = Nothing

-- | The next message. Once the connection has closed and nothing is left to
-- take, throws 'ConnectionClosed'.
receive :: Client -> IO (Message Topic PublishProperties)
receive client = do
  next <- atomically ((Right <$> readTBQueue (clientDelivery client)) `orElse` leftover)
  either throwIO pure next
  where
    leftover :: STM (Either ConnectionClosed (Message Topic PublishProperties))
    leftover = do
      phase <- readTVar (clientPhase client)
      reason <- maybe retry pure (phaseReason phase)
      stray <- tryTakeInbox (clientInbox client)
      case stray of
        Just (_, message) -> pure (Right message)
        Nothing -> Left (ConnectionClosed reason) <$ check (phaseEnded phase)

disconnect :: Client -> IO ()
disconnect client = void (disconnectWith client (State.disconnectWith ReasonNormalDisconnection))

-- | Send this DISCONNECT and close the connection. A DISCONNECT that is
-- refused is not sent, and the connection stays open: the result is then an
-- error other than 'NotConnected'.
disconnectWith :: Client -> Disconnect -> IO (Either LocalError ())
disconnectWith client packet = do
  result <- call client disconnected (`CmdDisconnect` packet)
  when (closing result) (atomically (awaitFinished client))
  pure result
  where
    disconnected :: Outcome -> Maybe ()
    disconnected DisconnectDone = Just ()
    disconnected _              = Nothing

    closing :: Either LocalError () -> Bool
    closing (Left NotConnected) = True
    closing (Left _)            = False
    closing (Right ())          = True

reconnect :: Client -> ConnectOptions -> IO (Either ConnectError (Client, ConnAck))
reconnect old options = do
  closed <- closeReason old
  case closed of
    Nothing -> refuse (ConnectLocalFailure AlreadyConnected)
    Just _
      | optionsVersion options /= clientVersion old -> refuse ConnectVersionChanged
      | otherwise -> do
          atomically (awaitFinished old)
          mask \restore -> do
            saved <- atomically (takeFinalEngine old)
            case saved of
              Nothing -> refuse ConnectStateUnavailable
              Just engine
                | not (sameSession options engine) -> do
                    putBack engine
                    refuse ConnectClientIdChanged
                | Just err <- validateConnect (resumedOptions options engine) -> do
                    putBack engine
                    refuse err
                | otherwise -> do
                    result <-
                      restore (connectFrom (resumedOptions options engine) (clientNextRequest old) engine)
                        `onException` putBack engine
                    case result of
                      Left (err, final) -> do
                        putBack (fromMaybe engine final)
                        pure (Left err)
                      Right connected -> pure (Right connected)
  where
    refuse :: ConnectError -> IO (Either ConnectError (Client, ConnAck))
    refuse = refuseConnect options

    putBack :: Engine -> IO ()
    putBack engine = atomically (returnFinalEngine old engine)

-- | Re-authenticate, and return the AUTH the server ended the exchange with.
reauthenticate :: Client -> Auth -> IO (Either LocalError Auth)
reauthenticate client auth = call client reauthenticated (`CmdReauthenticate` auth)
  where
    reauthenticated :: Outcome -> Maybe Auth
    reauthenticated (Reauthenticated final) = Just final
    reauthenticated _                       = Nothing

closeReason :: Client -> IO (Maybe CloseReason)
closeReason client = phaseReason <$> readTVarIO (clientPhase client)

serverReference :: CloseReason -> Maybe Text
serverReference reason =
  case reason of
    ClosedByServer packet -> textToMaybe (Disconnect.propServerReference (disconnectProperties packet))
    ClosedRefused connAck -> textToMaybe (CA.propServerReference (connAckProperties connAck))
    _ -> Nothing

-- | Make a request and take its result, which the function picks out of the
-- request's outcome.
call :: Client -> (Outcome -> Maybe a) -> (RequestId -> Command) -> IO (Either LocalError a)
call client result command = narrow <$> request client command
  where
    narrow outcome = maybe (Left (failure outcome)) Right (result outcome)

-- | Make a request and wait for its outcome. What the request sends is
-- evaluated here first, so an exception in a value the caller gave is thrown
-- to the caller and not in the engine thread. The 'RequestId' is a
-- placeholder.
request :: Client -> (RequestId -> Command) -> IO Outcome
request client command = do
  forcePacket client (commandPacket (command (RequestId 0)))
  atomically (register client command) >>= atomically

-- | The packet a command asks the engine to send. A packet identifier is a
-- placeholder: the engine chooses it.
commandPacket :: Command -> Packet
commandPacket (CmdConnect _ packet) = ConnectPacket packet
commandPacket (CmdPublish _ message) = draftPublish message
commandPacket (CmdSubscribe _ subscriptions properties) = subscribePacket subscriptions properties (PacketId 1)
commandPacket (CmdUnsubscribe _ filters properties) = unsubscribePacket filters properties (PacketId 1)
commandPacket (CmdDisconnect _ packet) = DisconnectPacket packet
commandPacket (CmdReauthenticate _ auth) = AuthPacket auth

-- | Queue a request, and return the wait for its outcome. On a closed
-- connection nothing is queued, and the outcome is 'NotConnected'.
register :: Client -> (RequestId -> Command) -> STM (STM Outcome)
register client command = do
  phase <- readTVar (clientPhase client)
  case phaseReason phase of
    Just _ -> pure (pure (LocalFailure NotConnected))
    Nothing -> do
      requestId <- RequestId <$> stateTVar (clientNextRequest client) (\n -> (n, n + 1))
      result <- newEmptyTMVar
      modifyTVar' (clientPending client) (Map.insert requestId result)
      writeTQueue (clientEvents client) (Command (command requestId))
      pure (readTMVar result)

data ConnectError
  = ConnectClosed CloseReason
    -- ^ the connection closed before it was accepted
  | ConnectLocalFailure LocalError
  | ConnectTimeout
  | ConnectEmptyClientId
    -- ^ a zero-byte ClientId needs CleanSession 1 (v3 [MQTT-3.1.3-7]);
    -- nothing was sent
  | ConnectAuthMethodMissing
    -- ^ an authentication handler was given without an Authentication Method
    -- in the CONNECT properties, so the server may never send AUTH (v5
    -- [MQTT-4.12.0-6]) and the handler could never run; nothing was sent
  | ConnectVersionChanged
    -- ^ a reconnect asked for a protocol version other than the one the
    -- session was opened with; the session state belongs to that version,
    -- so nothing was sent
  | ConnectClientIdChanged
    -- ^ a reconnect asked for a ClientId other than the one the session was
    -- opened with; the ClientId identifies the session state (v5 §3.1.3.1,
    -- [MQTT-3.1.3-2]), so the saved session cannot continue under another,
    -- and nothing was sent
  | ConnectStateUnavailable
    -- ^ a reconnect found nothing of the old connection to resume: an
    -- earlier reconnect took its state, or it ended without leaving any;
    -- nothing was sent
  deriving stock (Eq, Generic, Show)
  deriving anyclass (NFData)

-- | What became of a publish that was sent.
data PublishResult
  = Sent
    -- ^ QoS 0: written to the transport
  | Acknowledged ReasonCode
    -- ^ QoS 1 PUBACK with a reason code below 0x80, or QoS 2 PUBCOMP
  | Rejected ReasonCode
    -- ^ PUBACK or PUBREC with a reason code of 0x80 or more
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | What 'receive' throws once the connection has closed and nothing is left.
newtype ConnectionClosed = ConnectionClosed
  { getConnectionClosed :: CloseReason }
  deriving stock (Eq, Generic, Show)
  deriving anyclass (NFData)

instance Exception ConnectionClosed
