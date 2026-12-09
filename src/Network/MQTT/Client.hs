module Network.MQTT.Client
  (
    Client (..),
    clientTransport,
    clientVersion,
    clientSessionStore,
    clientAuth,
    clientInboxLimit,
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
    tcpTransport
  )
where

import Control.Concurrent.Async (asyncWithUnmask)
import Control.Concurrent.STM
  ( STM,
    TVar,
    atomically,
    modifyTVar',
    newEmptyTMVar,
    newEmptyTMVarIO,
    newTBQueueIO,
    newTQueueIO,
    newTVarIO,
    orElse,
    readTBQueue,
    readTMVar,
    readTVar,
    readTVarIO,
    retry,
    stateTVar,
    tryPutTMVar,
    tryReadTQueue,
    tryTakeTMVar,
    writeTQueue,
    writeTVar
  )
import Control.Exception (mask, onException)
import Control.Monad (void, when)
import Data.List.NonEmpty (NonEmpty)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isNothing)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)
import System.IO.Error (eofErrorType, mkIOError)
import System.Timeout (timeout)

import Network.MQTT.ClientId (nullClientId)
import Network.MQTT.Client.ConnectOptions
  ( ConnectOptions (..),
    SessionPolicy (..),
    Transport
  )
import Network.MQTT.Client.Internal
  ( Client (..),
    clientAuth,
    clientInboxLimit,
    clientReceiveLimit,
    clientSessionStore,
    clientTransport,
    clientVersion,
    deliveryCapacity
  )
import Network.MQTT.Client.Session (resumedOptions, sameSession, startingEngine)
import Network.MQTT.Client.Threads (deliveryThread, engineThread, microseconds, readerThread, shutdown, tickInterval, tickerThread, writerThread)
import Network.MQTT.Client.Transport (closeQuietly, tcpTransport)
import Network.MQTT.Codec (encodedLength)
import Network.MQTT.Engine (Engine)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.MonoTime (MonoTime (..))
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
import Network.MQTT.Property (KeepAlive (..), ReceiveMaximum (..), SessionExpiryInterval (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.ReasonCode (ReasonCode, reasonNormalDisconnection)
import Network.MQTT.Subscription (Subscription)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)

connect :: ConnectOptions -> IO (Either ConnectError (Client, ConnAck))
connect options = do
  next <- newTVarIO 0
  initial <- startingEngine options next `onException` closeQuietly (optionsTransport options)
  result <- connectFrom options next initial
  pure (either (Left . fst) Right result)

connectFrom :: ConnectOptions -> TVar Word64 -> Engine -> IO (Either (ConnectError, Maybe Engine) (Client, ConnAck))
connectFrom options next initial
  | optionsVersion options == MQTT311
  , nullClientId (optionsClientId options)
  , PersistentSession _ <- optionsSession options =
      refuseConnect options (ConnectEmptyClientId, Nothing)
  | Just _ <- optionsAuth options
  , Text.null (propAuthenticationMethod (optionsProperties options)) =
      refuseConnect options (ConnectLocalFailure AuthMethodMissing, Nothing)
  | Left err <- encodedLength version (ConnectPacket packet) =
      refuseConnect options (ConnectLocalFailure (InvalidRequest err), Nothing)
  | otherwise = mask \restore -> do
      client <- start `onException` closeQuietly transport
      result <- restore (awaitConnack client) `onException` shutdown client
      case result of
        Left err -> do
          final <- atomically (tryTakeTMVar (clientFinalEngine client))
          pure (Left (err, final))
        Right connected -> pure (Right connected)
  where
    version :: ProtocolVersion
    version = optionsVersion options

    transport :: Transport
    transport = optionsTransport options

    packet :: Connect
    packet = connectPacket options

    start :: IO Client
    start = do
      client <- newClient options next
      -- The CONNECT is timed from the engine's last tick, which on reconnect
      -- is the old connection's: tick before it.
      now <- getMonotonicTimeNSec
      atomically (writeTQueue (clientEvents client) (Tick (MonoTime now)))
      workers <- mapM (\worker -> asyncWithUnmask (\unmask -> unmask (worker client))) [readerThread, writerThread, tickerThread, deliveryThread]
      atomically (writeTVar (clientWorkers client) workers)
      void (asyncWithUnmask (\unmask -> unmask (engineThread (optionsConfig options) client initial)))
      pure client

    awaitConnack :: Client -> IO (Either ConnectError (Client, ConnAck))
    awaitConnack client = do
      outcome <- timeout (microseconds connectTimeout) (request client (`CmdConnect` packet))
      case outcome of
        Just result -> awaitConnect client result
        Nothing -> do
          shutdown client
          pure (Left ConnectTimeout)

    connectTimeout :: Word64
    connectTimeout =
      case optionsConnectTimeout options of
        Just t | t /= 0 -> t
        _ -> defaultTimeout

refuseConnect :: ConnectOptions -> e -> IO (Either e a)
refuseConnect options err = do
  closeQuietly (optionsTransport options)
  pure (Left err)

optionsConfig :: ConnectOptions -> Config
optionsConfig options =
  Config
    { configPingTimeout =
        if optionsPingTimeout options == 0
          then defaultTimeout
          else optionsPingTimeout options
    , configPingLead = pingLead
    , configCheckPayloadFormat = optionsPayloadFormatCheck options
    }

pingLead :: Word64
pingLead = fromIntegral tickInterval * 1000

defaultTimeout :: Word64
defaultTimeout = 30000000000

awaitConnect :: Client -> Outcome -> IO (Either ConnectError (Client, ConnAck))
awaitConnect client outcome =
  case outcome of
    ConnectResult connAck -> do
      closed <- readTVarIO (clientClosed client)
      case closed of
        Nothing -> pure (Right (client, connAck))
        Just reason -> failed reason
    LocalFailure NotConnected -> do
      reason <- atomically (readTVar (clientClosed client) >>= maybe retry pure)
      failed reason
    LocalFailure err -> do
      shutdown client
      pure (Left (ConnectLocalFailure err))
    _ -> do
      shutdown client
      pure (Left (ConnectLocalFailure NotConnected))
  where
    failed :: CloseReason -> IO (Either ConnectError (Client, ConnAck))
    failed reason = do
      atomically (readTMVar (clientFinished client))
      pure (Left (closeToConnectError reason))

closeToConnectError :: CloseReason -> ConnectError
closeToConnectError reason =
  case reason of
    ClosedRefused connAck -> ConnectRefused connAck
    ClosedTransport err -> ConnectTransportFailed err
    ClosedProtocolError code detail -> ConnectProtocolError code detail
    ClosedByServer _ -> ConnectLocalFailure NotConnected
    ClosedAuthFailed detail -> ConnectAuthFailed detail
    ClosedPingTimeout -> ConnectLocalFailure NotConnected
    ClosedConnectSilence -> ConnectTimeout
    ClosedByUser -> ConnectLocalFailure NotConnected

connectPacket :: ConnectOptions -> Connect
connectPacket options =
  Connect
    { connectVersion = optionsVersion options
    , connectCleanStart = cleanStart
    , connectKeepAlive = KeepAlive (optionsKeepAlive options)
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
        CleanSession -> (True, SessionEndsOnClose)
        PersistentSession seconds -> (False, SessionExpiryInterval seconds)

    properties :: ConnectProperties
    properties =
      case optionsVersion options of
        MQTT311 -> optionsProperties options
        MQTT50 ->
          (optionsProperties options)
            { propSessionExpiryInterval = expiry
            , propReceiveMaximum = ReceiveMaximum (fromIntegral (min 65535 (max 1 (optionsDeliveryCapacity options))))
            }

newClient :: ConnectOptions -> TVar Word64 -> IO Client
newClient options next = do
  events <- newTQueueIO
  pending <- newTVarIO Map.empty
  delivery <- newTBQueueIO (fromIntegral (deliveryCapacity options))
  inbox <- newTQueueIO
  inboxSize <- newTVarIO 0
  outbox <- newTQueueIO
  writerDone <- newEmptyTMVarIO
  closed <- newTVarIO Nothing
  ended <- newEmptyTMVarIO
  finished <- newEmptyTMVarIO
  workers <- newTVarIO []
  stop <- newEmptyTMVarIO
  final <- newEmptyTMVarIO
  pure
    Client
      { clientOptions = options
      , clientEvents = events
      , clientPending = pending
      , clientNextRequest = next
      , clientDelivery = delivery
      , clientInbox = inbox
      , clientInboxSize = inboxSize
      , clientOutbox = outbox
      , clientWriterDone = writerDone
      , clientClosed = closed
      , clientEnded = ended
      , clientFinished = finished
      , clientWorkers = workers
      , clientStop = stop
      , clientFinalEngine = final
      }

publish :: Client -> Message PublishProperties -> IO Outcome
publish client message = request client (`CmdPublish` message)

subscribe :: Client -> NonEmpty Subscription -> SubscribeProperties -> IO Outcome
subscribe client subscriptions properties =
  request client (\requestId -> CmdSubscribe requestId subscriptions properties)

unsubscribe :: Client -> NonEmpty SubscriptionFilter -> UnsubscribeProperties -> IO Outcome
unsubscribe client filters properties =
  request client (\requestId -> CmdUnsubscribe requestId filters properties)

receive :: Client -> IO (Message PublishProperties)
receive client = do
  next <-
    atomically $
      (Just <$> readTBQueue (clientDelivery client))
        `orElse` leftover
  case next of
    Just message -> pure message
    Nothing ->
      ioError (mkIOError eofErrorType "Network.MQTT.Client.receive: connection closed" Nothing Nothing)
  where
    leftover :: STM (Maybe (Message PublishProperties))
    leftover = do
      closed <- readTVar (clientClosed client)
      when (isNothing closed) retry
      stray <- tryReadTQueue (clientInbox client)
      case stray of
        Just (_, message) -> do
          modifyTVar' (clientInboxSize client) (subtract 1)
          pure (Just message)
        Nothing -> Nothing <$ readTMVar (clientEnded client)

disconnect :: Client -> IO ()
disconnect client = void (disconnectWith client (State.disconnectWith reasonNormalDisconnection))

-- | Send this DISCONNECT and close the connection. A DISCONNECT that is
-- refused is not sent, and the connection stays open: the result is then a
-- 'LocalFailure' other than 'NotConnected'.
disconnectWith :: Client -> Disconnect -> IO Outcome
disconnectWith client packet = do
  outcome <- request client (`CmdDisconnect` packet)
  when (closing outcome) do
    atomically (readTMVar (clientFinished client))
    closeQuietly (clientTransport client)
  pure outcome
  where
    closing :: Outcome -> Bool
    closing (LocalFailure NotConnected) = True
    closing (LocalFailure _) = False
    closing _ = True

reconnect :: Client -> ConnectOptions -> IO (Either ConnectError (Client, ConnAck))
reconnect old options = do
  closed <- readTVarIO (clientClosed old)
  case closed of
    Nothing -> refuse AlreadyConnected
    Just _ -> do
      atomically (readTMVar (clientFinished old))
      mask \restore -> do
        saved <- atomically (tryTakeTMVar (clientFinalEngine old))
        case saved of
          Nothing -> refuse NotConnected
          Just engine
            | optionsVersion options /= clientVersion old -> do
                putBack engine
                refuse VersionChanged
            | not (sameSession options engine) -> do
                putBack engine
                refuse ClientIdChanged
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
    refuse :: LocalError -> IO (Either ConnectError (Client, ConnAck))
    refuse = refuseConnect options . ConnectLocalFailure

    putBack :: Engine -> IO ()
    putBack engine = atomically (void (tryPutTMVar (clientFinalEngine old) engine))

reauthenticate :: Client -> Auth -> IO Outcome
reauthenticate client auth = request client (`CmdReauthenticate` auth)

closeReason :: Client -> IO (Maybe CloseReason)
closeReason client = readTVarIO (clientClosed client)

serverReference :: CloseReason -> Maybe Text
serverReference reason =
  case reason of
    ClosedByServer packet -> textToMaybe (Disconnect.propServerReference (disconnectProperties packet))
    ClosedRefused connAck -> textToMaybe (CA.propServerReference (connAckProperties connAck))
    _ -> Nothing

request :: Client -> (RequestId -> Command) -> IO Outcome
request client command = do
  registered <- atomically $ do
    closed <- readTVar (clientClosed client)
    case closed of
      Just _ -> pure Nothing
      Nothing -> do
        requestId <- RequestId <$> stateTVar (clientNextRequest client) (\n -> (n, n + 1))
        result <- newEmptyTMVar
        modifyTVar' (clientPending client) (Map.insert requestId result)
        writeTQueue (clientEvents client) (Command (command requestId))
        pure (Just result)
  case registered of
    Nothing -> pure (LocalFailure NotConnected)
    Just result -> atomically (readTMVar result)

data ConnectError
  = ConnectRefused ConnAck
  | ConnectTransportFailed IOError
  | ConnectProtocolError ReasonCode Text
  | ConnectLocalFailure LocalError
  | ConnectAuthFailed Text
  | ConnectTimeout
  | ConnectEmptyClientId
  deriving stock (Eq, Show)
