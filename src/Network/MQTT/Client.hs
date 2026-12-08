module Network.MQTT.Client
  (
    Client (..),
    connect,
    publish,
    subscribe,
    unsubscribe,
    receive,
    disconnect,
    reconnect,
    reauthenticate,
    closeReason,
    serverReference,
    ConnectError (..),
    tcpTransport
  )
where

import Control.Applicative ((<|>))
import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (Async, asyncWithUnmask, cancel, poll)
import Control.Concurrent.STM
  ( STM,
    TBQueue,
    TMVar,
    TQueue,
    TVar,
    atomically,
    modifyTVar',
    newEmptyTMVar,
    newEmptyTMVarIO,
    newTBQueueIO,
    newTQueueIO,
    newTVarIO,
    orElse,
    putTMVar,
    readTBQueue,
    readTMVar,
    readTQueue,
    readTVar,
    readTVarIO,
    retry,
    stateTVar,
    swapTVar,
    tryPutTMVar,
    tryReadTQueue,
    tryTakeTMVar,
    unGetTQueue,
    writeTBQueue,
    writeTQueue,
    writeTVar
  )
import Control.Exception
  ( SomeAsyncException,
    SomeException,
    bracketOnError,
    catch,
    displayException,
    evaluate,
    fromException,
    mask,
    mask_,
    onException,
    throwIO,
    try,
    uninterruptibleMask_
  )
import Control.Monad (filterM, forM_, forever, replicateM, void, when)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.List.NonEmpty (NonEmpty)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isNothing)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)
import Network.Socket (HostName, ServiceName)
import Network.Socket qualified as Socket
import Network.Socket.ByteString qualified as SocketBytes
import System.IO.Error (eofErrorType, mkIOError)
import System.Timeout (timeout)

import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Client.ConnectOptions
  ( AuthHandler,
    ConnectOptions (..),
    SessionPolicy (..),
    Transport (..)
  )
import Network.MQTT.Codec (DecodeResult (..), decodePacket, encodedLength, encodePacket, frameSize)
import Network.MQTT.Engine (Engine (..), newEngine, step)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Engine.State (disconnectWith, textToMaybe)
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
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.Property (KeepAlive (..), ReceiveMaximum (..), SessionExpiryInterval (..), packetSizeToWord32)
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.ReasonCode (ReasonCode, reasonNormalDisconnection)
import Network.MQTT.Session (Snapshot (..), SessionStore (..), loadSession, nowSeconds, restoreSession, snapshotFlowCount, snapshotSession)
import Network.MQTT.Subscription (Subscription)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)

data Client = Client
  { clientEvents :: TQueue Input
  , clientPending :: TVar (Map RequestId (TMVar Outcome))
  , clientNextRequest :: TVar Word64
  , clientDelivery :: TBQueue (Message PublishProperties)
  , clientInbox :: TQueue (Maybe PacketId, Message PublishProperties)
  , clientInboxSize :: TVar Int
  , clientInboxLimit :: Int
  , clientClosed :: TVar (Maybe CloseReason)
  , clientFinished :: TMVar ()
  , clientWorkers :: TVar [Async ()]
  , clientEngineThread :: TMVar (Async ())
  , clientFinalEngine :: TMVar Engine
  , clientTransport :: Transport
  , clientVersion :: ProtocolVersion
  , clientClientId :: ClientId
  , clientReceiveLimit :: Maybe Int
  , clientSessionStore :: Maybe SessionStore
  , clientAuth :: Maybe AuthHandler
  }

connect :: ConnectOptions -> IO (Either ConnectError (Client, ConnAck))
connect options = do
  next <- newTVarIO 0
  initial <- startingEngine options next
  result <- connectFrom options next initial
  pure (either (Left . fst) Right result)

startingEngine :: ConnectOptions -> TVar Word64 -> IO Engine
startingEngine options next =
  case optionsSessionStore options of
    Just store
      | not (Text.null (getClientId clientId)) ->
          case optionsSession options of
            CleanSession -> do
              sessionDelete store clientId
              pure fresh
            PersistentSession _ -> do
              stored <- sessionLoad store clientId
              now <- nowSeconds
              case stored >>= loadSession now (optionsVersion options) of
                Just snap | snapshotClientId snap == clientId -> do
                  requests <-
                    atomically (replicateM (snapshotFlowCount snap) (RequestId <$> stateTVar next (\n -> (n, n + 1))))
                  restoredAt <- MonoTime <$> getMonotonicTimeNSec
                  pure (restoreSession (optionsVersion options) requests restoredAt snap)
                _ -> pure fresh
    _ -> pure fresh
  where
    clientId = optionsClientId options
    fresh = newEngine (optionsVersion options)

persistSession :: Client -> Engine -> IO ()
persistSession client engine =
  forM_ (clientSessionStore client) $ \store ->
    forM_ (engineSessionClientId engine) $ \clientId -> do
      now <- nowSeconds
      let action
            | engineAccepted engine =
                maybe
                  (sessionDelete store clientId)
                  (sessionSave store clientId)
                  (snapshotSession now engine)
            | engineHasSession engine = pure ()
            | otherwise = sessionDelete store clientId
      _ <- try action :: IO (Either SomeException ())
      pure ()

connectFrom :: ConnectOptions -> TVar Word64 -> Engine -> IO (Either (ConnectError, Maybe Engine) (Client, ConnAck))
connectFrom options next initial
  | optionsVersion options == MQTT311
  , Text.null (getClientId (optionsClientId options))
  , PersistentSession _ <- optionsSession options = do
      closeQuietly transport
      pure (Left (ConnectEmptyClientId, Nothing))
  | Just _ <- optionsAuth options
  , Text.null (propAuthenticationMethod (optionsProperties options)) = do
      closeQuietly transport
      pure (Left (ConnectLocalFailure AuthMethodMissing, Nothing))
  | otherwise =
      case encodedLength version (ConnectPacket packet) of
        Left err -> do
          closeQuietly transport
          pure (Left (ConnectLocalFailure (InvalidRequest err), Nothing))
        Right _ -> mask $ \restore -> do
          client <- start `onException` closeQuietly transport
          result <- restore (awaitConnack client) `onException` shutdown client
          case result of
            Left err -> do
              final <- atomically (tryTakeTMVar (clientFinalEngine client))
              pure (Left (err, final))
            Right connected -> pure (Right connected)
  where
    version = optionsVersion options
    transport = optionsTransport options
    packet = connectPacket options

    start = do
      client <- newClient options next
      workers <- mapM (\worker -> asyncWithUnmask (\unmask -> unmask (worker client))) [readerThread, tickerThread, deliveryThread]
      atomically (writeTVar (clientWorkers client) workers)
      engine <- asyncWithUnmask (\unmask -> engineThread unmask (optionsConfig options) client initial)
      atomically (putTMVar (clientEngineThread client) engine)
      pure client

    awaitConnack client = do
      outcome <- timeout (micros connectTimeout) (request client (`CmdConnect` packet))
      case outcome of
        Just result -> awaitConnect client result
        Nothing -> do
          shutdown client
          pure (Left ConnectTimeout)

    connectTimeout = fromMaybe defaultTimeout (optionsConnectTimeout options)

    micros :: Word64 -> Int
    micros ns = fromIntegral (min (fromIntegral (maxBound :: Int)) ((ns + 999) `div` 1000))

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
    (cleanStart, expiry) =
      case optionsSession options of
        CleanSession -> (True, SessionEndsOnClose)
        PersistentSession seconds -> (False, SessionExpiryInterval seconds)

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
  delivery <- newTBQueueIO (fromIntegral capacity)
  inbox <- newTQueueIO
  inboxSize <- newTVarIO 0
  closed <- newTVarIO Nothing
  finished <- newEmptyTMVarIO
  workers <- newTVarIO []
  engine <- newEmptyTMVarIO
  final <- newEmptyTMVarIO
  pure
    Client
      { clientEvents = events
      , clientPending = pending
      , clientNextRequest = next
      , clientDelivery = delivery
      , clientInbox = inbox
      , clientInboxSize = inboxSize
      , clientInboxLimit = capacity
      , clientClosed = closed
      , clientFinished = finished
      , clientWorkers = workers
      , clientEngineThread = engine
      , clientFinalEngine = final
      , clientTransport = optionsTransport options
      , clientVersion = optionsVersion options
      , clientClientId = optionsClientId options
      , clientReceiveLimit = receiveLimit
      , clientSessionStore = optionsSessionStore options
      , clientAuth = optionsAuth options
      }
  where
    capacity = max 1 (optionsDeliveryCapacity options)
    receiveLimit =
      case optionsVersion options of
        MQTT50 -> fromIntegral <$> packetSizeToWord32 (propMaximumPacketSize (optionsProperties options))
        MQTT311 -> Nothing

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
    leftover = do
      closed <- readTVar (clientClosed client)
      when (isNothing closed) retry
      stray <- tryReadTQueue (clientInbox client)
      case stray of
        Just (_, message) -> do
          modifyTVar' (clientInboxSize client) (subtract 1)
          pure (Just message)
        Nothing -> Nothing <$ readTMVar (clientFinished client)

disconnect :: Client -> IO ()
disconnect client = do
  void (request client (`CmdDisconnect` disconnectWith reasonNormalDisconnection))
  atomically (readTMVar (clientFinished client))
  closeQuietly (clientTransport client)

reconnect :: Client -> ConnectOptions -> IO (Either ConnectError (Client, ConnAck))
reconnect old options = do
  closed <- readTVarIO (clientClosed old)
  case closed of
    Nothing -> refuse AlreadyConnected
    Just _ -> do
      atomically (readTMVar (clientFinished old))
      mask $ \restore -> do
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
    refuse err = do
      closeQuietly (optionsTransport options)
      pure (Left (ConnectLocalFailure err))

    putBack engine = atomically (void (tryPutTMVar (clientFinalEngine old) engine))

sameSession :: ConnectOptions -> Engine -> Bool
sameSession options engine =
  Text.null (getClientId (optionsClientId options))
    || Just (optionsClientId options) == engineSessionClientId engine

resumedOptions :: ConnectOptions -> Engine -> ConnectOptions
resumedOptions options engine
  | Text.null (getClientId (optionsClientId options)) =
      options {optionsClientId = fromMaybe (optionsClientId options) (engineSessionClientId engine)}
  | otherwise = options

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

shutdown :: Client -> IO ()
shutdown client = do
  engine <- atomically (readTMVar (clientEngineThread client))
  cancel engine
  atomically (readTMVar (clientFinished client))

post :: Client -> Input -> STM ()
post client = writeTQueue (clientEvents client)

data ConnectError
  = ConnectRefused ConnAck
  | ConnectTransportFailed IOError
  | ConnectProtocolError ReasonCode Text
  | ConnectLocalFailure LocalError
  | ConnectAuthFailed Text
  | ConnectTimeout
  | ConnectEmptyClientId
  deriving stock (Eq, Show)

engineThread :: (forall a. IO a -> IO a) -> Config -> Client -> Engine -> IO ()
engineThread unmask config client engine =
  mask_ $ do
    result <- try (unmask (engineLoop config client engine))
    uninterruptibleMask_ $
      case result of
        Right (reason, final) -> finish client reason (Just final)
        Left (err :: SomeException) -> finish client (ClosedTransport (toIOError err)) Nothing

engineLoop :: Config -> Client -> Engine -> IO (CloseReason, Engine)
engineLoop config client = go
  where
    go engine = do
      input <- atomically (readTQueue (clientEvents client))
      let (next, outputs) = step config input engine
      forM_ [reason | Close reason <- outputs] (atomically . markClosed client)
      closing <- perform True outputs
      maybe (go next) (\reason -> pure (reason, next)) closing

    perform :: Bool -> [Output] -> IO (Maybe CloseReason)
    perform _ [] = pure Nothing
    perform healthy (output : rest) =
      case output of
        Send packet
          | healthy -> do
              sent <- sendPacket client packet
              case sent of
                Right () -> perform True rest
                Left err -> do
                  atomically (unGetTQueue (clientEvents client) (TransportFailed err))
                  perform False rest
          | otherwise -> perform False rest
        Deliver packetId message -> do
          atomically $ do
            writeTQueue (clientInbox client) (packetId, message)
            modifyTVar' (clientInboxSize client) (+ 1)
          perform healthy rest
        Complete requestId outcome -> do
          atomically (complete client requestId outcome)
          perform healthy rest
        AuthChallenge auth -> do
          startAuthHandler client auth
          perform healthy rest
        Close reason -> do
          _ <- perform healthy rest
          pure (Just reason)

startAuthHandler :: Client -> Auth -> IO ()
startAuthHandler client auth =
  case clientAuth client of
    Nothing ->
      atomically (post client (AuthFailed (Text.pack "no authentication handler: optionsAuth is Nothing")))
    Just handler -> mask_ $ do
      worker <- asyncWithUnmask $ \unmask -> do
        result <- try (unmask (answer handler))
        case result of
          Left err | Just (_ :: SomeAsyncException) <- fromException err -> throwIO err
          _ -> pure ()
        atomically $
          post client $
            case result of
              Right reply -> AuthAnswer reply
              Left (err :: SomeException) -> AuthFailed (Text.pack (displayException err))
      addWorker client worker
  where
    answer handler = do
      reply <- handler auth
      _ <- evaluate (encodedLength (clientVersion client) (AuthPacket reply))
      pure reply

addWorker :: Client -> Async () -> IO ()
addWorker client worker = do
  current <- readTVarIO (clientWorkers client)
  running <- filterM (fmap isNothing . poll) current
  atomically (writeTVar (clientWorkers client) (worker : running))

sendPacket :: Client -> Packet -> IO (Either IOError ())
sendPacket client packet =
  case encodePacket (clientVersion client) packet of
    Left err -> pure (Left (userError ("Network.MQTT.Client: cannot encode packet: " ++ show err)))
    Right bytes -> tryIO (transportSend (clientTransport client) bytes)

complete :: Client -> RequestId -> Outcome -> STM ()
complete client requestId outcome = do
  pending <- readTVar (clientPending client)
  forM_ (Map.lookup requestId pending) $ \result -> do
    void (tryPutTMVar result outcome)
    writeTVar (clientPending client) (Map.delete requestId pending)

markClosed :: Client -> CloseReason -> STM ()
markClosed client reason = modifyTVar' (clientClosed client) (<|> Just reason)

finish :: Client -> CloseReason -> Maybe Engine -> IO ()
finish client reason final = do
  atomically (markClosed client reason)
  closeQuietly (clientTransport client)
  readTVarIO (clientWorkers client) >>= mapM_ cancel
  forM_ final (persistSession client)
  atomically $ do
    pending <- swapTVar (clientPending client) Map.empty
    forM_ pending $ \result -> tryPutTMVar result (LocalFailure NotConnected)
    forM_ final (tryPutTMVar (clientFinalEngine client))
    void (tryPutTMVar (clientFinished client) ())

readerThread :: Client -> IO ()
readerThread client = readMore ByteString.empty
  where
    readMore buffer = do
      atomically $ do
        size <- readTVar (clientInboxSize client)
        when (size >= clientInboxLimit client) retry
      received <- tryIO (transportRecv (clientTransport client) readSize)
      case received of
        Left err -> atomically (post client (TransportFailed err))
        Right chunk
          | ByteString.null chunk -> atomically (post client (TransportFailed endOfStream))
          | otherwise -> decodeAll (buffer <> chunk)

    decodeAll :: ByteString -> IO ()
    decodeAll buffer
      | Just limit <- clientReceiveLimit client
      , Just size <- frameSize buffer
      , size > limit =
          atomically (post client Oversized)
      | otherwise =
          case decodePacket (clientVersion client) buffer of
            NeedMore -> readMore buffer
            Decoded packet rest -> do
              atomically (post client (Received packet))
              decodeAll rest
            DecodeFailed err -> atomically (post client (Malformed err))

    endOfStream = mkIOError eofErrorType "Network.MQTT.Client: peer closed the connection" Nothing Nothing

readSize :: Int
readSize = 4096

tickerThread :: Client -> IO ()
tickerThread client =
  forever $ do
    now <- getMonotonicTimeNSec
    atomically (post client (Tick (MonoTime now)))
    threadDelay tickInterval

tickInterval :: Int
tickInterval = 250000

deliveryThread :: Client -> IO ()
deliveryThread client =
  forever $ atomically $ do
    (packetId, message) <- readTQueue (clientInbox client)
    writeTBQueue (clientDelivery client) message
    modifyTVar' (clientInboxSize client) (subtract 1)
    forM_ packetId (post client . Enqueued)

tcpTransport :: HostName -> ServiceName -> IO (Either IOError Transport)
tcpTransport host service =
  tryIO $ do
    addresses <- Socket.getAddrInfo (Just hints) (Just host) (Just service)
    openFirst addresses
  where
    hints = Socket.defaultHints {Socket.addrSocketType = Socket.Stream}

    openFirst [] = ioError (userError ("Network.MQTT.Client.tcpTransport: no address for " ++ host))
    openFirst (address : others) = do
      opened <- tryIO (open address)
      case opened of
        Right socket -> pure (socketTransport socket)
        Left err
          | null others -> ioError err
          | otherwise -> openFirst others

    open address =
      bracketOnError (Socket.openSocket address) Socket.close $ \socket -> do
        Socket.setSocketOption socket Socket.NoDelay 1
        Socket.connect socket (Socket.addrAddress address)
        pure socket

    socketTransport socket =
      Transport
        { transportSend = SocketBytes.sendAll socket
        , transportRecv = SocketBytes.recv socket
        , transportClose = Socket.close socket
        }

tryIO :: IO a -> IO (Either IOError a)
tryIO action =
  (Right <$> action) `catch` \(err :: SomeException) ->
    case fromException err of
      Just (_ :: SomeAsyncException) -> throwIO err
      Nothing -> pure (Left (toIOError err))

toIOError :: SomeException -> IOError
toIOError err = fromMaybe (userError (displayException err)) (fromException err)

closeQuietly :: Transport -> IO ()
closeQuietly transport = void (tryIO (transportClose transport))
