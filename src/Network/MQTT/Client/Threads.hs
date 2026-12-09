module Network.MQTT.Client.Threads
  (
    engineThread,
    readerThread,
    writerThread,
    tickerThread,
    deliveryThread,
    shutdown,
    tickInterval,
    microseconds
  )
where

import Control.Applicative ((<|>))
import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (Async, asyncWithUnmask, cancel, poll)
import Control.Concurrent.STM
  ( STM,
    atomically,
    check,
    flushTQueue,
    modifyTVar',
    newEmptyTMVarIO,
    orElse,
    putTMVar,
    readTMVar,
    readTQueue,
    readTVar,
    readTVarIO,
    swapTVar,
    tryPutTMVar,
    unGetTQueue,
    writeTBQueue,
    writeTQueue,
    writeTVar
  )
import Control.Exception
  ( SomeAsyncException,
    SomeException,
    displayException,
    evaluate,
    fromException,
    throwIO,
    try
  )
import Control.Exception.Safe (finally, tryAny, withException)
import Control.Monad (filterM, forM_, forever, void, when)
import Data.Bifunctor (first)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.List (partition)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isJust, isNothing)
import Data.Set qualified as Set
import Data.Text qualified as Text
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)
import System.IO.Error (eofErrorType, mkIOError)
import System.Timeout (timeout)

import Network.MQTT.Client.ConnectOptions (AuthHandler, Transport (..))
import Network.MQTT.Client.Internal
  ( Client (..),
    Write (..),
    clientAuth,
    clientInboxLimit,
    clientReceiveLimit,
    clientTransport,
    clientVersion
  )
import Network.MQTT.Client.Session (persistSession)
import Network.MQTT.Client.Transport (closeQuietly)
import Network.MQTT.Codec (DecodeResult (..), decodePacket, encodedLength, encodePacket, frameSize)
import Network.MQTT.Engine (Engine (..), forgetInbound, step)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Input (..))
import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.QoS (QoS (..))

--------------------------------------------------------------------------------

shutdown :: Client -> IO ()
shutdown client = do
  atomically (void (tryPutTMVar (clientStop client) ()))
  closeQuietly (clientTransport client)
  atomically (readTMVar (clientFinished client))

post :: Client -> Input -> STM ()
post client = writeTQueue (clientEvents client)

engineThread :: Config -> Client -> Engine -> IO ()
engineThread config client engine = do
  result <- try (engineLoop config client engine)
  case result of
    Right (reason, final) -> finish config client reason final
    Left (err :: SomeException) ->
      finish config client (ClosedTransport (fromMaybe (userError (displayException err)) (fromException err))) Nothing

engineLoop :: Config -> Client -> Engine -> IO (CloseReason, Maybe Engine)
engineLoop config client = go
  where
    go :: Engine -> IO (CloseReason, Maybe Engine)
    go engine = do
      event <-
        atomically $
          (Nothing <$ readTMVar (clientStop client))
            `orElse` (Just <$> readTQueue (clientEvents client))
      case event of
        Nothing -> pure (ClosedByUser, Nothing)
        Just input -> do
          let next :: Engine
              outputs :: [Output]
              (next, outputs) = step config input engine
          forM_ [reason | Close reason <- outputs] (atomically . markClosed client)
          closing <- perform False outputs
          maybe (go next) (\reason -> pure (reason, Just next)) closing

    -- The flag says whether the step has queued a packet. A request completed
    -- after that is completed by the writer, once the packet is written.
    perform :: Bool -> [Output] -> IO (Maybe CloseReason)
    perform _ [] = pure Nothing
    perform sending (output : rest) =
      case output of
        Send packet -> do
          atomically (writeTQueue (clientOutbox client) (WritePacket packet))
          perform True rest
        Deliver packetId message -> do
          atomically $ do
            writeTQueue (clientInbox client) (packetId, message)
            modifyTVar' (clientInboxSize client) (+ 1)
          perform sending rest
        Complete requestId outcome -> do
          atomically
            if sending
              then writeTQueue (clientOutbox client) (WriteDone (\written -> when written (complete client requestId outcome)))
              else complete client requestId outcome
          perform sending rest
        AuthChallenge auth -> do
          startAuthHandler client auth
          perform sending rest
        Close reason -> do
          _ <- perform sending rest
          pure (Just reason)

-- | Write the queued packets, in order. After a failed write nothing more is
-- written. An exception that ends the thread is reported to the engine as a
-- transport failure.
writerThread :: Client -> IO ()
writerThread client =
  (go True `withException` failed)
    `finally` atomically (void (tryPutTMVar (clientWriterDone client) ()))
  where
    failed :: SomeException -> IO ()
    failed err =
      atomically $
        unGetTQueue (clientEvents client) $
          TransportFailed (fromMaybe (userError (displayException err)) (fromException err))

    go :: Bool -> IO ()
    go healthy = do
      write <- atomically (readTQueue (clientOutbox client))
      case write of
        WritePacket packet
          | healthy -> do
              sent <- sendPacket client packet
              case sent of
                Right () -> go True
                Left err -> do
                  atomically (unGetTQueue (clientEvents client) (TransportFailed err))
                  go False
          | otherwise -> go False
        WriteDone done -> do
          atomically (done healthy)
          go healthy

-- | Wait for the writer to deal with everything queued or to end, for at
-- most the ping timeout.
flushWrites :: Config -> Client -> IO ()
flushWrites config client = do
  flushed <- newEmptyTMVarIO
  atomically (writeTQueue (clientOutbox client) (WriteDone (\_ -> putTMVar flushed ())))
  void . timeout (microseconds (configPingTimeout config)) . atomically $
    readTMVar flushed `orElse` readTMVar (clientWriterDone client)

-- | Whether a connection closed for this reason may still take what is
-- queued. After a ping timeout, connect silence or a transport failure the
-- peer is taken to be gone.
flushable :: CloseReason -> Bool
flushable ClosedByUser = True
flushable ClosedByServer {} = True
flushable ClosedRefused {} = True
flushable ClosedProtocolError {} = True
flushable ClosedAuthFailed {} = True
flushable ClosedPingTimeout = False
flushable ClosedConnectSilence = False
flushable ClosedTransport {} = False

startAuthHandler :: Client -> Auth -> IO ()
startAuthHandler client auth =
  case clientAuth client of
    Nothing ->
      atomically (post client (AuthFailed (Text.pack "no authentication handler: optionsAuth is Nothing")))
    Just handler -> do
      worker <- asyncWithUnmask \unmask -> do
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
    answer :: AuthHandler -> IO Auth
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
    Right bytes ->
      first (\err -> fromMaybe (userError (displayException err)) (fromException err))
        <$> tryAny (transportSend (clientTransport client) bytes)

complete :: Client -> RequestId -> Outcome -> STM ()
complete client requestId outcome = do
  pending <- readTVar (clientPending client)
  forM_ (Map.lookup requestId pending) \result -> do
    void (tryPutTMVar result outcome)
    writeTVar (clientPending client) (Map.delete requestId pending)

markClosed :: Client -> CloseReason -> STM ()
markClosed client reason = modifyTVar' (clientClosed client) (<|> Just reason)

finish :: Config -> Client -> CloseReason -> Maybe Engine -> IO ()
finish config client reason final = do
  atomically (markClosed client reason)
  when (isJust final && flushable reason) (flushWrites config client)
  closeQuietly (clientTransport client)
  readTVarIO (clientWorkers client) >>= mapM_ cancel
  kept <- traverse (atomically . dropStranded client) final
  atomically $ do
    pending <- swapTVar (clientPending client) Map.empty
    forM_ pending \result -> tryPutTMVar result (LocalFailure NotConnected)
    void (tryPutTMVar (clientEnded client) ())
  forM_ kept (persistSession client)
  atomically $ do
    forM_ kept (tryPutTMVar (clientFinalEngine client))
    void (tryPutTMVar (clientFinished client) ())

-- | Take the QoS 2 messages that never reached the delivery queue out of the
-- inbox and out of the session. No PUBREC went out for them, so the server
-- sends them again when the session resumes (v5 [MQTT-4.4.0-1]), and that
-- copy is delivered. A message whose identifier the session no longer holds
-- stays: its session ended with the connection, so nothing is sent again.
dropStranded :: Client -> Engine -> STM Engine
dropStranded client engine = do
  strays <- flushTQueue (clientInbox client)
  let dropped, kept :: [(Maybe PacketId, Message PublishProperties)]
      (dropped, kept) = partition stranded strays
  mapM_ (writeTQueue (clientInbox client)) kept
  modifyTVar' (clientInboxSize client) (subtract (length dropped))
  pure (forgetInbound [packetId | (Just packetId, _) <- dropped] engine)
  where
    stranded :: (Maybe PacketId, Message PublishProperties) -> Bool
    stranded (packetId, message) =
      messageQoS message == ExactlyOnce && any (`Set.member` engineInboundQoS2 engine) packetId

readerThread :: Client -> IO ()
readerThread client = readMore ByteString.empty
  where
    readMore :: ByteString -> IO ()
    readMore buffer = receiveChunk (\chunk -> decodeAll (buffer <> chunk))

    -- | Read the rest of a frame of this size, joining its chunks once.
    fill :: Int -> [ByteString] -> Int -> IO ()
    fill size chunks held
      | held >= size = decodeAll (ByteString.concat (reverse chunks))
      | otherwise = receiveChunk (\chunk -> fill size (chunk : chunks) (held + ByteString.length chunk))

    receiveChunk :: (ByteString -> IO ()) -> IO ()
    receiveChunk continue = do
      awaitInboxSpace
      received <-
        first (\err -> fromMaybe (userError (displayException err)) (fromException err))
          <$> tryAny (transportRecv (clientTransport client) readSize)
      case received of
        Left err -> atomically (post client (TransportFailed err))
        Right chunk
          | ByteString.null chunk -> atomically (post client (TransportFailed endOfStream))
          | otherwise -> continue chunk

    -- | Wait while the inbox is full, and tell the engine of the wait, so
    -- that a PINGRESP not read meanwhile does not count as a ping timeout.
    awaitInboxSpace :: IO ()
    awaitInboxSpace = do
      full <- atomically do
        full <- inboxFull
        full <$ when full (post client ReadPaused)

      when full $ atomically do
        full' <- inboxFull
        check (not full')
        post client ReadResumed

    inboxFull :: STM Bool
    inboxFull = (>= clientInboxLimit client) <$> readTVar (clientInboxSize client)

    decodeAll :: ByteString -> IO ()
    decodeAll buffer
      | Just limit <- clientReceiveLimit client
      , Just size <- frameSize buffer
      , size > limit =
          atomically (post client Oversized)
      | otherwise =
          case decodePacket (clientVersion client) buffer of
            NeedMore
              | Just size <- frameSize buffer
              , size > ByteString.length buffer ->
                  fill size [buffer] (ByteString.length buffer)
              | otherwise -> readMore buffer
            Decoded packet rest -> do
              atomically (post client (Received packet))
              decodeAll rest
            DecodeFailed err -> atomically (post client (Malformed err))

    endOfStream :: IOError
    endOfStream = mkIOError eofErrorType "Network.MQTT.Client: peer closed the connection" Nothing Nothing

readSize :: Int
readSize = 4096

tickerThread :: Client -> IO ()
tickerThread client = forever do
  now <- getMonotonicTimeNSec
  atomically (post client (Tick (MonoTime now)))
  threadDelay tickInterval

tickInterval :: Int
tickInterval = 250000

-- | Nanoseconds as the microseconds 'System.Timeout.timeout' takes, rounded
-- up. A wait too long for 'System.Timeout.timeout' to count is cut to the
-- longest it can.
microseconds :: Word64 -> Int
microseconds ns = fromIntegral (min longest (ns `div` 1000 + min 1 (ns `mod` 1000)))
  where
    longest :: Word64
    longest = fromIntegral (maxBound :: Int) `div` 2000

deliveryThread :: Client -> IO ()
deliveryThread client = forever $ atomically do
  (packetId, message) <- readTQueue (clientInbox client)
  writeTBQueue (clientDelivery client) message
  modifyTVar' (clientInboxSize client) (subtract 1)
  forM_ packetId (post client . Enqueued)
