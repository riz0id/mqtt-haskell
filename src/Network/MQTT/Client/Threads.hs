module Network.MQTT.Client.Threads
  (
    engineThread,
    readerThread,
    writerThread,
    writeBatch,
    tickerThread,
    deliveryThread,
    authThread,
    shutdown,
    tickInterval,
    microseconds
  )
where

import Control.Concurrent.Async (Async, waitCatch, waitCatchSTM, withAsync)
import Control.Concurrent.STM (STM, atomically, check, flushTQueue, modifyTVar',
                               newEmptyTMVarIO, orElse, putTMVar, readTMVar,
                               readTQueue, readTVar, retry, swapTVar,
                               tryPutTMVar, unGetTQueue, writeTBQueue,
                               writeTQueue, writeTVar)
import Control.Exception (SomeException, displayException, fromException,
                          throwIO, try)
import Control.Exception.Safe (tryAny, withException)
import Control.Monad (forM_, forever, unless, void, when)
import Data.Bifunctor (first)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isJust, isNothing)
import Data.Set qualified as Set
import Data.Text qualified as Text
import Data.Word (Word64)
import Nanotime (TimeDelta, currentTime, tdMag, threadDelayDelta,
                 timeDeltaFromNanos)
import System.IO.Error (eofErrorType, mkIOError)
import System.Timeout (timeout)

import Network.MQTT.Client.ConnectOptions (AuthHandler, Transport (..))
import Network.MQTT.Client.Internal (Client (..), InboxEntry, Write (..),
                                     awaitFinished, clientAuth,
                                     clientInboxLimit, clientInboxSize,
                                     clientReceiveLimit, clientTransport,
                                     clientVersion, closePhase, endPhase,
                                     extractInbox, finishPhase, forcePacket,
                                     phaseReason, pushInbox, tryTakeInbox)
import Network.MQTT.Client.Session (persistSession)
import Network.MQTT.Client.Transport (closeQuietly)
import Network.MQTT.Client.WriteBuffer (WriteBuffer, fillWriteBuffer,
                                        newWriteBuffer, trimWriteBuffer)
import Network.MQTT.Codec (EncodeError, Encoding (..), Parsed (..),
                           PayloadCheck (..), decodePacket, encodeFrameWith,
                           frameSize)
import Network.MQTT.Core (QoS (..))
import Network.MQTT.Engine (Engine (..), forgetInbound, step)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Input (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (AuthFailure (..), CloseReason (..),
                                   Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Auth (Auth)

--------------------------------------------------------------------------------

shutdown :: Client -> IO ()
shutdown client = do
  atomically (void (tryPutTMVar (clientStop client) ()))
  atomically (awaitFinished client)

post :: Client -> Input -> STM ()
post client = writeTQueue (clientEvents client)

-- | Run the engine, with the other threads running for as long as it does. An
-- exception that ends one of them is reported to the engine as a transport
-- failure, or as an encode failure if it is the writer's 'EncodeError'. The
-- authentication thread is the outermost, so a handler that is slow to stop
-- holds up only the end of this thread, after the connection has finished.
engineThread :: Config -> Client -> Engine -> IO ()
engineThread config client engine = withAuth do
  final <-
    child readerThread \_ ->
      child writerThread \writer ->
        child tickerThread \_ ->
          child deliveryThread \_ -> do
            (reason, final) <- either died id <$> try (engineLoop config client engine)
            atomically (markClosed client reason)
            when (isJust final && flushable reason) (flushWrites config client writer)
            closeQuietly (clientTransport client)
            pure final
  kept <- traverse (atomically . dropStranded client) final
  atomically $ do
    pending <- swapTVar (clientPending client) Map.empty
    forM_ pending \result -> tryPutTMVar result (LocalFailure NotConnected)
    modifyTVar' (clientPhase client) endPhase
  forM_ kept (persistSession client)
  atomically (modifyTVar' (clientPhase client) (finishPhase kept))
  where
    child :: (Client -> IO ()) -> (Async () -> IO a) -> IO a
    child body = withAsync (body client `withException` failed)

    withAuth :: IO a -> IO a
    withAuth body =
      case clientAuth client of
        Nothing      -> body
        Just handler -> withAsync (authThread client handler) (const body)

    failed :: SomeException -> IO ()
    failed err = atomically (unGetTQueue (clientEvents client) (failureInput err))

    died :: SomeException -> (CloseReason, Maybe Engine)
    died err = (ClosedTransport (transportError err), Nothing)

-- | What the exception that ended a thread is reported to the engine as.
failureInput :: SomeException -> Input
failureInput err = maybe (TransportFailed (transportError err)) EncodeFailed (fromException err)

-- | The exception as the 'IOError' a transport failure is reported with.
transportError :: SomeException -> IOError
transportError err = fromMaybe (userError (displayException err)) (fromException err)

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
          now <- currentTime
          let next :: Engine
              outputs :: [Output]
              (next, outputs) = step config now input engine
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
          atomically (pushInbox (clientInbox client) (packetId, message))
          perform sending rest
        Complete requestId outcome -> do
          atomically
            if sending
              then writeTQueue (clientOutbox client) (WriteDone (complete client requestId outcome))
              else complete client requestId outcome
          perform sending rest
        AuthChallenge auth -> do
          atomically
            case clientAuth client of
              Nothing -> post client (AuthFailed AuthHandlerMissing)
              Just _  -> writeTQueue (clientChallenges client) auth
          perform sending rest
        Close reason -> do
          _ <- perform sending rest
          pure (Just reason)

-- | Write the queued packets, in order, with everything queued at the time
-- in one write. A write that fails ends the thread with its exception, so
-- nothing more is written.
writerThread :: Client -> IO ()
writerThread client = do
  buffer <- newWriteBuffer
  forever do
    writes <- atomically do
      next <- readTQueue (clientOutbox client)
      rest <- flushTQueue (clientOutbox client)
      pure (next : rest)
    writeBatch client buffer writes

-- | Write the packets among these in one write, from the buffer, then run
-- what waits for them. A buffer the batch has grown large is given up once
-- it is written. A packet that cannot be encoded ends the batch before
-- it: the ones before it are written, and the encoding error is thrown. The
-- engine has checked the payloads marked as UTF-8.
writeBatch :: Client -> WriteBuffer -> [Write] -> IO ()
writeBatch client buffer writes = do
  unless (encodingLength encoding == 0) do
    transportSend (clientTransport client) =<< fillWriteBuffer buffer encoding
    trimWriteBuffer buffer
  mapM_ atomically dones
  forM_ failure throwIO
  where
    encoding :: Encoding
    dones :: [STM ()]
    failure :: Maybe EncodeError
    (encoding, dones, failure) = batch writes

    batch :: [Write] -> (Encoding, [STM ()], Maybe EncodeError)
    batch [] = (mempty, [], Nothing)
    batch (WriteDone done : rest) = (later, done : laterDones, laterFailure)
      where
        (later, laterDones, laterFailure) = batch rest
    batch (WritePacket packet : rest) =
      case encodeFrameWith TrustPayload (clientVersion client) packet of
        Left err    -> (mempty, [], Just err)
        Right frame -> (frame <> later, laterDones, laterFailure)
      where
        (later, laterDones, laterFailure) = batch rest

-- | Wait for the writer to write everything queued, for it to end, or for
-- the connection to be stopped, for at most the ping timeout.
flushWrites :: Config -> Client -> Async () -> IO ()
flushWrites config client writer = do
  flushed <- newEmptyTMVarIO
  atomically (writeTQueue (clientOutbox client) (WriteDone (putTMVar flushed ())))
  void . timeout (microseconds (configPingTimeout config)) . atomically $
    readTMVar flushed `orElse` void (waitCatchSTM writer) `orElse` readTMVar (clientStop client)

-- | Whether a connection closed for this reason may still take what is
-- queued. After a ping timeout, connect silence or a transport failure the
-- peer is taken to be gone.
flushable :: CloseReason -> Bool
flushable ClosedByUser             = True
flushable ClosedByServer {}        = True
flushable ClosedRefused {}         = True
flushable ClosedMalformedPacket {} = True
flushable ClosedProtocolError {}   = True
flushable ClosedAuthFailed {}      = True
flushable ClosedEncodeFailed {}    = False
flushable ClosedPingTimeout        = False
flushable ClosedConnectSilence     = False
flushable ClosedTransport {}       = False

-- | Answer the server's challenges with the handler, one at a time. Each call
-- runs in a thread of its own, so that any exception it throws, asynchronous
-- ones included, is a failed answer.
authThread :: Client -> AuthHandler -> IO ()
authThread client handler = forever do
  auth <- atomically (readTQueue (clientChallenges client))
  answered <- withAsync (answer auth) waitCatch
  atomically (post client (either failure AuthAnswer answered))
  where
    failure :: SomeException -> Input
    failure = AuthFailed . AuthHandlerFailed . Text.pack . displayException

    answer :: Auth -> IO Auth
    answer auth = do
      reply <- handler auth
      forcePacket client (AuthPacket reply)
      pure reply

complete :: Client -> RequestId -> Outcome -> STM ()
complete client requestId outcome = do
  pending <- readTVar (clientPending client)
  forM_ (Map.lookup requestId pending) \result -> do
    void (tryPutTMVar result outcome)
    writeTVar (clientPending client) (Map.delete requestId pending)

markClosed :: Client -> CloseReason -> STM ()
markClosed client reason = modifyTVar' (clientPhase client) (closePhase reason)

-- | Take the QoS 2 messages that never reached the delivery queue out of the
-- inbox and out of the session. No PUBREC went out for them, so the server
-- sends them again when the session resumes (v5 [MQTT-4.4.0-1]), and that
-- copy is delivered. A message whose identifier the session no longer holds
-- stays: its session ended with the connection, so nothing is sent again.
dropStranded :: Client -> Engine -> STM Engine
dropStranded client engine = do
  dropped <- extractInbox (clientInbox client) stranded
  pure (forgetInbound [packetId | (Just packetId, _) <- dropped] engine)
  where
    stranded :: InboxEntry -> Bool
    stranded (packetId, message) =
      messageQoS message == ExactlyOnce && any (`Set.member` engineInboundQoS2 engine) packetId

readerThread :: Client -> IO ()
readerThread client = readMore ByteString.empty
  where
    readMore :: ByteString -> IO ()
    readMore buffer = receiveChunk readSize (\chunk -> decodeAll (buffer <> chunk))

    -- | Read the rest of a frame of this size, joining its chunks once. A
    -- frame longer than one read is read to its end and no further, so that
    -- its buffer holds no other packet.
    fill :: Int -> [ByteString] -> Int -> IO ()
    fill size chunks held
      | held >= size = decodeAll (ByteString.concat (reverse chunks))
      | otherwise = receiveChunk wanted (\chunk -> fill size (chunk : chunks) (held + ByteString.length chunk))
      where
        wanted :: Int
        wanted
          | size > readSize = min readSize (size - held)
          | otherwise = readSize

    receiveChunk :: Int -> (ByteString -> IO ()) -> IO ()
    receiveChunk wanted continue = do
      open <- awaitInboxSpace
      if open
        then do
          received <- first transportError <$> tryAny (transportRecv (clientTransport client) wanted)
          case received of
            Left err -> atomically (post client (TransportFailed err))
            Right chunk
              | ByteString.null chunk -> atomically (post client (TransportFailed endOfStream))
              | otherwise -> continue chunk
        else discard

    -- | Read and drop what the peer still sends, until the stream ends. The
    -- connection has closed and nothing reads the events, but the peer must
    -- not be left blocked, nor its data unread when the transport closes.
    discard :: IO ()
    discard = do
      received <- tryAny (transportRecv (clientTransport client) readSize)
      case received of
        Right chunk | not (ByteString.null chunk) -> discard
        _                                         -> pure ()

    -- | Wait while the inbox is full, and tell the engine of the wait, so
    -- that a PINGRESP not read meanwhile does not count as a ping timeout.
    -- Returns whether the connection is still open.
    awaitInboxSpace :: IO Bool
    awaitInboxSpace = do
      (open, full) <- atomically do
        open <- isOpen
        full <- inboxFull
        (open, full) <$ when (open && full) (post client ReadPaused)
      if open && full
        then atomically do
          open' <- isOpen
          full' <- inboxFull
          check (not open' || not full')
          open' <$ when open' (post client ReadResumed)
        else pure open

    isOpen :: STM Bool
    isOpen = isNothing . phaseReason <$> readTVar (clientPhase client)

    inboxFull :: STM Bool
    inboxFull = (>= clientInboxLimit client) <$> clientInboxSize client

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
  atomically (post client Tick)
  threadDelayDelta tickInterval

tickInterval :: TimeDelta
tickInterval = timeDeltaFromNanos (250000000 :: Word64)

-- | A wait as the microseconds 'System.Timeout.timeout' takes, rounded up. A
-- wait too long for 'System.Timeout.timeout' to count is cut to the longest
-- it can.
microseconds :: TimeDelta -> Int
microseconds wait = fromIntegral (min longest (ns `div` 1000 + min 1 (ns `mod` 1000)))
  where
    ns :: Word64
    ns = tdMag (max mempty wait)

    longest :: Word64
    longest = fromIntegral (maxBound :: Int) `div` 2000

deliveryThread :: Client -> IO ()
deliveryThread client = forever $ atomically do
  taken <- tryTakeInbox (clientInbox client)
  (packetId, message) <- maybe retry pure taken
  writeTBQueue (clientDelivery client) message
  forM_ packetId (post client . Enqueued)
