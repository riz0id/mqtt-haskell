module Network.MQTT.Client.Threads
  (
    engineThread,
    readerThread,
    tickerThread,
    deliveryThread,
    shutdown,
    tickInterval
  )
where

import Control.Applicative ((<|>))
import Control.Concurrent (threadDelay)
import Control.Concurrent.Async (Async, asyncWithUnmask, cancel, poll)
import Control.Concurrent.STM
  ( STM,
    atomically,
    modifyTVar',
    orElse,
    readTMVar,
    readTQueue,
    readTVar,
    readTVarIO,
    retry,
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
import Control.Exception.Safe (tryAny)
import Control.Monad (filterM, forM_, forever, void, when)
import Data.Bifunctor (first)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isNothing)
import Data.Text qualified as Text
import GHC.Clock (getMonotonicTimeNSec)
import System.IO.Error (eofErrorType, mkIOError)

import Network.MQTT.Client.ConnectOptions (AuthHandler, Transport (..))
import Network.MQTT.Client.Internal (Client (..))
import Network.MQTT.Client.Session (persistSession)
import Network.MQTT.Client.Transport (closeQuietly)
import Network.MQTT.Codec (DecodeResult (..), decodePacket, encodedLength, encodePacket, frameSize)
import Network.MQTT.Engine (Engine, step)
import Network.MQTT.Engine.Config (Config)
import Network.MQTT.Engine.Input (Input (..))
import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Auth (Auth)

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
    Right (reason, final) -> finish client reason final
    Left (err :: SomeException) ->
      finish client (ClosedTransport (fromMaybe (userError (displayException err)) (fromException err))) Nothing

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
          closing <- perform True outputs
          maybe (go next) (\reason -> pure (reason, Just next)) closing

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

finish :: Client -> CloseReason -> Maybe Engine -> IO ()
finish client reason final = do
  atomically (markClosed client reason)
  closeQuietly (clientTransport client)
  readTVarIO (clientWorkers client) >>= mapM_ cancel
  forM_ final (persistSession client)
  atomically $ do
    pending <- swapTVar (clientPending client) Map.empty
    forM_ pending \result -> tryPutTMVar result (LocalFailure NotConnected)
    forM_ final (tryPutTMVar (clientFinalEngine client))
    void (tryPutTMVar (clientFinished client) ())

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
      atomically $ do
        size <- readTVar (clientInboxSize client)
        when (size >= clientInboxLimit client) retry
      received <-
        first (\err -> fromMaybe (userError (displayException err)) (fromException err))
          <$> tryAny (transportRecv (clientTransport client) readSize)
      case received of
        Left err -> atomically (post client (TransportFailed err))
        Right chunk
          | ByteString.null chunk -> atomically (post client (TransportFailed endOfStream))
          | otherwise -> continue chunk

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
