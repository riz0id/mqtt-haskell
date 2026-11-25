
module Network.MQTT.Client
  ( -- * Client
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
    -- * ConnectError
    ConnectError (..),
    -- * TCP
    tcpTransport
  )
where

import Control.Applicative ((<|>))
import Control.Concurrent
  ( ThreadId,
    forkIOWithUnmask,
    killThread,
    myThreadId,
    threadDelay,
  )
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
import Control.Monad (forM_, forever, replicateM, void, when)
import Data.ByteString (ByteString)
import qualified Data.ByteString as ByteString
import Data.List.NonEmpty (NonEmpty)
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe, isNothing)
import Data.Text (Text)
import qualified Data.Text as Text
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)
import Network.Socket (HostName, ServiceName)
import qualified Network.Socket as Socket
import qualified Network.Socket.ByteString as SocketBytes
import System.IO.Error (eofErrorType, mkIOError)
import System.Timeout (timeout)

import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Session
  ( Snapshot (..),
    SessionStore (..),
    loadSession,
    nowSeconds,
    restoreSession,
    snapshotFlowCount,
    snapshotSession
  )
import Network.MQTT.Client.ConnectOptions
  ( AuthHandler,
    ConnectOptions (..),
    SessionPolicy (..),
    Transport (..)
  )
import Network.MQTT.Codec (DecodeResult (..), decodePacket, encodePacket, frameSize)
import Network.MQTT.Codec.Property (emptyProperties)
import Network.MQTT.Engine (Engine (..), newEngine, step)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.Property (Properties (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.ReasonCode (ReasonCode, reasonNormalDisconnection)
import Network.MQTT.Subscription (Subscription)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)

-- Client ----------------------------------------------------------------------

-- | A connection handle, shared between the application and the runtime threads.
data Client = Client
  { clientEvents :: TQueue Input
    -- ^ everything the engine thread must process
  , clientPending :: TVar (Map RequestId (TMVar Outcome))
    -- ^ callers waiting for a result
  , clientNextRequest :: TVar Word64
    -- ^ source of fresh 'RequestId' values
  , clientDelivery :: TBQueue Message
    -- ^ inbound messages waiting for the application
  , clientInbox :: TQueue (Maybe PacketId, Message)
    -- ^ messages from the engine waiting for the delivery worker, with the
    -- packet identifier to acknowledge; unbounded, so the engine never blocks
  , clientInboxSize :: TVar Int
    -- ^ number of entries in 'clientInbox'
  , clientInboxLimit :: Int
    -- ^ the reader stops reading while 'clientInboxSize' is at least this
  , clientClosed :: TVar (Maybe CloseReason)
    -- ^ why the connection closed; 'Nothing' while it is open
  , clientFinished :: TMVar ()
    -- ^ filled once the transport is closed and every thread has stopped
  , clientWorkers :: TVar [ThreadId]
    -- ^ the reader, ticker and delivery worker, and any authentication
    -- handler thread still running
  , clientEngineThread :: TMVar ThreadId
    -- ^ the engine thread
  , clientFinalEngine :: TMVar Engine
    -- ^ the engine as the step that closed the connection left it, with its
    -- session state; filled by 'finish' when the engine thread ended with
    -- 'Close', and empty while the connection is open or when the thread was
    -- killed or died, and after 'reconnect' has taken it; a failed
    -- 'reconnect' fills it with the engine its attempt ended in
  , clientTransport :: Transport
    -- ^ the byte stream the connection runs over
  , clientVersion :: ProtocolVersion
    -- ^ the protocol version spoken on the connection
  , clientClientId :: ClientId
    -- ^ the ClientId of the CONNECT, from 'optionsClientId'; it identifies
    -- the session state (v5 §3.1.3.1, [MQTT-3.1.3-2]), so 'reconnect'
    -- refuses another
  , clientReceiveLimit :: Maybe Int
    -- ^ our Maximum Packet Size from the CONNECT (v5 §3.1.2.11.4): the reader
    -- reads no packet larger than this; 'Nothing' means no limit
  , clientSessionStore :: Maybe SessionStore
    -- ^ where the session is kept between connections; from
    -- 'optionsSessionStore'
  , clientAuth :: Maybe AuthHandler
    -- ^ answers the server's AUTH challenges; from 'optionsAuth'
  }

-- | Open an MQTT connection over 'optionsTransport': send CONNECT and wait for
-- CONNACK. The client takes ownership of the transport and closes it when the
-- connection ends, including when this call fails.
--
-- If no CONNACK arrives within 'optionsConnectTimeout' (default 30 seconds),
-- the connection is closed and the call fails with 'ConnectTimeout' (plan §8:
-- undefined timeouts are configurable, with documented defaults).
--
-- On MQTT 3.1.1 a zero-byte client identifier requires CleanSession 1 (v3
-- [MQTT-3.1.3-7]), so an empty 'optionsClientId' with 'PersistentSession'
-- fails with 'ConnectEmptyClientId': nothing is sent and the transport is
-- closed. MQTT 5.0 has no such rule (v5 §3.1.3.1).
--
-- An authentication handler ('optionsAuth') without an Authentication Method
-- in 'optionsProperties' could never run, since the server sends AUTH only
-- when the CONNECT has a method (v5 [MQTT-4.12.0-6]). The call fails with
-- 'ConnectLocalFailure' 'AuthMethodMissing': nothing is sent and the
-- transport is closed. With a method and no handler, an AUTH challenge from
-- the server closes the connection with 'ClosedAuthFailed' (see
-- 'startAuthHandler').
--
-- If the call is interrupted by an asynchronous exception, for example from
-- 'System.Timeout.timeout', every thread it started is stopped and the
-- transport is closed before the exception propagates.
--
-- Without 'optionsSessionStore' the new client starts with no session state,
-- so 'connect' never resumes a session. A client with no session state must
-- close the connection when CONNACK has Session Present 1 (v5 §3.2.2.2,
-- [MQTT-3.2.2-4]; v3 §3.2.2.2): it has no record of what the server would
-- resend. So with 'PersistentSession', if the server still holds a session for
-- the client identifier, for example from before a process restart, the call
-- sends DISCONNECT 0x82 on 5.0 (nothing on 3.1.1), closes, and fails with
-- 'ConnectProtocolError'. To drop the server's session, connect once with
-- 'CleanSession'. To continue the session of a closed client in the same
-- process, and resend its unacknowledged QoS 1 and 2 messages, use 'reconnect'.
--
-- With 'optionsSessionStore', a 'PersistentSession' connect with a ClientId
-- starts from the session the store holds for it, if there is one and it has
-- not expired, so a new process can resume the session (see
-- "Network.MQTT.Session"). A 'CleanSession' connect deletes the stored session
-- first. When a connection ends, its session is written to the store if it
-- outlives the connection (v5 [MQTT-3.1.2-23]). A connection that was never
-- accepted leaves the stored session as it was. A connect with an empty
-- ClientId loads nothing: to resume after a restart, connect with the
-- identifier the server assigned (see 'ConnAck').
connect :: ConnectOptions -> IO (Either ConnectError (Client, ConnAck))
connect options = do
  next <- newTVarIO 0
  initial <- startingEngine options next
  result <- connectFrom options next initial
  pure (either (Left . fst) Right result)

-- | The engine a connect starts from. With a 'SessionStore' and a ClientId, a
-- 'CleanSession' connect first deletes the stored session, since the session it
-- names is a new one (v5 [MQTT-3.1.2-4]; v3 [MQTT-3.1.2-6]). A
-- 'PersistentSession' connect starts from the stored session for the ClientId,
-- when there is one that is well formed, has not expired, and was written at
-- the same protocol version (see 'loadSession'). Otherwise it starts fresh.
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
                  -- The messages count their expiry from this moment, on the clock
                  -- the engine's ticks use (see 'restoredEngine').
                  restoredAt <- MonoTime <$> getMonotonicTimeNSec
                  pure (restoreSession (optionsConfig options) (optionsVersion options) requests restoredAt snap)
                _ -> pure fresh
    _ -> pure fresh
  where
    clientId = optionsClientId options
    fresh = newEngine (optionsVersion options) (optionsConfig options)

-- | Write the session of a connection that has ended to the client's store,
-- or delete what the store holds when the session ended (see 'sessionOutlives').
-- The engine is the one the closing step left, so a CONNACK with Session Present
-- 0 has already discarded the session. A store that fails loses the session, and
-- the next connect finds none; the connection's outcome is not changed.
--
-- A connection that was never accepted ended nothing, so the stored session is
-- left as it was, and its saved time is not refreshed. The one exception is a
-- Clean Start CONNECT, which discards the session when it is sent (v5
-- [MQTT-3.1.2-4]): then the store must lose it too.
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

-- | The work of 'connect' and 'reconnect': check the options, start a client
-- whose engine thread runs the given engine and whose 'RequestId' values come
-- from the given counter, send CONNECT and wait for CONNACK. Everything the
-- haddock of 'connect' says about failures, the timeout and interruption
-- holds here.
--
-- A failure also returns the failed client's final engine, taken from its
-- 'clientFinalEngine' once 'clientFinished' is filled: the engine as the
-- step that closed the connection left it, which may differ from the given
-- one (a CONNACK with Session Present 0 discards the session state). It is
-- 'Nothing' when the engine never started (the options were refused) or
-- its thread was killed (the timeout).
connectFrom :: ConnectOptions -> TVar Word64 -> Engine -> IO (Either (ConnectError, Maybe Engine) (Client, ConnAck))
connectFrom options next initial
  | optionsVersion options == MQTT311
  , Text.null (getClientId (optionsClientId options))
  , PersistentSession _ <- optionsSession options = do
      closeQuietly transport
      pure (Left (ConnectEmptyClientId, Nothing))
  | Just _ <- optionsAuth options
  , Nothing <- propAuthenticationMethod (optionsProperties options) = do
      closeQuietly transport
      pure (Left (ConnectLocalFailure AuthMethodMissing, Nothing))
  | otherwise =
      case encodePacket version (ConnectPacket packet) of
        -- Check the CONNECT before starting anything, so a bad option is
        -- reported as a local failure and nothing is sent.
        Left err -> do
          closeQuietly transport
          pure (Left (ConnectLocalFailure (InvalidRequest err), Nothing))
        Right _ -> mask $ \restore -> do
          -- Everything from here until 'connectFrom' returns is undone if an
          -- asynchronous exception arrives: the threads are forked masked, so
          -- none can be killed before its cleanup is installed, and the wait
          -- runs under 'onException'.
          client <- start `onException` closeQuietly transport
          result <- restore (awaitConnack client) `onException` shutdown client
          case result of
            -- Every failure of 'awaitConnack' returns after 'clientFinished'
            -- is filled, so the final engine, if any, is already stored. The
            -- failed client is not returned, so its engine can be taken.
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
      workers <-
        mapM
          (\worker -> forkIOWithUnmask (\unmask -> unmask (worker client)))
          [readerThread, tickerThread, deliveryThread]
      atomically (writeTVar (clientWorkers client) workers)
      engine <- forkIOWithUnmask (\unmask -> engineThread unmask (optionsConfig options) client initial)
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

    -- Nanoseconds to microseconds for 'timeout', rounded up and clamped to
    -- 'Int'.
    micros :: Word64 -> Int
    micros ns = fromIntegral (min (fromIntegral (maxBound :: Int)) ((ns + 999) `div` 1000))

-- | The engine 'Config' the options ask for.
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

-- | How early before the Keep Alive interval ends the engine sends PINGREQ:
-- one 'tickInterval', in nanoseconds. The engine looks at the clock only on
-- a tick, and ticks come at most one 'tickInterval' apart, so the first tick
-- at or after the Keep Alive less this lead is still no later than the end of
-- the interval. The gap between two packets the client sends then never
-- exceeds the Keep Alive (v3 [MQTT-3.1.2-23]; v5 §3.1.2.10).
pingLead :: Word64
pingLead = fromIntegral tickInterval * 1000

-- | The default CONNACK and PINGRESP timeout: 30 seconds, in nanoseconds.
defaultTimeout :: Word64
defaultTimeout = 30000000000

-- | Turn the CONNECT request's outcome into the result of 'connect'. The engine
-- answers the request before it closes, and the engine thread records the
-- close reason before performing any output of that step, so a CONNACK that
-- the engine accepted and then closed on (Session Present 1 after a clean
-- start, plan §5.1, or with no session state, v5 [MQTT-3.2.2-4]) is seen here
-- as a failure.
awaitConnect :: Client -> Outcome -> IO (Either ConnectError (Client, ConnAck))
awaitConnect client outcome =
  case outcome of
    ConnectResult connAck -> do
      closed <- readTVarIO (clientClosed client)
      case closed of
        Nothing -> pure (Right (client, connAck))
        Just reason -> failed reason
    -- The connection closed before CONNACK; the close reason is set before
    -- the request fails.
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

-- | Map the reason a connection closed during 'connect' to a 'ConnectError'.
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

-- | Build the CONNECT packet from the options.
--
-- 'CleanSession' sets Clean Start (3.1.1: CleanSession) to 1 and
-- 'PersistentSession' sets it to 0 (v3 §3.1.2.4; v5 §3.1.2.4). On MQTT 5.0
-- the session policy also sets the Session Expiry Interval (v5 §3.1.2.11.2):
-- absent (0) for 'CleanSession', the given value for 'PersistentSession'; and
-- 'optionsDeliveryCapacity' is advertised as Receive Maximum (v5
-- §3.1.2.11.3), clamped to 1 to 65,535 since 0 is a Protocol Error. MQTT 3.1.1
-- has no properties, so 'optionsProperties' is passed unchanged and the codec
-- rejects a non-empty set.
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
    (cleanStart, expiry) =
      case optionsSession options of
        CleanSession -> (True, Nothing)
        PersistentSession seconds -> (False, Just seconds)

    properties =
      case optionsVersion options of
        MQTT311 -> optionsProperties options
        MQTT50 ->
          (optionsProperties options)
            { propSessionExpiryInterval = expiry
            , propReceiveMaximum =
                Just (fromIntegral (min 65535 (max 1 (optionsDeliveryCapacity options))))
            }

-- | Allocate the shared state of a new connection, drawing 'RequestId'
-- values from the given counter.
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
    -- Only a 5.0 CONNECT carries a Maximum Packet Size; 3.1.1 has no limit.
    receiveLimit =
      case optionsVersion options of
        MQTT50 -> fromIntegral <$> propMaximumPacketSize (optionsProperties options)
        MQTT311 -> Nothing

-- | Publish a message. QoS 0 returns 'PublishSent' once the PUBLISH is
-- written; QoS 1 and 2 return when the server acknowledges it.
--
-- If the connection closes first, the call returns 'LocalFailure'
-- 'NotConnected', but a QoS 1 or 2 message stays in the session: one whose
-- PUBLISH was sent waits for its acknowledgement, and one still waiting for a
-- packet identifier or the send quota waits to be sent. 'reconnect' continues
-- the session and sends it, with DUP=1 if it was sent before (v5
-- [MQTT-4.4.0-1], [MQTT-3.3.1-1]), unless the server answers with Session
-- Present 0. So 'NotConnected' here does not mean the message was not or
-- will not be delivered: delivery is at least once, and a caller that
-- publishes it again after 'reconnect' may deliver it twice. The outcome of
-- the resend is not reported; the request was already answered. (Plan
-- decision: at-least-once across a reconnect, documented, not hidden.)
publish :: Client -> Message -> IO Outcome
publish client message = request client (`CmdPublish` message)

-- | Subscribe to one or more filters. Returns one SUBACK reason code per
-- filter, in order.
subscribe :: Client -> NonEmpty Subscription -> Properties -> IO Outcome
subscribe client subscriptions properties =
  request client (\requestId -> CmdSubscribe requestId subscriptions properties)

-- | Unsubscribe from one or more filters. Returns one UNSUBACK reason code per
-- filter, in order (none on MQTT 3.1.1).
unsubscribe :: Client -> NonEmpty SubscriptionFilter -> Properties -> IO Outcome
unsubscribe client filters properties =
  request client (\requestId -> CmdUnsubscribe requestId filters properties)

-- | Wait for the next inbound message. Messages already queued can still be
-- received after the connection closes. Once the queue is empty and the
-- connection is closed, this throws an end-of-file 'IOError'.
--
-- "Queued" includes every message the engine has accepted for delivery,
-- even one the delivery worker had not yet moved to the application's queue
-- when the connection closed: after the close, 'receive' takes those from the
-- internal queue, in order, once the application's queue is empty. This
-- matters for QoS 2. The engine remembers the packet identifier of a QoS 2
-- message it has delivered until PUBREL, and when a resumed session brings
-- the PUBLISH again it answers PUBREC without delivering it a second time (v5
-- [MQTT-4.3.3-10]). Such a message is therefore received only through this
-- handle, never through the one 'reconnect' returns. A QoS 1 message may be
-- received here and again through the new handle, since the server resends
-- it (v5 [MQTT-4.4.0-1]).
receive :: Client -> IO Message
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
    -- Only once the connection is closed: while it is open, every message
    -- must pass through the delivery worker, which posts 'Enqueued'. The
    -- worker and this both take from the front of 'clientInbox', and this
    -- only when 'clientDelivery' is empty, so the order is kept. End of file
    -- waits for 'finish', after which the engine thread can add no message.
    leftover = do
      closed <- readTVar (clientClosed client)
      when (isNothing closed) retry
      stray <- tryReadTQueue (clientInbox client)
      case stray of
        Just (_, message) -> do
          modifyTVar' (clientInboxSize client) (subtract 1)
          pure (Just message)
        Nothing -> Nothing <$ readTMVar (clientFinished client)

-- | Send DISCONNECT with reason 0x00, close the transport, and stop every
-- thread (v3 [MQTT-3.14.4-1]; v5 [MQTT-3.14.4-1]). Returns once the
-- connection is fully closed. Safe to call more than once; afterwards every
-- request returns 'LocalFailure' 'NotConnected'.
disconnect :: Client -> IO ()
disconnect client = do
  void (request client (`CmdDisconnect` normalDisconnect))
  -- The engine closes the connection in the step that answers the request,
  -- or the connection was already closed.
  atomically (readTMVar (clientFinished client))
  closeQuietly (clientTransport client)
  where
    normalDisconnect =
      Disconnect
        { disconnectReason = reasonNormalDisconnection
        , disconnectProperties = emptyProperties
        }

-- | Open a new connection over 'optionsTransport' that continues the session
-- of a closed client. It works as 'connect' does, with the same checks,
-- timeout and cleanup, and the client takes ownership of the new transport
-- and closes it on every failure. The difference is the starting state: the
-- new client's engine is the old one as the connection's close left it, with
-- its session state (in-flight QoS 1 and 2 messages and their packet
-- identifiers, inbound QoS 2 identifiers, and publishes still waiting to be
-- sent). The new options' settings apply to the new connection, including
-- 'optionsPingTimeout' and 'optionsPayloadFormatCheck'. The two clients share
-- one 'RequestId' counter, so request identifiers stay unique across them.
--
-- 'reconnect' is the only way to resume a session: 'connect' starts with no
-- session state and so refuses Session Present 1 (v5 [MQTT-3.2.2-4]). Here
-- the engine keeps its state, so Session Present 1 is accepted once a
-- connection of this engine has been accepted. If none has (every earlier
-- attempt was refused or failed before CONNACK), the engine still has no
-- session state, and Session Present 1 fails with 'ConnectProtocolError' as
-- in 'connect'.
--
-- The options should ask for a persistent session ('PersistentSession', Clean
-- Start 0) with the same client identifier. CONNACK then decides (v5
-- §3.2.2.2; v3 §3.2.2.2):
--
-- * Session Present 1: the unacknowledged PUBLISHes are sent again with DUP=1
--   and their original packet identifiers, and the unacknowledged PUBRELs
--   again, in order (v5 [MQTT-4.4.0-1], [MQTT-3.3.1-1]). Their outcomes are
--   not reported: the requests that sent them were answered with
--   'NotConnected' when the old connection closed (see 'publish'). Delivery
--   across a reconnect is at least once.
-- * Session Present 0: the session state is discarded (v5 [MQTT-3.2.2-5]),
--   and nothing is resent. Clean Start 1 gets Session Present 0 (v5
--   [MQTT-3.2.2-2]; v3 [MQTT-3.2.2-1]).
--
-- The send quota (v5 §4.9) and the topic alias tables (v5 §3.3.2.3.4) belong
-- to the connection, so they start again on the new one.
--
-- The new client's queue of inbound messages starts empty. Messages the old
-- client accepted but the application has not received stay readable through
-- the old client's 'receive', until it reports end of file.
--
-- Fails with 'ConnectLocalFailure', and changes nothing on the old client:
--
-- * 'AlreadyConnected' while the old connection is open;
-- * 'NotConnected' when the old client kept no engine: its engine thread was
--   killed or died with an exception, or another 'reconnect' from it is
--   running or has succeeded (reconnect from the newest client instead);
-- * 'VersionChanged' when 'optionsVersion' is not the old client's protocol
--   version;
-- * 'ClientIdChanged' when 'optionsClientId' is given and is not the
--   session's ClientId, since the ClientId identifies the session state (v5
--   §3.1.3.1, [MQTT-3.1.3-2]). The session's ClientId is the one the CONNECT
--   gave, or the one the server assigned when the CONNECT gave none. An empty
--   'optionsClientId' continues the session with that assigned ClientId, so
--   the server resumes the session rather than starting a new one.
--
-- In each of these cases nothing is sent and the new transport is closed.
--
-- If the connect itself fails, 'reconnect' may be tried again from the old
-- client, which then holds the engine the failed attempt ended in, since that
-- attempt may have changed the session state: a CONNACK accepted with Session
-- Present 0 discards it (v5 [MQTT-3.2.2-5]) even if the connection then closes
-- at once, and a refused CONNACK keeps it. So a later Session Present 1 never
-- resends a message the server no longer holds. When the attempt kept no
-- engine (its engine thread was killed, for example by the timeout or an
-- interruption), the old client keeps the engine it had.
reconnect :: Client -> ConnectOptions -> IO (Either ConnectError (Client, ConnAck))
reconnect old options = do
  closed <- readTVarIO (clientClosed old)
  case closed of
    Nothing -> refuse AlreadyConnected
    Just _ -> do
      -- The close reason is recorded before the closing step's outputs are
      -- performed; the engine is kept only once 'finish' has run.
      atomically (readTMVar (clientFinished old))
      mask $ \restore -> do
        -- Taken, so that two reconnects from one client cannot both continue
        -- the session; if this one fails, the failed attempt's final engine
        -- is put back, or this one when the attempt kept none.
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

-- | Whether the options name the session of the engine. A ClientId given must
-- be the session's, which the CONNECT or the server's assignment set (v5
-- [MQTT-3.1.3-2]); none given continues it.
sameSession :: ConnectOptions -> Engine -> Bool
sameSession options engine =
  Text.null (getClientId (optionsClientId options))
    || Just (optionsClientId options) == engineSessionClientId engine

-- | The options a reconnect sends. When none gives a ClientId, the session's
-- is used, the one the server assigned to it (v5 [MQTT-3.1.3-2]), so the
-- server resumes that session and not a new one.
resumedOptions :: ConnectOptions -> Engine -> ConnectOptions
resumedOptions options engine
  | Text.null (getClientId (optionsClientId options)) =
      options {optionsClientId = fromMaybe (optionsClientId options) (engineSessionClientId engine)}
  | otherwise = options

-- | Re-authenticate the open connection (v5 §4.12.1). Sends AUTH with reason
-- 0x19 and the given properties; the Authentication Method is always the
-- CONNECT's, whatever the given one says (v5 [MQTT-4.12.1-1]). Each AUTH
-- challenge from the server goes to 'optionsAuth', and the call returns
-- 'Reauthenticated' with the server's final AUTH once it reports success.
-- Other requests keep working meanwhile.
--
-- Fails with 'LocalFailure': 'NotAuthenticated' when the CONNECT had no
-- Authentication Method, 'AuthInProgress' while another exchange runs, and
-- 'NotConnected' when the connection is closed or closes before the exchange
-- ends. A failed re-authentication closes the connection (v5
-- [MQTT-4.12.1-2]); 'closeReason' then says why.
reauthenticate :: Client -> Auth -> IO Outcome
reauthenticate client auth = request client (`CmdReauthenticate` auth)

-- | Why the connection closed, or 'Nothing' while it is open.
closeReason :: Client -> IO (Maybe CloseReason)
closeReason client = readTVarIO (clientClosed client)

-- | The Server Reference of a close, if the server sent one: from the
-- DISCONNECT of 'ClosedByServer' or the refusing CONNACK of 'ClosedRefused'
-- (v5 §3.2.2.3.16, §3.14.2.2.5). The server sends it with reason 0x9C, Use
-- another server, or 0x9D, Server moved (v5 §4.11). It is a space-separated
-- list whose format the specification leaves open. The client never follows
-- it; reconnecting elsewhere is the caller's choice (v5 §4.11 lets the client
-- ignore it).
serverReference :: CloseReason -> Maybe Text
serverReference reason =
  case reason of
    ClosedByServer packet -> propServerReference (disconnectProperties packet)
    ClosedRefused connAck -> propServerReference (connAckProperties connAck)
    _ -> Nothing

-- | Post a command and wait for its outcome. Returns 'NotConnected' at once if
-- the connection has closed. A request registered before the close is
-- answered by the engine or failed by 'finish', so no caller waits forever.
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

-- | Stop the connection from outside the engine thread: kill the engine
-- thread, whose cleanup closes everything, and wait for it.
shutdown :: Client -> IO ()
shutdown client = do
  engine <- atomically (readTMVar (clientEngineThread client))
  killThread engine
  atomically (readTMVar (clientFinished client))

-- | Post an input for the engine thread.
post :: Client -> Input -> STM ()
post client = writeTQueue (clientEvents client)

-- ConnectError ----------------------------------------------------------------

-- | Why 'connect' failed. In every case the transport is closed.
data ConnectError
  = ConnectRefused ConnAck
    -- ^ the server answered CONNACK with a refusal (v3 §3.2.2.3; v5 §3.2.2.2)
  | ConnectTransportFailed IOError
    -- ^ the transport failed or the server closed it before the connection
    -- was established
  | ConnectProtocolError ReasonCode Text
    -- ^ the server broke the protocol during the connect, for example a
    -- packet other than CONNACK first (v3 [MQTT-3.2.0-1]) or Session Present
    -- 1 after a clean start (v3 [MQTT-3.2.2-1]); carries the reason code and
    -- a description
  | ConnectLocalFailure LocalError
    -- ^ the connect failed locally, for example the options cannot be encoded
    -- as a CONNECT packet for the chosen protocol version
  | ConnectAuthFailed Text
    -- ^ the server's authentication challenge could not be answered, or no
    -- 'AuthHandler' was given; the text says why (v5 §4.12)
  | ConnectTimeout
    -- ^ no CONNACK arrived within 'optionsConnectTimeout' (plan §8). Also
    -- when an Authentication Method was sent and the Keep Alive ran out in
    -- silence before CONNACK, since no PINGREQ may be sent then (v5
    -- [MQTT-3.1.2-30])
  | ConnectEmptyClientId
    -- ^ MQTT 3.1.1 only: an empty client identifier was combined with
    -- 'PersistentSession', which v3 [MQTT-3.1.3-7] forbids; nothing was sent
  deriving stock (Eq, Show)

-- | Run the engine until it closes the connection, then clean up. Cleanup also
-- runs if the thread dies or is killed. The thread starts masked, so cleanup
-- is in place before any exception can arrive; the first argument unmasks the
-- loop.
--
-- When the engine closed the connection itself, 'finish' keeps the final
-- engine for 'reconnect'. When the thread was killed or died, the engine may
-- be part way through a step, so none is kept.
engineThread :: (forall a. IO a -> IO a) -> Config -> Client -> Engine -> IO ()
engineThread unmask config client engine =
  mask_ $ do
    result <- try (unmask (engineLoop config client engine))
    uninterruptibleMask_ $
      case result of
        Right (reason, final) -> finish client reason (Just final)
        Left (err :: SomeException) -> finish client (ClosedTransport (toIOError err)) Nothing

-- | Step the engine on each input and perform its outputs in order. Returns
-- the reason from 'Close' and the engine after the step that produced it.
engineLoop :: Config -> Client -> Engine -> IO (CloseReason, Engine)
engineLoop config client = go
  where
    go engine = do
      input <- atomically (readTQueue (clientEvents client))
      let (next, outputs) = step config input engine
      -- Record the close before any output of this step, so a request
      -- answered in this step can see that the connection is closing.
      forM_ [reason | Close reason <- outputs] (atomically . markClosed client)
      closing <- perform True outputs
      maybe (go next) (\reason -> pure (reason, next)) closing

    -- The flag is 'False' after a failed send: later sends in the step are
    -- skipped, and the failure reaches the engine as the next input.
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

-- | Run the authentication handler on a server AUTH in its own thread, so the
-- engine thread never waits for it (v5 §4.12; plan Step 5). The thread posts
-- 'AuthAnswer' with the handler's reply, or 'AuthFailed' with the exception's
-- text if the handler throws a synchronous exception. The reply is encoded
-- in that thread first, so an exception hidden in a lazy field surfaces there
-- as a failed handler and not in the engine thread. Asynchronous exceptions
-- are not caught.
--
-- The thread is registered in 'clientWorkers' before an exception can reach
-- the engine thread, so 'finish' kills it when the connection closes, and it
-- removes itself when done. An answer posted after the close is never read,
-- and the engine ignores one that arrives when no challenge is pending.
--
-- With no handler ('optionsAuth' is 'Nothing') the challenge fails at once
-- with 'AuthFailed', and the connection closes with 'ClosedAuthFailed'.
startAuthHandler :: Client -> Auth -> IO ()
startAuthHandler client auth =
  case clientAuth client of
    Nothing ->
      atomically (post client (AuthFailed (Text.pack "no authentication handler: optionsAuth is Nothing")))
    Just handler -> mask_ $ do
      thread <- forkIOWithUnmask $ \unmask -> do
        result <- try (unmask (answer handler))
        case result of
          Left err | Just (_ :: SomeAsyncException) <- fromException err -> throwIO err
          _ -> pure ()
        self <- myThreadId
        atomically $ do
          modifyTVar' (clientWorkers client) (filter (/= self))
          post client $
            case result of
              Right reply -> AuthAnswer reply
              Left (err :: SomeException) -> AuthFailed (Text.pack (displayException err))
      atomically (modifyTVar' (clientWorkers client) (thread :))
  where
    answer handler = do
      reply <- handler auth
      _ <- evaluate (either (length . show) ByteString.length (encodePacket (clientVersion client) (AuthPacket reply)))
      pure reply

-- | Encode a packet and write it. The engine checks every packet it builds
-- against the codec, so an encode failure here is unexpected; it is reported
-- as a transport failure, which closes the connection.
sendPacket :: Client -> Packet -> IO (Either IOError ())
sendPacket client packet =
  case encodePacket (clientVersion client) packet of
    Left err -> pure (Left (userError ("Network.MQTT.Client: cannot encode packet: " ++ show err)))
    Right bytes -> tryIO (transportSend (clientTransport client) bytes)

-- | Answer a request, if its caller is still registered.
complete :: Client -> RequestId -> Outcome -> STM ()
complete client requestId outcome = do
  pending <- readTVar (clientPending client)
  forM_ (Map.lookup requestId pending) $ \result -> do
    void (tryPutTMVar result outcome)
    writeTVar (clientPending client) (Map.delete requestId pending)

-- | Record why the connection closed. The first reason wins.
markClosed :: Client -> CloseReason -> STM ()
markClosed client reason = modifyTVar' (clientClosed client) (<|> Just reason)

-- | Close the transport, stop the other threads, fail every request still
-- waiting with 'NotConnected', and keep the final engine, if given, for
-- 'reconnect'. The engine is stored in the same transaction that fills
-- 'clientFinished'.
--
-- Messages still in 'clientInbox' stay there: the delivery worker is gone,
-- and 'receive' takes them after the application's queue is empty.
finish :: Client -> CloseReason -> Maybe Engine -> IO ()
finish client reason final = do
  atomically (markClosed client reason)
  closeQuietly (clientTransport client)
  workers <- readTVarIO (clientWorkers client)
  mapM_ killThread workers
  forM_ final (persistSession client)
  atomically $ do
    pending <- swapTVar (clientPending client) Map.empty
    forM_ pending $ \result -> tryPutTMVar result (LocalFailure NotConnected)
    forM_ final (tryPutTMVar (clientFinalEngine client))
    void (tryPutTMVar (clientFinished client) ())

-- | Read from the transport and post each decoded packet. Stops reading while
-- the internal delivery queue is full (plan §5.2). Stops for good after a
-- transport failure, end of stream, or undecodable bytes.
--
-- With our Maximum Packet Size set ('clientReceiveLimit'), the size of each
-- packet is known from its fixed header ('frameSize'), before its body is
-- read. A packet larger than the limit is never read or decoded: the reader
-- posts 'Oversized' and stops, and the engine sends DISCONNECT 0x95 and
-- closes (v5 §3.1.2.11.4).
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

-- | Bytes asked of the transport per read.
readSize :: Int
readSize = 4096

-- | Post the monotonic clock every 'tickInterval'.
tickerThread :: Client -> IO ()
tickerThread client =
  forever $ do
    now <- getMonotonicTimeNSec
    atomically (post client (Tick (MonoTime now)))
    threadDelay tickInterval

-- | Microseconds between ticks: 250 ms. 'pingLead' is one tick, so that a
-- PINGREQ goes out before the Keep Alive interval ends.
tickInterval :: Int
tickInterval = 250000

-- | Move each message to the application's queue, then post 'Enqueued' for
-- its packet identifier, in one transaction. Blocks while the application's
-- queue is full; the internal queue then fills and the reader stops.
deliveryThread :: Client -> IO ()
deliveryThread client =
  forever $ atomically $ do
    (packetId, message) <- readTQueue (clientInbox client)
    writeTBQueue (clientDelivery client) message
    modifyTVar' (clientInboxSize client) (subtract 1)
    forM_ packetId (post client . Enqueued)

-- | Open a TCP connection with the @network@ package. Tries each address the
-- host name resolves to, in order, and returns the last error if none
-- connects. Sets TCP_NODELAY, since MQTT packets are small.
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

-- | Run an action, turning a synchronous exception into an 'IOError'.
-- Asynchronous exceptions, such as 'killThread', pass through.
tryIO :: IO a -> IO (Either IOError a)
tryIO action =
  (Right <$> action) `catch` \(err :: SomeException) ->
    case fromException err of
      Just (_ :: SomeAsyncException) -> throwIO err
      Nothing -> pure (Left (toIOError err))

-- | View any exception as an 'IOError'.
toIOError :: SomeException -> IOError
toIOError err = fromMaybe (userError (displayException err)) (fromException err)

-- | Close a transport, ignoring errors. Transports allow closing twice.
closeQuietly :: Transport -> IO ()
closeQuietly transport = void (tryIO (transportClose transport))
