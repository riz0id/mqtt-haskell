{-# LANGUAGE OverloadedStrings #-}

-- | Fixtures for the client runtime: a fake transport whose server answers
-- with a script, options, waits, and what a run observed. A scenario runs in
-- IO and returns what it observed; the test asserts on that.
module Test.Client
  ( -- * Fake transports
    Script,
    Fake (..),
    Event (..),
    fakeTransport,
    fakeTransportHooked,
    streamTransport,
    blockable,
    recordingTransport,
    packetsIn,
    sentPackets,
    transportClosed,
    -- * Server scripts
    silent,
    answering,
    resuming,
    onPublish,
    authServer,
    authOf,
    serverPublish,
    strandedQoS2,
    resumeStranded,
    -- * Options
    options,
    persistentOptions,
    storedOptions,
    authOptions,
    -- * Waits
    within,
    guarded,
    guardedReconnect,
    connectOrFail,
    waitUntil,
    waitPending,
    waitFinished,
    waitSent,
    forkPublish,
    -- * Observations
    Observed (..),
    Result (..),
    Reason (..),
    resultOf,
    reasonOf,
    observe,
    observeWith,
    whileConnected,
    runClient,
    receiveNext,
    publishes,
    wire,
    cleanConnect,
    disconnectOf,
    -- * Stores
    memoryStore,
  )
where

import Control.Concurrent (forkIO, threadDelay)
import Control.Concurrent.Chan (newChan, readChan, writeChan)
import Control.Concurrent.MVar (MVar, newEmptyMVar, putMVar, readMVar,
                                tryPutMVar)
import Control.Concurrent.STM (STM, atomically, check, modifyTVar', newTVarIO,
                               readTVar)
import Control.DeepSeq (NFData)
import Control.Exception (evaluate, finally, throwIO, try)
import Control.Monad (forM_, unless, void, when)
import Data.Bifunctor (first)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Data (Data)
import Data.Default (def)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef, writeIORef)
import Data.Maybe (isJust)
import Data.Word (Word16, Word8)
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import System.Timeout (timeout)
import Test.Vectors (named)

import Network.MQTT (AuthHandler, Client (..), ClientId (..), ConnectError (..),
                     ConnectOptions (..), ConnectionClosed (..), KeepAlive (..),
                     LocalError, Message (..), Payload, PublishResult,
                     ReceiveMaximum (..), SessionPolicy (..), SessionStore (..),
                     Transport (..), clientInboxSize, closeReason, connect,
                     disconnect, publish, receive, reconnect)
import Network.MQTT.Client.Internal (awaitFinished)
import Network.MQTT.Codec (Parsed (..), decodePacket, encodePacket)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Diagnostics (protocolErrorReason)
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Engine.State (disconnectWith)
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckProperties)
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect (Disconnect)
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties)
import Network.MQTT.Property (Authentication (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Topic (Topic)
import Test.Engine (accepting, ackOf, renderPacket)
import Test.Gen.Packet (message)

-- Fake transports -------------------------------------------------------------

-- | The packets the server answers a client packet with.
type Script = Packet -> [Packet]

-- | What happened on a fake transport.
data Event
  = Wrote ByteString
  | Closed
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | The server side of a fake transport.
data Fake = Fake
  { fakeVersion :: ProtocolVersion,
    -- | Every write and the close, newest first.
    fakeLog     :: IORef [Event],
    -- | Send a packet from the server now, outside the script.
    fakeInject  :: Packet -> IO ()
  }
  deriving stock (Generic)
  deriving anyclass (NFData)

-- | A transport whose server answers each client packet it decodes with the
-- packets the script returns. Closing it makes every pending and later read
-- return end of stream.
fakeTransport :: ProtocolVersion -> Script -> IO (Transport, Fake)
fakeTransport version = fakeTransportHooked version (const (pure ()))

-- | 'fakeTransport' that also runs the hook on each client packet, after
-- recording it and before the script answers. An exception from the hook is
-- thrown by 'transportSend'.
fakeTransportHooked :: ProtocolVersion -> (Packet -> IO ()) -> Script -> IO (Transport, Fake)
fakeTransportHooked version hook script = do
  events <- newIORef []
  incoming <- newChan
  let inject :: Packet -> IO ()
      inject = either (const (pure ())) (writeChan incoming) . encodePacket version
      send :: ByteString -> IO ()
      send written = do
        bytes <- evaluate (ByteString.copy written)
        atomicModifyIORef' events (\es -> (Wrote bytes : es, ()))
        forM_ (packetsIn version bytes) \packet -> do
          hook packet
          mapM_ inject (script packet)
      close :: IO ()
      close = do
        isFirst <- atomicModifyIORef' events \es -> if Closed `elem` es then (es, False) else (Closed : es, True)
        when isFirst (writeChan incoming ByteString.empty)
  pure (Transport {transportSend = send, transportRecv = const (readChan incoming), transportClose = close}, Fake version events inject)

-- | A transport whose server answers the first write with these chunks of
-- one byte stream. A read returns at most the bytes asked for, and never
-- more than is left of the chunk. Once all are read, a read waits for the
-- close and returns end of stream.
streamTransport :: [ByteString] -> IO Transport
streamTransport chunks = do
  unread <- newIORef (filter (not . ByteString.null) chunks)
  started <- newEmptyMVar
  closed <- newEmptyMVar
  let recv :: Int -> IO ByteString
      recv n = do
        readMVar started
        chunk <- atomicModifyIORef' unread (next n)
        if ByteString.null chunk then ByteString.empty <$ readMVar closed else pure chunk
  pure
    Transport
      { transportSend = \_ -> void (tryPutMVar started ()),
        transportRecv = recv,
        transportClose = void (tryPutMVar closed ())
      }
  where
    next :: Int -> [ByteString] -> ([ByteString], ByteString)
    next _ [] = ([], ByteString.empty)
    next n (c : cs)
      | ByteString.null rest = (cs, taken)
      | otherwise = (rest : cs, taken)
      where
        taken, rest :: ByteString
        (taken, rest) = ByteString.splitAt n c

-- | The transport, with writes that block once the flag is set, until the
-- transport is closed, and then fail.
blockable :: Transport -> IO (Transport, IORef Bool)
blockable transport = do
  blocked <- newIORef False
  closed <- newEmptyMVar :: IO (MVar ())
  let send :: ByteString -> IO ()
      send bytes = do
        blocking <- readIORef blocked
        if blocking
          then readMVar closed >> throwIO (userError "closed")
          else transportSend transport bytes
  pure (transport {transportSend = send, transportClose = void (tryPutMVar closed ()) >> transportClose transport}, blocked)

-- | The transport, recording every packet the client writes on it, oldest
-- first. For a real transport, where no fake sees the writes.
recordingTransport :: ProtocolVersion -> Transport -> IO (Transport, STM [Packet])
recordingTransport version transport = do
  written <- newTVarIO []
  let send :: ByteString -> IO ()
      send bytes = do
        copied <- evaluate (ByteString.copy bytes)
        atomically (modifyTVar' written (<> packetsIn version copied))
        transportSend transport bytes
  pure (transport {transportSend = send}, readTVar written)

-- | The packets in a chunk the client wrote. The client writes whole packets,
-- and several in one chunk when they were queued together.
packetsIn :: ProtocolVersion -> ByteString -> [Packet]
packetsIn version bytes =
  case decodePacket version bytes of
    Decoded packet rest -> packet : packetsIn version rest
    _                   -> []

-- | The client packets the server decoded, oldest first.
sentPackets :: Fake -> IO [Packet]
sentPackets fake = do
  events <- readIORef (fakeLog fake)
  pure (concat [packetsIn (fakeVersion fake) bytes | Wrote bytes <- reverse events])

transportClosed :: Fake -> IO Bool
transportClosed fake = elem Closed <$> readIORef (fakeLog fake)

-- Server scripts --------------------------------------------------------------

-- | A server that never answers.
silent :: Script
silent = const []

-- | A server that answers CONNECT with this CONNACK, and nothing else.
answering :: ConnAck -> Script
answering connAck (ConnectPacket _) = [ConnAckPacket connAck]
answering _ _                       = []

-- | A server that accepts CONNECT with this Session Present and these
-- properties, and answers nothing else.
resuming :: ProtocolVersion -> Bool -> ConnAckProperties -> Script
resuming version present properties = answering (accepting version present properties)

-- | The script, but the client's PUBLISH is answered with these packets.
onPublish :: [Packet] -> Script -> Script
onPublish answer _ (PublishPacket _) = answer
onPublish _ script packet            = script packet

-- | An AUTH with this reason code, Authentication Method @M@ and this
-- Authentication Data.
authOf :: Word8 -> ByteString -> Auth
authOf code bytes =
  Auth
    { authReason = ReasonCode code,
      authProperties = def {Auth.propAuthentication = Authentication {propAuthenticationData = bytes, propAuthenticationMethod = "M"}}
    }

-- | A 5.0 server for method @M@. It challenges the CONNECT with AUTH 0x18 when
-- told to, and accepts the client's answer with a CONNACK carrying the
-- method; it answers a re-authentication's AUTH 0x19 with AUTH 0x18, and the
-- client's next AUTH 0x18 with AUTH 0x00 (v5 §4.12, §4.12.1).
authServer :: Bool -> Script
authServer challengeConnect packet =
  case packet of
    ConnectPacket _
      | challengeConnect -> [AuthPacket (authOf 0x18 "server-first")]
      | otherwise -> [connAckM]
    AuthPacket a
      | getReasonCode (authReason a) == 0x19 -> [AuthPacket (authOf 0x18 "reauth-challenge")]
      | challengeConnect -> [connAckM]
      | otherwise -> [AuthPacket (authOf 0x00 "reauth-done")]
    _ -> []
  where
    connAckM :: Packet
    connAckM = ConnAckPacket (accepting MQTT50 False def {ConnAck.propAuthentication = def {propAuthenticationMethod = "M"}})

-- | A PUBLISH from the server on topic @t@, with DUP, this identifier, which
-- QoS 0 drops, and this payload.
serverPublish :: Bool -> Word16 -> QoS -> ByteString -> Packet
serverPublish dup n qos payload =
  PublishPacket
    Publish
      { publishDup = dup,
        publishPacketId = if qos == AtMostOnce then Nothing else Just (PacketId n),
        publishMessage = named (message "t" payload qos False)
      }

-- | The first connection of a QoS 2 message left stranded, on 3.1.1 with a
-- delivery capacity of 1: the server sends two QoS 2 PUBLISHes. The first
-- fills the application's queue and is answered with PUBREC; the second is
-- accepted but waits in the internal queue, so no PUBREC goes out for it.
-- Returns the client, the fake, whether the PUBREC was seen and whether the
-- second message waits.
strandedQoS2 :: (Transport -> ConnectOptions) -> IO (Client, Fake, Bool, Bool)
strandedQoS2 optionsFor = do
  pubrec <- newEmptyMVar
  let hook :: Packet -> IO ()
      hook (PubRecPacket _) = void (tryPutMVar pubrec ())
      hook _                = pure ()
  (transport, fake) <- fakeTransportHooked MQTT311 hook script
  client <- connectOrFail (guarded (optionsFor transport) {optionsDeliveryCapacity = ReceiveMaximum 1})
  recorded <- isJust <$> within (readMVar pubrec)
  waiting <- waitUntil ((== 1) <$> clientInboxSize client)
  pure (client, fake, recorded, waiting)
  where
    script :: Script
    script (ConnectPacket _) =
      [ConnAckPacket (accepting MQTT311 False def), serverPublish False 1 ExactlyOnce "m1", serverPublish False 2 ExactlyOnce "m2"]
    script _ = []

-- | The server resuming the session of 'strandedQoS2' with Session Present
-- 1: it resends the second PUBLISH with DUP and releases the first, answers
-- each PUBREC with PUBREL, and the PUBCOMP of the second with these packets
-- (v3 [MQTT-4.4.0-1]).
resumeStranded :: [Packet] -> Script
resumeStranded after packet =
  case packet of
    ConnectPacket _ -> [ConnAckPacket (accepting MQTT311 True def), serverPublish True 2 ExactlyOnce "m2", PubRelPacket (ackOf 1 0)]
    PubRecPacket a -> [PubRelPacket a]
    PubCompPacket a | ackPacketId a == PacketId 2 -> after
    _ -> []

-- Options ---------------------------------------------------------------------

-- | A clean session with ClientId @fake@, Keep Alive 0, delivery capacity 8
-- and no properties.
options :: ProtocolVersion -> Transport -> ConnectOptions
options version transport =
  ConnectOptions
    { optionsVersion = version,
      optionsClientId = ClientId "fake",
      optionsKeepAlive = KeepAliveDisabled,
      optionsSession = CleanSession,
      optionsWill = Nothing,
      optionsUserName = Nothing,
      optionsPassword = Nothing,
      optionsProperties = def,
      optionsDeliveryCapacity = ReceiveMaximum 8,
      optionsPingTimeout = Nothing,
      optionsConnectTimeout = Nothing,
      optionsPayloadFormatCheck = False,
      optionsAuth = Nothing,
      optionsTransport = transport,
      optionsSessionStore = Nothing,
      optionsSessionFailure = \_ -> pure ()
    }

-- | 'options' with a session that lasts 600 seconds.
persistentOptions :: ProtocolVersion -> Transport -> ConnectOptions
persistentOptions version transport = (options version transport) {optionsSession = PersistentSession 600}

-- | 'persistentOptions' keeping the session in the store.
storedOptions :: ProtocolVersion -> SessionStore -> Transport -> ConnectOptions
storedOptions version store transport = (persistentOptions version transport) {optionsSessionStore = Just store}

-- | 5.0 options with Authentication Method @M@ and this handler.
authOptions :: Maybe AuthHandler -> Transport -> ConnectOptions
authOptions handler transport =
  (options MQTT50 transport)
    { optionsProperties = def {Connect.propAuthentication = def {propAuthenticationMethod = "M"}},
      optionsAuth = handler
    }

-- Waits -----------------------------------------------------------------------

-- | At most five seconds, so a hang fails instead of blocking the suite.
within :: IO a -> IO (Maybe a)
within = timeout 5000000

guarded :: ConnectOptions -> IO (Maybe (Either ConnectError (Client, ConnAck)))
guarded = within . connect

guardedReconnect :: Client -> ConnectOptions -> IO (Maybe (Either ConnectError (Client, ConnAck)))
guardedReconnect old = within . reconnect old

-- | Connect, or throw what went wrong.
connectOrFail :: IO (Maybe (Either ConnectError (Client, ConnAck))) -> IO Client
connectOrFail attempt = do
  result <- attempt
  case result of
    Just (Right (client, _)) -> pure client
    _ -> ioError (userError ("connect: " <> show (resultOf result)))

-- | Wait until the condition holds; whether it did.
waitUntil :: STM Bool -> IO Bool
waitUntil condition = isJust <$> within (atomically (condition >>= check))

-- | Wait until this many requests are registered on the client, so their
-- commands are queued ahead of any later one.
waitPending :: Client -> Int -> IO Bool
waitPending client n = waitUntil ((== n) . length <$> readTVar (clientPending client))

-- | Wait until the client's connection has finished and its session has been
-- written to the store.
waitFinished :: Client -> IO Bool
waitFinished client = isJust <$> within (atomically (awaitFinished client))

-- | Wait until the packets the server decoded satisfy the condition.
waitSent :: Fake -> ([Packet] -> Bool) -> IO Bool
waitSent fake condition = isJust <$> within poll
  where
    poll :: IO ()
    poll = do
      packets <- sentPackets fake
      unless (condition packets) (threadDelay 10000 >> poll)

-- | Publish in another thread; the outcome lands in the MVar.
forkPublish :: Client -> Message Topic PublishProperties -> IO (MVar (Either LocalError PublishResult))
forkPublish client m = do
  result <- newEmptyMVar
  _ <- forkIO (publish client m >>= putMVar result)
  pure result

-- Observations ----------------------------------------------------------------

-- | What a connect over a fake transport observed.
data Observed a = Observed
  { observedResult :: Result,
    -- | What the action on the connected client returned.
    observedValue  :: Maybe a,
    -- | The close reason after the action, before the disconnect.
    observedReason :: Maybe Reason,
    -- | Every client packet, after the disconnect.
    observedSent   :: [Packet],
    observedClosed :: Bool
  }
  deriving stock (Generic)
  deriving anyclass (NFData)

-- | The result of a connect.
data Result
  = NoResult
  | Connected ConnAck
  | TimedOut
  | Local LocalError
  | Declined ConnectError
    -- ^ refused by the client before anything was sent
  | Failed Reason
  deriving stock (Eq, Generic, Show)
  deriving anyclass (NFData)

-- | A 'CloseReason' without its details.
data Reason
  = ByUser
  | ByServer Disconnect
  | Refused ConnAck
  | ProtocolError ReasonCode
  | AuthFailed
  | PingTimeout
  | ConnectSilence
  | TransportFailed
  | EncodeFailed
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

resultOf :: Maybe (Either ConnectError (Client, ConnAck)) -> Result
resultOf Nothing                                 = NoResult
resultOf (Just (Right (_, connAck)))             = Connected connAck
resultOf (Just (Left ConnectTimeout))            = TimedOut
resultOf (Just (Left (ConnectLocalFailure err))) = Local err
resultOf (Just (Left (ConnectClosed reason)))    = Failed (reasonOf reason)
resultOf (Just (Left err))                       = Declined err

reasonOf :: CloseReason -> Reason
reasonOf reason =
  case reason of
    ClosedByUser            -> ByUser
    ClosedByServer d        -> ByServer d
    ClosedRefused connAck   -> Refused connAck
    ClosedMalformedPacket _ -> ProtocolError ReasonMalformedPacket
    ClosedProtocolError err -> ProtocolError (protocolErrorReason err)
    ClosedAuthFailed _      -> AuthFailed
    ClosedPingTimeout       -> PingTimeout
    ClosedConnectSilence    -> ConnectSilence
    ClosedTransport _       -> TransportFailed
    ClosedEncodeFailed _    -> EncodeFailed

-- | Connect with these options over the fake's transport, run the action on
-- the client if it connected, read the close reason, and disconnect.
observe :: Fake -> ConnectOptions -> (Client -> IO a) -> IO (Observed a)
observe fake opts = observeWith fake (guarded opts)

-- | 'observe' with any connect, such as a reconnect.
observeWith :: Fake -> IO (Maybe (Either ConnectError (Client, ConnAck))) -> (Client -> IO a) -> IO (Observed a)
observeWith fake attempt action = do
  (result, observed) <- whileConnected attempt \client -> (,) <$> action client <*> closeReason client
  packets <- sentPackets fake
  closed <- transportClosed fake
  pure
    Observed
      { observedResult = result,
        observedValue = fst <$> observed,
        observedReason = reasonOf <$> (snd =<< observed),
        observedSent = packets,
        observedClosed = closed
      }

-- | Run the action on the client if the connect succeeded, then disconnect.
whileConnected :: IO (Maybe (Either ConnectError (Client, ConnAck))) -> (Client -> IO a) -> IO (Result, Maybe a)
whileConnected attempt action = do
  result <- attempt
  value <- case result of
    Just (Right (client, _)) -> Just <$> (action client `finally` within (disconnect client))
    _ -> pure Nothing
  pure (resultOf result, value)

-- | The next message, or the close 'receive' reports.
receiveNext :: Client -> IO (Maybe (Either Reason (Message Topic PublishProperties)))
receiveNext client = within (first (reasonOf . getConnectionClosed) <$> try (receive client))

-- | 'observe' over a new fake transport whose server runs the script.
runClient :: ProtocolVersion -> Script -> (Transport -> ConnectOptions) -> (Client -> IO a) -> IO (Observed a)
runClient version script optionsFor action = do
  (transport, fake) <- fakeTransport version script
  observe fake (optionsFor transport) action

-- | The PUBLISHes among these packets, as (identifier, DUP, QoS, payload).
publishes :: [Packet] -> [(Maybe PacketId, Bool, QoS, Payload)]
publishes packets =
  [ (publishPacketId p, publishDup p, messageQoS m, messagePayload m)
  | PublishPacket p <- packets,
    let m = publishMessage p
  ]

-- | Packets as their failure reports show them.
wire :: [Packet] -> [String]
wire = map renderPacket

-- | The CONNECT of a clean session, as 'wire' shows it.
cleanConnect :: String
cleanConnect = "CONNECT clean=True"

-- | Our DISCONNECT with this reason code and no properties, as 'wire' shows
-- it.
disconnectOf :: ReasonCode -> String
disconnectOf = renderPacket . DisconnectPacket . disconnectWith

-- Stores ----------------------------------------------------------------------

-- | A store that keeps the bytes of one session in memory.
memoryStore :: IO (SessionStore, IORef (Maybe ByteString))
memoryStore = do
  ref <- newIORef Nothing
  pure
    ( SessionStore
        { sessionLoad = \_ -> readIORef ref,
          sessionSave = \_ bytes -> writeIORef ref (Just bytes),
          sessionDelete = \_ -> writeIORef ref Nothing
        },
      ref
    )
