{-# LANGUAGE OverloadedStrings #-}

-- | Runtime tests of 'connect' over a scripted fake 'Transport', so they need
-- no broker and always run. The fake server decodes each chunk the client
-- writes and answers with the packets its script returns.
module Integration.Runtime
  ( -- * Tests
    tests
  )
where

import Control.Concurrent.Chan (Chan, newChan, readChan, writeChan)
import Control.Concurrent (forkIO, threadDelay)
import Control.Concurrent.MVar (MVar, isEmptyMVar, modifyMVar_, newEmptyMVar, newMVar, putMVar, readMVar, tryPutMVar)
import Control.Concurrent.STM (writeTQueue)
import Control.Exception (AsyncException (..), Exception, IOException, onException, throw, throwIO, try)
import Control.Monad (forM, forM_, replicateM, unless, void)
import Control.Monad.STM (check)
import Data.ByteString (ByteString)
import qualified Data.ByteString as ByteString
import Data.Either (fromRight)
import Data.IORef (IORef, atomicModifyIORef', modifyIORef', newIORef, readIORef, writeIORef)
import Data.Word (Word16, Word8)
import Data.Maybe (isJust, isNothing)
import Data.Text (Text)
import GHC.Conc (STM, atomically, readTVar, readTVarIO)
import System.Timeout (timeout)
import Test.QuickCheck (Property, counterexample, ioProperty, once, property, (.&&.))
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

import Network.MQTT
import Network.MQTT.Client.Internal (awaitFinished)
import Network.MQTT.Codec (decodePacket, encodePacket)
import Network.MQTT.Core (PacketId (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (Ack, SomeAck (..), defaultAckProperties)
import Network.MQTT.Packet.Auth qualified as A
import Network.MQTT.Packet.ConnAck qualified as CA
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as C
import Network.MQTT.Packet.Disconnect qualified as D
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.Packet.Publish qualified as P

-- Empty properties ------------------------------------------------------------

-- Fake transport --------------------------------------------------------------

-- | What the fake transport observed.
data Fake = Fake
  { fakeSent :: IORef [ByteString]
    -- ^ every chunk the client wrote, newest first
  , fakeClosed :: MVar Bool
    -- ^ whether 'transportClose' was called
  , fakeInject :: Packet -> IO ()
    -- ^ send a packet from the server now, outside the script
  }

-- | A transport whose server answers each decoded client packet with the
-- packets the script returns. Closing it makes every pending and later read
-- return end of stream.
fakeTransport :: ProtocolVersion -> (Packet -> [Packet]) -> IO (Transport, Fake)
fakeTransport version = fakeTransportHooked version (const (pure ()))

-- | 'fakeTransport' that also runs the hook on each decoded client packet,
-- after recording it and before the script answers. An exception from the
-- hook is thrown by 'transportSend'.
fakeTransportHooked :: ProtocolVersion -> (Packet -> IO ()) -> (Packet -> [Packet]) -> IO (Transport, Fake)
fakeTransportHooked version hook script = do
  sent <- newIORef []
  closed <- newMVar False
  incoming <- newChan :: IO (Chan ByteString)
  let send bytes = do
        atomicModifyIORef' sent (\chunks -> (bytes : chunks, ()))
        forM_ (packetsIn version bytes) \packet -> do
          hook packet
          mapM_ (either (const (pure ())) (writeChan incoming) . encodePacket version) (script packet)
      recv _ = readChan incoming
      inject = either (const (pure ())) (writeChan incoming) . encodePacket version
      close = modifyMVar_ closed \wasClosed -> do
        if wasClosed then pure () else writeChan incoming ByteString.empty
        pure True
  pure (Transport {transportSend = send, transportRecv = recv, transportClose = close}, Fake sent closed inject)

-- | The packets in a chunk the client wrote. The client writes whole packets,
-- and several in one chunk when they were queued together.
packetsIn :: ProtocolVersion -> ByteString -> [Packet]
packetsIn version bytes =
  case decodePacket version bytes of
    Decoded packet rest -> packet : packetsIn version rest
    _ -> []

-- | A transport whose server answers the first write with these bytes, as one
-- stream: each read returns at most the bytes asked for. Once they are all
-- read, a read waits for the close and returns end of stream.
streamTransport :: ByteString -> IO Transport
streamTransport bytes = do
  unread <- newIORef bytes
  started <- newEmptyMVar
  closed <- newEmptyMVar
  let send _ = void (tryPutMVar started ())
      recv n = do
        readMVar started
        chunk <- atomicModifyIORef' unread (\rest -> (ByteString.drop n rest, ByteString.take n rest))
        if ByteString.null chunk then ByteString.empty <$ readMVar closed else pure chunk
      close = void (tryPutMVar closed ())
  pure Transport {transportSend = send, transportRecv = recv, transportClose = close}

-- | A server that never answers.
silent :: Packet -> [Packet]
silent = const []

-- | A server that answers CONNECT with the given CONNACK.
answering :: Bool -> ConnAckResult -> Packet -> [Packet]
answering present result packet =
  case packet of
    ConnectPacket _ ->
      [ConnAckPacket ConnAck {connAckSessionPresent = present, connAckResult = result, connAckProperties = CA.defaultConnAckProperties}]
    _ -> []

-- Tests -----------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Runtime (fake transport)"
    [ testProperty "no CONNACK within optionsConnectTimeout fails with ConnectTimeout" connackTimeout
    , testProperty "Keep Alive 1: a ping timeout before CONNACK fails with ConnectTimeout" pingTimeoutBeforeConnack
    , testProperty "a transport at end of stream fails every connect with ClosedTransport, never at the connect timeout" endOfStreamConnect
    , testProperty "optionsConnectTimeout = Just 0 uses the 30 s default, so an answering server connects" connectTimeoutZero
    , testProperty "a CONNECT write blocked until the transport closes still fails with ConnectTimeout" blockedSendTimeout
    , testProperty "an interrupted connect closes the transport" interruptedConnect
    , testProperty "empty ClientId with PersistentSession fails with ConnectLocalFailure EmptyClientId ([MQTT-3.1.3-7])" emptyClientIdRefused
    , testProperty "CONNACK 0x02 from the server is ClosedRefused" refused
    , testProperty "5.0: a DISCONNECT right after CONNACK: connect returns the handle, and closeReason reads the DISCONNECT" disconnectAfterConnack
    , testProperty "5.0: a message that arrives with the CONNACK of a connection closed at once is received from the handle" acceptedThenClosed
    , testProperty "Session Present 1 after a clean session closes (plan §8)" sessionPresentAfterClean
    , testProperty "5.0: connect returns the CONNACK's Assigned Client Identifier (v5 §3.2.2.3.7)" assignedClientId
    , testProperty "5.0: Request Response Information from the options is sent in CONNECT (v5 §3.1.2.11.6)" requestResponseInfo
    , testProperty "5.0: a refusal carries the CONNACK's Server Reference (v5 §3.2.2.3.16)" refusedServerMoved
    , testProperty "5.0: CONNACK 0x9C returns ClosedRefused; serverReference reads it (v5 §4.11)" refusedUseAnotherServer
    , testProperty "5.0: DISCONNECT 0x9D mid-session: closeReason is ClosedByServer with its properties (v5 §4.11)" redirectedMidSession
    , testProperty "5.0: an inbound packet above our Maximum Packet Size is not read; DISCONNECT 0x95 (v5 §3.1.2.11.4)" oversizedInbound
    , testProperty "a frame spanning several reads, with the next packet starting in its last read, is received whole and in order" frameAcrossReads
    , testProperty "5.0: CONNACK Receive Maximum 2: two QoS 1 PUBLISHes on the wire, the third waits for a PUBACK ([MQTT-4.9.0-2])" receiveMaximumOnWire
    , testProperty "5.0: an inbound Topic Alias above our maximum: DISCONNECT 0x94 ([MQTT-3.1.2-26])" inboundAliasTooHigh
    , testProperty "5.0: an inbound unknown alias with an empty topic: DISCONNECT 0x82 (v5 §3.3.4)" inboundAliasUnknown
    , testProperty "5.0: DISCONNECT 0x8E, Session taken over: closeReason is ClosedByServer, nothing sent back ([MQTT-3.14.4-1])" sessionTakenOver
    , testProperty "5.0: AUTH before CONNACK runs the handler and sends its answer (v5 §4.12)" authExchange
    , testProperty "5.0: a handler that throws before CONNACK fails connect, nothing more sent ([MQTT-4.12.0-4])" (authHandlerThrows (userError "no credentials"))
    , testProperty "5.0: a handler that throws an asynchronous exception before CONNACK fails connect the same way" (authHandlerThrows ThreadKilled)
    , testProperty "5.0: a challenge with no handler fails connect instead of hanging" authNoHandler
    , testProperty "5.0: a handler still running when the connection closes is killed" authHandlerKilled
    , testProperty "5.0: optionsAuth without a method fails with AuthMethodMissing, nothing sent ([MQTT-4.12.0-6])" authWithoutMethod
    , testProperty "a CleanSession connect refused locally keeps the stored session" refusedCleanKeepsStore
    , testProperty "5.0: reauthenticate round trip: AUTH 0x19, 0x18, 0x18, 0x00 ([MQTT-4.12.1-1])" reauthRoundTrip
    , testProperty "5.0: a handler that throws during re-authentication: DISCONNECT 0x80, ClosedAuthFailed ([MQTT-4.12.1-2])" (reauthHandlerThrows (userError "expired"))
    , testProperty "5.0: a handler that throws an asynchronous exception during re-authentication closes the same way" (reauthHandlerThrows ThreadKilled)
    , testProperty "Keep Alive 1: an application that does not call receive is not closed for a PINGRESP it could not read" pausedReceiveStaysOpen
    , testProperty "Keep Alive 1: a peer that stops reading is closed by the ping timeout, and the blocked publish fails" blockedWriteClosed
    , testProperty "Keep Alive 0: disconnect returns while a write is blocked" blockedWriteDisconnect
    , testProperty "the DISCONNECT is written before the transport is closed, however slow the write" disconnectFlushed
    , testProperty "5.0: disconnectWith sends its reason and properties; a reason only a server may send is refused and the connection stays open ([MQTT-3.14.2-1])" disconnectWithReason
    , testProperty "a write that fails closes with ClosedTransport, and the QoS 0 publish fails" writeFailureCloses
    , testProperty "a publish whose payload throws is thrown to the caller, and the connection stays open" lazyPublishThrows
    , testProperty "a reader thread that dies closes with ClosedTransport ([MQTT-4.8.0-2])" readerDeathCloses
    , testGroup
        "reconnect"
        [ testProperty "refused while the old connection is open: AlreadyConnected, nothing sent" reconnectWhileOpen
        , testProperty "refused after the engine thread died: NotConnected, nothing sent" reconnectAfterDeath
        , testProperty "refused for another protocol version: VersionChanged, nothing sent; the same version then works" reconnectVersionChanged
        , testProperty "refused for another ClientId: ClientIdChanged, nothing sent; the same ClientId then resumes ([MQTT-3.1.3-2])" reconnectClientIdChanged
        , testProperty "a reconnect with no ClientId sends the one the server assigned, and resumes ([MQTT-3.1.3-2])" reconnectAssignedClientId
        , testProperty "3.1.1: a session in the store resumes on the next connect, its QoS 1 message resent with DUP ([MQTT-3.1.2-23])" (storeResumes MQTT311)
        , testProperty "5.0: a session in the store resumes on the next connect, its QoS 1 message resent with DUP ([MQTT-3.1.2-23])" (storeResumes MQTT50)
        , testProperty "5.0: an empty session in the store is stored, and resumes with Session Present 1 ([MQTT-3.1.2-23])" (storeResumesEmpty MQTT50)
        , testProperty "3.1.1: a blocked sessionSave holds up neither the pending publish nor receive, and disconnect waits for the save" (blockedSaveEnds MQTT311)
        , testProperty "5.0: a blocked sessionSave holds up neither the pending publish nor receive, and disconnect waits for the save" (blockedSaveEnds MQTT50)
        , testProperty "a CleanSession connect deletes the stored session before it starts ([MQTT-3.1.2-6])" (storeCleanDeletes MQTT50)
        , testProperty "a connect the server refuses leaves the stored session as it was ([MQTT-3.2.2-4], [MQTT-3.1.2-23])" storeKeptOnRefusal
        , testProperty "a connect the server refuses leaves stored bytes it could not read as they were" storeUnreadKeptOnRefusal
        , testProperty "a store that throws on load does not leave the transport open" (storeThrows (PersistentSession 600))
        , testProperty "a store that throws on delete does not leave the transport open" (storeThrows CleanSession)
        , testProperty "3.1.1: Session Present 1 resends QoS 1 and 2 with DUP=1 and the original identifiers ([MQTT-4.4.0-1], [MQTT-3.3.1-1])" (reconnectResend MQTT311)
        , testProperty "5.0: Session Present 1 resends QoS 1 and 2 with DUP=1 and the original identifiers ([MQTT-4.4.0-1], [MQTT-3.3.1-1])" (reconnectResend MQTT50)
        , testProperty "3.1.1: Session Present 0 discards the in-flight messages, nothing resent ([MQTT-3.2.2-5])" (reconnectDiscarded MQTT311)
        , testProperty "5.0: Session Present 0 discards the in-flight messages, nothing resent ([MQTT-3.2.2-5])" (reconnectDiscarded MQTT50)
        , testProperty "5.0: the quota and topic aliases start again on the new connection ([MQTT-4.9.0-1], [MQTT-3.3.2-7])" reconnectQuotaAliases
        , testProperty "a QoS 2 message with no PUBREC sent at close is received once, through the new handle ([MQTT-4.3.3-10], [MQTT-4.4.0-1])" reconnectNoLoss
        , testProperty "a QoS 2 message with no PUBREC sent at close is not in the stored session: the next connect receives it ([MQTT-4.4.0-1])" storeStrandedQoS2
        , testProperty "request identifiers keep increasing across the two handles" reconnectRequestIds
        , testProperty "5.0: a reconnect accepted with Session Present 0 and closed at once keeps the discard; nothing resent later ([MQTT-3.2.2-5])" reconnectClosedAfterDiscard
        , testProperty "a reconnect refused by CONNACK keeps the session; a later Session Present 1 resends ([MQTT-4.4.0-1])" reconnectFailedAfterRefusal
        , testProperty "3.1.1: a fresh connect with Session Present 1 fails with ClosedProtocolError, nothing more sent (v3 §3.2.2.2)" (connectNoSession MQTT311)
        , testProperty "5.0: a fresh connect with Session Present 1 sends DISCONNECT 0x82, ClosedProtocolError ([MQTT-3.2.2-4])" (connectNoSession MQTT50)
        , testProperty "3.1.1: reconnect with Session Present 1 resumes the session (v3 §3.2.2.2)" (reconnectSessionPresent MQTT311)
        , testProperty "5.0: reconnect with Session Present 1 resumes the session ([MQTT-3.2.2-4])" (reconnectSessionPresent MQTT50)
        , testProperty "5.0, Keep Alive 1, Authentication Method: three reconnects after a gap longer than the Keep Alive each connect, and only the CONNECT goes out before the CONNACK ([MQTT-3.1.2-30], [MQTT-3.1.2-20])" reconnectAfterGap
        ]
    ]

-- | Options for a fake-transport client.
options :: Transport -> ConnectOptions
options transport =
  ConnectOptions
    { optionsVersion = MQTT311
    , optionsClientId = ClientId "fake"
    , optionsKeepAlive = KeepAliveDisabled
    , optionsSession = CleanSession
    , optionsWill = Nothing
    , optionsUserName = Nothing
    , optionsPassword = Nothing
    , optionsProperties = C.defaultConnectProperties
    , optionsDeliveryCapacity = ReceiveMaximum 8
    , optionsPingTimeout = Nothing
    , optionsConnectTimeout = Nothing
    , optionsPayloadFormatCheck = False
    , optionsAuth = Nothing
    , optionsTransport = transport
    , optionsSessionStore = Nothing
    }

-- | Run 'connect' with a five-second guard, so a hang fails instead of
-- blocking the suite.
guarded :: ConnectOptions -> IO (Maybe (Either ConnectError (Client, ConnAck)))
guarded = timeout 5000000 . connect

-- | The result, and whether the transport was closed afterwards.
expectFailure :: String -> (ConnectError -> Bool) -> Fake -> Maybe (Either ConnectError (Client, ConnAck)) -> IO Property
expectFailure what ok fake result = do
  closed <- readMVar (fakeClosed fake)
  pure $
    counterexample (what ++ ": " ++ showResult result ++ ", closed=" ++ show closed) $
      property (maybe False (either ok (const False)) result && closed)
  where
    showResult Nothing = "no result within 5 s"
    showResult (Just (Left err)) = show err
    showResult (Just (Right _)) = "connected"

-- | A silent server: 'connect' gives up after 'optionsConnectTimeout' with
-- 'ConnectTimeout' and closes the transport (plan §8).
connackTimeout :: Property
connackTimeout =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT311 silent
    result <- guarded (options transport) {optionsConnectTimeout = Just 0.2}
    expectFailure "connect" (== ConnectTimeout) fake result

-- | A silent server and Keep Alive 1: the client sends PINGREQ before
-- CONNACK, and the ping timeout of 0.2 s closes the attempt long before the
-- connect timeout of 3 s. A wait that ran out is 'ConnectTimeout', whichever
-- wait it was.
pingTimeoutBeforeConnack :: Property
pingTimeoutBeforeConnack =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT311 silent
    result <-
      timeout 2500000 . connect $
        (options transport)
          { optionsKeepAlive = KeepAlive 1
          , optionsPingTimeout = Just 0.2
          , optionsConnectTimeout = Just 3
          }
    failed <- expectFailure "connect" (== ConnectTimeout) fake result
    sent <- sentPackets MQTT311 fake
    pure (failed .&&. counterexample ("sent: " ++ show sent) (PingReqPacket `elem` sent))

-- | A transport already at end of stream when 'connect' is called: each of
-- 1,000 connects fails with 'ClosedTransport'. The CONNECT is queued before
-- the reader starts, so the end of stream cannot reach the engine first and
-- be dropped, which would leave the connect to its timeout of 1 s.
endOfStreamConnect :: Property
endOfStreamConnect =
  once $ ioProperty $ do
    results <- timeout 10000000 (replicateM 1000 (connect (options ended) {optionsConnectTimeout = Just 1}))
    let others = [either show (const "connected") result | result <- concat results, not (closedTransport result)]
    pure $
      counterexample (maybe "no results within 10 s" (const ("not ClosedTransport: " ++ show others)) results) $
        property (isJust results && null others)
  where
    ended :: Transport
    ended =
      Transport
        { transportSend = \_ -> pure ()
        , transportRecv = \_ -> pure ByteString.empty
        , transportClose = pure ()
        }

    closedTransport :: Either ConnectError (Client, ConnAck) -> Bool
    closedTransport (Left (ConnectClosed (ClosedTransport _))) = True
    closedTransport _ = False

-- | 'optionsConnectTimeout' of 0 means the 30 s default, as 'optionsPingTimeout'
-- does: a server that answers CONNECT connects.
connectTimeoutZero :: Property
connectTimeoutZero =
  once $ ioProperty $ do
    (transport, _) <- fakeTransport MQTT311 (answering False (ConnAckV311 ReturnAccepted))
    result <- guarded (options transport) {optionsConnectTimeout = Just 0}
    connected <-
      case result of
        Just (Right (client, _)) -> disconnect client >> pure True
        _ -> pure False
    pure $
      counterexample ("connect: " ++ maybe "no result within 5 s" (either show (const "connected")) result) $
        property connected

-- | The CONNECT write blocks until the transport is closed: 'connect' still
-- gives up with 'ConnectTimeout', because giving up closes the transport.
-- 'connect' runs in its own thread, so a hang fails instead of blocking the
-- suite.
blockedSendTimeout :: Property
blockedSendTimeout =
  once $ ioProperty $ do
    closed <- newEmptyMVar :: IO (MVar ())
    let transport =
          Transport
            { transportSend = \_ -> readMVar closed >> throwIO (userError "closed")
            , transportRecv = \_ -> ByteString.empty <$ readMVar closed
            , transportClose = void (tryPutMVar closed ())
            }
    done <- newEmptyMVar
    _ <- forkIO (connect (options transport) {optionsConnectTimeout = Just 0.2} >>= putMVar done)
    result <- timeout 5000000 (readMVar done)
    pure $
      counterexample ("connect: " ++ maybe "no result within 5 s" (either show (const "connected")) result) $
        property (maybe False (either (== ConnectTimeout) (const False)) result)

-- | 'connect' to a silent server, interrupted by 'timeout' after 100 ms: when
-- 'timeout' returns, the transport has been closed.
interruptedConnect :: Property
interruptedConnect =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT311 silent
    result <- timeout 100000 (connect (options transport))
    closed <- readMVar (fakeClosed fake)
    pure $
      counterexample ("timed out=" ++ show (isNothing result) ++ ", closed=" ++ show closed) $
        property (isNothing result) .&&. property closed

-- | On MQTT 3.1.1, an empty ClientId with 'PersistentSession' fails locally:
-- nothing is written and the transport is closed (v3 [MQTT-3.1.3-7]).
emptyClientIdRefused :: Property
emptyClientIdRefused =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT311 (answering False (ConnAckV311 ReturnIdentifierRejected))
    result <-
      guarded
        (options transport)
          { optionsClientId = ClientId ""
          , optionsSession = PersistentSession 0xFFFFFFFF
          }
    sent <- readIORef (fakeSent fake)
    failed <- expectFailure "connect" (== ConnectLocalFailure EmptyClientId) fake result
    pure (failed .&&. counterexample ("bytes sent: " ++ show sent) (null sent))

-- | A CONNACK with return code 0x02 is reported as 'ClosedRefused' (v3
-- §3.2.2.3).
refused :: Property
refused =
  once $ ioProperty $ do
    let result = ConnAckV311 ReturnIdentifierRejected
        connAck = ConnAck {connAckSessionPresent = False, connAckResult = result, connAckProperties = CA.defaultConnAckProperties}
    (transport, fake) <- fakeTransport MQTT311 (answering False result)
    outcome <- guarded (options transport)
    expectFailure "connect" (== ConnectClosed (ClosedRefused connAck)) fake outcome

-- | A DISCONNECT right after the CONNACK closes the connection. The
-- connection was accepted, so 'connect' returns its handle whether or not it
-- has seen the close, and once the connection has finished 'closeReason'
-- reads the DISCONNECT.
disconnectAfterConnack :: Property
disconnectAfterConnack =
  once $ ioProperty $ do
    let moved =
          Disconnect
            { disconnectReason = ReasonServerMoved
            , disconnectProperties = D.defaultDisconnectProperties {D.propServerReference = "other:1883"}
            }
        connAck =
          ConnAckPacket
            ConnAck {connAckSessionPresent = False, connAckResult = ConnAckV50 ReasonSuccess, connAckProperties = CA.defaultConnAckProperties}
        script packet =
          case packet of
            ConnectPacket _ -> [connAck, DisconnectPacket moved]
            _ -> []
    (transport, _) <- fakeTransport MQTT50 script
    result <- guarded (options transport) {optionsVersion = MQTT50}
    case result of
      Just (Right (client, _)) -> do
        finished <- waitFinished client
        reason <- closeReason client
        pure (counterexample ("closeReason: " ++ show reason) (property (finished && reason == Just (ClosedByServer moved))))
      _ -> pure (counterexample ("connect: " ++ maybe "no result within 5 s" (either show (const "connected")) result) False)

-- | The CONNACK, a QoS 1 PUBLISH and a DISCONNECT arrive in one read, so the
-- connection has closed by the time 'connect' could return. It returns the
-- handle all the same: 'receive' gives the message and then reports the
-- close.
acceptedThenClosed :: Property
acceptedThenClosed =
  once $ ioProperty $ do
    let inbound =
          PublishPacket
            Publish {publishDup = False, publishPacketId = Just (PacketId 1), publishMessage = messageOf AtLeastOnce (TopicName "t") "m1"}
        closing = Disconnect {disconnectReason = ReasonNormalDisconnection, disconnectProperties = D.defaultDisconnectProperties}
        packets = [accepted MQTT50 False CA.defaultConnAckProperties, inbound, DisconnectPacket closing]
    transport <- streamTransport (foldMap (fromRight ByteString.empty . encodePacket MQTT50) packets)
    result <- guarded (options transport) {optionsVersion = MQTT50}
    case result of
      Just (Right (client, _)) -> do
        let next = timeout 5000000 (try (receive client) :: IO (Either ConnectionClosed (Message PublishProperties)))
        first <- next
        second <- next
        pure $
          counterexample ("first: " ++ show first ++ ", second: " ++ show second) $
            property
              ( fmap (fmap messagePayload) first == Just (Right (Payload "m1"))
                  && second == Just (Left (ConnectionClosed (ClosedByServer closing)))
              )
      _ -> pure (counterexample ("connect: " ++ maybe "no result within 5 s" (either show (const "connected")) result) False)

-- | Session Present 1 after a clean-session CONNECT: 'connect' fails with a
-- Protocol Error and the transport is closed (plan §8 and §5.1). The client
-- is fresh, so it also has no session state (v5 [MQTT-3.2.2-4]); the engine
-- case 'Engine.Cases' checks the clean-flag rule alone.
sessionPresentAfterClean :: Property
sessionPresentAfterClean =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT311 (answering True (ConnAckV311 ReturnAccepted))
    outcome <- guarded (options transport)
    expectFailure "connect" isProtocolError fake outcome
  where
    isProtocolError (ConnectClosed (ClosedProtocolError code _)) = code == ReasonProtocolError
    isProtocolError _ = False

-- | The client packets the fake server decoded, oldest first.
sentPackets :: ProtocolVersion -> Fake -> IO [Packet]
sentPackets version fake = do
  chunks <- readIORef (fakeSent fake)
  pure (concatMap (packetsIn version) (reverse chunks))

-- | A 5.0 server that accepts CONNECT with the given CONNACK properties.
accepting50 :: ConnAckProperties -> Packet -> [Packet]
accepting50 properties packet =
  case packet of
    ConnectPacket _ ->
      [ ConnAckPacket
          ConnAck
            { connAckSessionPresent = False
            , connAckResult = ConnAckV50 ReasonSuccess
            , connAckProperties = properties
            }
      ]
    _ -> []

-- | On 5.0 an empty ClientId with a clean session is sent as is (v5
-- [MQTT-3.1.3-6]), and the identifier the server assigns, with its Response
-- Information, comes back in the 'ConnAck' that 'connect' returns (v5
-- [MQTT-3.2.2-16]; v5 §3.2.2.3.7, §3.2.2.3.15).
assignedClientId :: Property
assignedClientId =
  once $ ioProperty $ do
    let properties =
          CA.defaultConnAckProperties
            { CA.propAssignedClientIdentifier = "auto-1"
            , CA.propResponseInformation = "reply/"
            }
    (transport, fake) <- fakeTransport MQTT50 (accepting50 properties)
    result <-
      guarded
        (options transport)
          { optionsVersion = MQTT50
          , optionsClientId = ClientId ""
          }
    sent <- sentPackets MQTT50 fake
    received <-
      case result of
        Just (Right (client, connAck)) -> do
          disconnect client
          pure (Just connAck)
        _ -> pure Nothing
    let props = fmap connAckProperties received
        clientIds = [getClientId (connectClientId c) | ConnectPacket c <- sent]
    pure $
      counterexample ("CONNACK properties: " ++ show props ++ ", client ids sent: " ++ show clientIds) $
        property
          ( (CA.propAssignedClientIdentifier <$> props) == Just "auto-1"
              && (CA.propResponseInformation <$> props) == Just "reply/"
              && clientIds == [""]
          )

-- | Request Response Information set in 'optionsProperties' goes out in the
-- CONNECT unchanged (v5 §3.1.2.11.6).
requestResponseInfo :: Property
requestResponseInfo =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT50 (accepting50 CA.defaultConnAckProperties)
    result <-
      guarded
        (options transport)
          { optionsVersion = MQTT50
          , optionsProperties = C.defaultConnectProperties {C.propRequestResponseInformation = True}
          }
    connected <-
      case result of
        Just (Right (client, _)) -> True <$ disconnect client
        _ -> pure False
    sent <- sentPackets MQTT50 fake
    let requested = [C.propRequestResponseInformation (connectProperties c) | ConnectPacket c <- sent]
    pure $
      counterexample ("connected=" ++ show connected ++ ", requested: " ++ show requested) $
        property (connected && requested == [True])

-- | A 5.0 refusal with reason 0x9D, Server moved, is reported as
-- 'ClosedRefused' with the whole CONNACK, so the Server Reference reaches the
-- caller (v5 §3.2.2.3.16, §4.11).
refusedServerMoved :: Property
refusedServerMoved =
  once $ ioProperty $ do
    let connAck =
          ConnAck
            { connAckSessionPresent = False
            , connAckResult = ConnAckV50 ReasonServerMoved
            , connAckProperties = CA.defaultConnAckProperties {CA.propServerReference = "other:1883"}
            }
        script packet =
          case packet of
            ConnectPacket _ -> [ConnAckPacket connAck]
            _ -> []
    (transport, fake) <- fakeTransport MQTT50 script
    outcome <- guarded (options transport) {optionsVersion = MQTT50}
    expectFailure "connect" (== ConnectClosed (ClosedRefused connAck)) fake outcome

-- | A 5.0 CONNACK 0x9C, Use another server, with a Server Reference: 'connect'
-- returns 'ClosedRefused' with the whole CONNACK, 'serverReference' reads the
-- reference from the close, the transport is closed, and only the one CONNECT
-- was sent, so the reference is not followed (v5 §4.11, §3.2.2.3.16).
refusedUseAnotherServer :: Property
refusedUseAnotherServer =
  once $ ioProperty $ do
    let connAck =
          ConnAck
            { connAckSessionPresent = False
            , connAckResult = ConnAckV50 ReasonUseAnotherServer
            , connAckProperties = CA.defaultConnAckProperties {CA.propServerReference = "a:1883 b:1883"}
            }
        script packet =
          case packet of
            ConnectPacket _ -> [ConnAckPacket connAck]
            _ -> []
    (transport, fake) <- fakeTransport MQTT50 script
    outcome <- guarded (options transport) {optionsVersion = MQTT50}
    refusal <- expectFailure "connect" (== ConnectClosed (ClosedRefused connAck)) fake outcome
    sent <- sentPackets MQTT50 fake
    let reference = serverReference (ClosedRefused connAck)
    pure $
      refusal
        .&&. counterexample ("Server Reference: " ++ show reference) (reference == Just "a:1883 b:1883")
        .&&. counterexample ("sent: " ++ show sent) (length sent == 1)

-- | A 5.0 server that answers the client's PUBLISH with DISCONNECT 0x9D,
-- Server moved, and a Server Reference: the connection closes, 'closeReason'
-- returns 'ClosedByServer' with that DISCONNECT, properties included, and
-- 'serverReference' reads the reference. Nothing is sent after the PUBLISH:
-- no DISCONNECT back ([MQTT-3.14.4-1]) and no CONNECT to the reference (v5
-- §4.11, §3.14.2.2.5).
redirectedMidSession :: Property
redirectedMidSession =
  once $ ioProperty $ do
    let moved =
          Disconnect
            { disconnectReason = ReasonServerMoved
            , disconnectProperties =
                D.defaultDisconnectProperties
                  { D.propServerReference = "other:1883"
                  , D.propReasonString = Just "moved"
                  }
            }
        message =
          Message
            { messageTopic = TopicName "t"
            , messagePayload = Payload "x"
            , messageQoS = AtMostOnce
            , messageRetain = False
            , messageProperties = P.defaultPublishProperties
            }
        script packet =
          case packet of
            PublishPacket _ -> [DisconnectPacket moved]
            other -> accepting50 CA.defaultConnAckProperties other
    (transport, fake) <- fakeTransport MQTT50 script
    result <- guarded (options transport) {optionsVersion = MQTT50}
    reason <-
      case result of
        Just (Right (client, _)) -> do
          _ <- publish client message
          -- 'receive' fails once the connection has closed, and no message
          -- arrives before that, so this waits for the close.
          _ <- timeout 5000000 (try (receive client) :: IO (Either ConnectionClosed (Message PublishProperties)))
          closeReason client
        _ -> pure Nothing
    sent <- sentPackets MQTT50 fake
    pure $
      counterexample ("closeReason: " ++ show reason ++ ", sent: " ++ show sent) $
        property
          ( reason == Just (ClosedByServer moved)
              && (serverReference =<< reason) == Just "other:1883"
              && case sent of
                [ConnectPacket _, PublishPacket _] -> True
                _ -> False
          )

-- | The server's bytes arrive in reads of at most 4096. A 20,000-byte PUBLISH
-- spans several of them, and a small PUBLISH starts in the read that ends
-- it. Both are received, whole and in order. The payload's pattern repeats
-- every 251 bytes, so reads joined in the wrong order would show.
frameAcrossReads :: Property
frameAcrossReads =
  once $ ioProperty $ do
    let large = ByteString.pack [fromIntegral (i `mod` 251) | i <- [0 .. 19999 :: Int]]
        inbound payload =
          PublishPacket
            Publish {publishDup = False, publishPacketId = Nothing, publishMessage = messageOf AtMostOnce (TopicName "t") payload}
        packets = [accepted MQTT311 False CA.defaultConnAckProperties, inbound large, inbound "end"]
    transport <- streamTransport (foldMap (either (const ByteString.empty) id . encodePacket MQTT311) packets)
    result <- guarded (options transport)
    received <-
      case result of
        Just (Right (client, _)) -> do
          messages <- forM [1, 2 :: Int] \_ -> timeout 5000000 (receive client)
          disconnect client
          pure messages
        _ -> pure []
    let payloads = map (fmap (getPayload . messagePayload)) received
    pure $
      counterexample ("payload sizes: " ++ show (map (fmap ByteString.length) payloads)) $
        property (payloads == [Just large, Just "end"])

-- | With our Maximum Packet Size 64 in the CONNECT, the server answers the
-- client's PUBLISH with a 200-byte PUBLISH and then a small one. The reader
-- sees the size in the fixed header and reads no further: it posts
-- 'Oversized', the engine sends DISCONNECT 0x95 and closes, the small
-- PUBLISH is never delivered, and nothing is sent after the DISCONNECT (v5
-- §3.1.2.11.4, §4.13; [MQTT-3.14.4-1]).
oversizedInbound :: Property
oversizedInbound =
  once $ ioProperty $ do
    let message size =
          Message
            { messageTopic = TopicName "t"
            , messagePayload = Payload (ByteString.replicate size 0x78)
            , messageQoS = AtMostOnce
            , messageRetain = False
            , messageProperties = P.defaultPublishProperties
            }
        inbound size = PublishPacket Publish {publishDup = False, publishPacketId = Nothing, publishMessage = message size}
        script packet =
          case packet of
            PublishPacket _ -> [inbound 200, inbound 1]
            other -> accepting50 CA.defaultConnAckProperties other
    (transport, fake) <- fakeTransport MQTT50 script
    result <-
      guarded
        (options transport)
          { optionsVersion = MQTT50
          , optionsProperties = C.defaultConnectProperties {C.propMaximumPacketSize = PacketSize 64}
          }
    observed <-
      case result of
        Just (Right (client, _)) -> do
          _ <- publish client (message 1)
          received <- timeout 5000000 (try (receive client) :: IO (Either ConnectionClosed (Message PublishProperties)))
          -- The close reason is recorded before the step's outputs are
          -- written; 'disconnect' on a closed client waits until the
          -- connection is fully closed, so every packet has been sent.
          disconnect client
          reason <- closeReason client
          pure (Just (received, reason))
        _ -> pure Nothing
    sent <- sentPackets MQTT50 fake
    let afterPublish = drop 2 sent
        ok =
          case observed of
            Just (Just (Left _), Just (ClosedProtocolError code _)) ->
              code == ReasonPacketTooLarge
                && case afterPublish of
                  [DisconnectPacket d] -> disconnectReason d == ReasonPacketTooLarge
                  _ -> False
            _ -> False
    pure $
      counterexample ("observed: " ++ show (fmap snd observed) ++ ", sent after PUBLISH: " ++ show afterPublish) $
        property (ok && length [() | ConnectPacket _ <- sent] == 1)

-- | 5.0 with CONNACK Receive Maximum 2 and a server that acknowledges
-- nothing by itself: three QoS 1 publishes are requested, two PUBLISHes go
-- out and the third waits. One PUBACK from the server lets the third go out,
-- here with the identifier that PUBACK freed; two more complete all three
-- ([MQTT-4.9.0-2], v5 §4.9).
receiveMaximumOnWire :: Property
receiveMaximumOnWire =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT50 (accepting50 CA.defaultConnAckProperties {CA.propReceiveMaximum = ReceiveMaximum 2})
    result <- guarded (options transport) {optionsVersion = MQTT50}
    case result of
      Just (Right (client, _)) -> do
        -- One at a time, so that the engine sees "one", then "two", then
        -- "three", in that order: each waits until its request is registered.
        outcomes <- forM (zip [1 ..] ["one", "two", "three"]) \(n, body) -> do
          outcome <- forkPublish client (messageOf AtLeastOnce (TopicName "t") body)
          _ <- waitPending client n
          pure outcome
        requested <- waitPending client 3
        two <- waitFor fake 2
        -- Give the engine time to send a third PUBLISH, if it would.
        threadDelay 200000
        held <- publishes <$> sentPackets MQTT50 fake
        fakeInject fake (PubAckPacket (ackFor 1))
        three <- waitFor fake 3
        thirdId <- publishId . drop 2 . publishes <$> sentPackets MQTT50 fake
        mapM_ (fakeInject fake . PubAckPacket . ackFor) (2 : thirdId)
        results <- mapM (timeout 5000000 . readMVar) outcomes
        disconnect client
        sent <- publishes <$> sentPackets MQTT50 fake
        pure $
          counterexample ("while held: " ++ show held ++ ", sent: " ++ show sent ++ ", results: " ++ show results) $
            property
              ( requested
                  && two
                  && three
                  && map payloadOf held == [Payload "one", Payload "two"]
                  && map payloadOf sent == [Payload "one", Payload "two", Payload "three"]
                  && results == replicate 3 (Just (Right (Acknowledged ReasonSuccess)))
              )
      _ -> pure (counterexample "connect failed" False)
  where
    payloadOf (_, _, _, payload) = payload
    publishId sent = [n | (Just (PacketId n), _, _, _) <- take 1 sent]
    waitFor fake n = isJust <$> timeout 5000000 (waitPublishes fake n)
    waitPublishes fake n = do
      sent <- publishes <$> sentPackets MQTT50 fake
      unless (length sent >= n) (threadDelay 10000 >> waitPublishes fake n)

-- | Connect on 5.0 with our Topic Alias Maximum 2, then have the server answer
-- the client's PUBLISH with the given inbound PUBLISH. Returns the close
-- reason and the packets the client sent after its PUBLISH.
inboundAliasCase :: Publish -> IO (Maybe CloseReason, [Packet])
inboundAliasCase inbound = do
  let script packet =
        case packet of
          PublishPacket _ -> [PublishPacket inbound]
          other -> accepting50 CA.defaultConnAckProperties other
  (transport, fake) <- fakeTransport MQTT50 script
  result <-
    guarded
      (options transport)
        { optionsVersion = MQTT50
        , optionsProperties = C.defaultConnectProperties {C.propTopicAliasMaximum = TopicAliasMaximum 2}
        }
  reason <-
    case result of
      Just (Right (client, _)) -> do
        _ <- publish client (messageOf AtMostOnce (TopicName "t") "x")
        _ <- timeout 5000000 (try (receive client) :: IO (Either ConnectionClosed (Message PublishProperties)))
        -- Waits until the connection is fully closed, so every packet has
        -- been sent.
        disconnect client
        closeReason client
      _ -> pure Nothing
  sent <- sentPackets MQTT50 fake
  pure (reason, drop 2 sent)

-- | An inbound PUBLISH with this topic and Topic Alias.
aliasedPublish :: TopicName -> Word16 -> Publish
aliasedPublish topic alias =
  Publish
    { publishDup = False
    , publishPacketId = Nothing
    , publishMessage = (messageOf AtMostOnce topic "in") {messageProperties = P.defaultPublishProperties {P.propTopicAlias = TopicAlias alias}}
    }

-- | The close is a Protocol Error with this code, and a DISCONNECT with it is
-- the only packet sent after the client's PUBLISH.
closedWith :: ReasonCode -> (Maybe CloseReason, [Packet]) -> Property
closedWith code (reason, after) =
  counterexample ("closeReason: " ++ show reason ++ ", sent after PUBLISH: " ++ show after) $
    property
      ( case reason of
          Just (ClosedProtocolError c _) -> c == code
          _ -> False
      )
      .&&. property
        ( case after of
            [DisconnectPacket d] -> disconnectReason d == code
            _ -> False
        )

-- | With our Topic Alias Maximum 2, an inbound PUBLISH with alias 3 gets
-- DISCONNECT 0x94, Topic Alias invalid, and the connection closes
-- ([MQTT-3.1.2-26], v5 §3.3.2.3.4).
inboundAliasTooHigh :: Property
inboundAliasTooHigh =
  once $ ioProperty $
    closedWith ReasonTopicAliasInvalid <$> inboundAliasCase (aliasedPublish (TopicName "t") 3)

-- | An inbound PUBLISH with an empty topic and alias 1, which no PUBLISH on
-- this connection has defined, gets DISCONNECT 0x82, Protocol Error (v5
-- §3.3.4).
inboundAliasUnknown :: Property
inboundAliasUnknown =
  once $ ioProperty $
    closedWith ReasonProtocolError <$> inboundAliasCase (aliasedPublish (TopicName "") 1)

-- | The server answers the client's PUBLISH with DISCONNECT 0x8E, Session
-- taken over, as when another client connects with the same ClientId (v5
-- §3.1.4). 'closeReason' is 'ClosedByServer' with that DISCONNECT, and
-- nothing is sent after the PUBLISH ([MQTT-3.14.4-1]).
sessionTakenOver :: Property
sessionTakenOver =
  once $ ioProperty $ do
    let takenOver =
          Disconnect
            { disconnectReason = ReasonSessionTakenOver
            , disconnectProperties = D.defaultDisconnectProperties {D.propReasonString = Just "taken over"}
            }
        script packet =
          case packet of
            PublishPacket _ -> [DisconnectPacket takenOver]
            other -> accepting50 CA.defaultConnAckProperties other
    (transport, fake) <- fakeTransport MQTT50 script
    result <- guarded (options transport) {optionsVersion = MQTT50}
    reason <-
      case result of
        Just (Right (client, _)) -> do
          _ <- publish client (messageOf AtMostOnce (TopicName "t") "x")
          _ <- timeout 5000000 (try (receive client) :: IO (Either ConnectionClosed (Message PublishProperties)))
          disconnect client
          closeReason client
        _ -> pure Nothing
    sent <- sentPackets MQTT50 fake
    closed <- readMVar (fakeClosed fake)
    pure $
      counterexample ("closeReason: " ++ show reason ++ ", sent: " ++ show sent ++ ", closed=" ++ show closed) $
        property
          ( reason == Just (ClosedByServer takenOver)
              && closed
              && case sent of
                [ConnectPacket _, PublishPacket _] -> True
                _ -> False
          )

-- AUTH -------------------------------------------------------------------------

-- | An AUTH with this reason code, Authentication Method "M" and this
-- Authentication Data.
authM :: Word8 -> ByteString -> Auth
authM code bytes =
  Auth
    { authReason = ReasonCode code
    , authProperties = A.defaultAuthProperties {A.propAuthenticationMethod = "M", A.propAuthenticationData = bytes}
    }

-- | 5.0 options with Authentication Method "M" and this handler.
authOptions :: Transport -> Maybe AuthHandler -> ConnectOptions
authOptions transport handler =
  (options transport)
    { optionsVersion = MQTT50
    , optionsProperties = C.defaultConnectProperties {C.propAuthenticationMethod = "M"}
    , optionsAuth = handler
    }

-- | A 5.0 server for method "M": it challenges the CONNECT with AUTH 0x18,
-- accepts the client's AUTH 0x18 with a CONNACK carrying the method, and
-- answers a re-authentication's AUTH 0x19 with AUTH 0x18 and the following
-- AUTH 0x18 with AUTH 0x00 (v5 §4.12, §4.12.1).
authServer :: Bool -> Packet -> [Packet]
authServer challengeConnect packet =
  case packet of
    ConnectPacket _
      | challengeConnect -> [AuthPacket (authM 0x18 "server-first")]
      | otherwise -> [connAckM]
    AuthPacket a
      | getReasonCode (authReason a) == 0x19 -> [AuthPacket (authM 0x18 "reauth-challenge")]
      | challengeConnect -> [connAckM]
      | otherwise -> [AuthPacket (authM 0x00 "reauth-done")]
    _ -> []
  where
    connAckM =
      ConnAckPacket
        ConnAck
          { connAckSessionPresent = False
          , connAckResult = ConnAckV50 ReasonSuccess
          , connAckProperties = CA.defaultConnAckProperties {CA.propAuthenticationMethod = "M"}
          }

-- | A handler that records each challenge and answers with method "M" and
-- the given data.
recording :: ByteString -> IO (AuthHandler, IORef [Auth])
recording reply = do
  seen <- newIORef []
  let handler challenge = do
        atomicModifyIORef' seen (\cs -> (challenge : cs, ()))
        pure (authM 0x18 reply)
  pure (handler, seen)

-- | The server challenges the CONNECT; the handler gets the server's AUTH
-- and its answer goes out as AUTH 0x18 with method "M" ([MQTT-4.12.0-3],
-- [MQTT-4.12.0-5]); the CONNACK with the method connects.
authExchange :: Property
authExchange =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT50 (authServer True)
    (handler, seen) <- recording "client-final"
    result <- guarded (authOptions transport (Just handler))
    connected <-
      case result of
        Just (Right (client, _)) -> True <$ disconnect client
        _ -> pure False
    challenges <- readIORef seen
    sent <- sentPackets MQTT50 fake
    pure $
      counterexample ("connected=" ++ show connected ++ ", challenges: " ++ show challenges ++ ", sent: " ++ show sent) $
        property
          ( connected
              && challenges == [authM 0x18 "server-first"]
              && case sent of
                [ConnectPacket _, AuthPacket a, DisconnectPacket _] -> a == authM 0x18 "client-final"
                _ -> False
          )

-- | A handler that throws: the connection closes with 'ClosedAuthFailed',
-- which 'connect' reports as 'ClosedAuthFailed'. Only the
-- CONNECT was sent, and the transport is closed. An asynchronous exception
-- counts like any other.
authHandlerThrows :: Exception e => e -> Property
authHandlerThrows err =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT50 (authServer True)
    result <- guarded (authOptions transport (Just (const (throwIO err))))
    failed <- expectFailure "connect" isAuthFailed fake result
    sent <- sentPackets MQTT50 fake
    pure (failed .&&. counterexample ("sent: " ++ show sent) (length sent == 1))

-- | The 'ClosedAuthFailed' error of an authentication failure in 'connect'.
isAuthFailed :: ConnectError -> Bool
isAuthFailed (ConnectClosed (ClosedAuthFailed _)) = True
isAuthFailed _ = False

-- | A method in the CONNECT and no handler: the server's challenge fails the
-- connect at once, nothing more is sent, and the call does not hang.
authNoHandler :: Property
authNoHandler =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT50 (authServer True)
    result <- guarded (authOptions transport Nothing)
    failed <- expectFailure "connect" isAuthFailed fake result
    sent <- sentPackets MQTT50 fake
    pure (failed .&&. counterexample ("sent: " ++ show sent) (length sent == 1))

-- | A handler with no Authentication Method in the properties could never
-- run ([MQTT-4.12.0-6]): 'connect' fails with 'AuthMethodMissing', nothing
-- is written, and the transport is closed.
authWithoutMethod :: Property
authWithoutMethod =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT50 (authServer True)
    (handler, _) <- recording "x"
    result <- guarded (authOptions transport (Just handler)) {optionsProperties = C.defaultConnectProperties}
    failed <- expectFailure "connect" (== ConnectLocalFailure AuthMethodMissing) fake result
    sent <- readIORef (fakeSent fake)
    pure (failed .&&. counterexample ("bytes sent: " ++ show sent) (null sent))

-- | A CleanSession connect that is refused locally sends nothing, so the
-- stored session it would have discarded is kept: 'connect' fails with
-- 'AuthMethodMissing' and the store's 'sessionDelete' is never called.
refusedCleanKeepsStore :: Property
refusedCleanKeepsStore =
  once $ ioProperty $ do
    deleted <- newIORef (0 :: Int)
    let store :: SessionStore
        store =
          SessionStore
            { sessionLoad = \_ -> pure Nothing,
              sessionSave = \_ _ -> pure (),
              sessionDelete = \_ -> modifyIORef' deleted (+ 1)
            }
    (transport, fake) <- fakeTransport MQTT50 (authServer True)
    (handler, _) <- recording "x"
    result <-
      guarded (authOptions transport (Just handler)) {optionsProperties = C.defaultConnectProperties, optionsSessionStore = Just store}
    failed <- expectFailure "connect" (== ConnectLocalFailure AuthMethodMissing) fake result
    count <- readIORef deleted
    pure (failed .&&. counterexample ("sessionDelete calls: " ++ show count) (count == 0))

-- | Run a connected client against 'authServer' without a connect
-- challenge, then the action.
withAuthClient :: AuthHandler -> (Client -> IO a) -> IO (Maybe a, Fake)
withAuthClient handler action = do
  (transport, fake) <- fakeTransport MQTT50 (authServer False)
  result <- guarded (authOptions transport (Just handler))
  outcome <-
    case result of
      Just (Right (client, _)) -> Just <$> action client
      _ -> pure Nothing
  pure (outcome, fake)

-- | 'reauthenticate' sends AUTH 0x19 with method "M" and the caller's data,
-- whatever method the caller gave ([MQTT-4.12.1-1]); the server's 0x18 goes
-- to the handler, whose answer goes out as 0x18; the server's 0x00 is the
-- result. The connection stays open.
reauthRoundTrip :: Property
reauthRoundTrip =
  once $ ioProperty $ do
    (handler, seen) <- recording "reauth-answer"
    let start = Auth {authReason = ReasonCode 0, authProperties = A.defaultAuthProperties {A.propAuthenticationMethod = "other", A.propAuthenticationData = "first"}}
    (outcome, fake) <-
      withAuthClient handler \client -> do
        result <- timeout 5000000 (reauthenticate client start)
        open <- isNothing <$> closeReason client
        disconnect client
        pure (result, open)
    challenges <- readIORef seen
    sent <- sentPackets MQTT50 fake
    pure $
      counterexample ("outcome: " ++ show outcome ++ ", challenges: " ++ show challenges ++ ", sent: " ++ show sent) $
        property
          ( outcome == Just (Just (Right (authM 0x00 "reauth-done")), True)
              && challenges == [authM 0x18 "reauth-challenge"]
              && [a | AuthPacket a <- sent] == [authM 0x19 "first", authM 0x18 "reauth-answer"]
          )

-- | The handler throws during a re-authentication: the client sends
-- DISCONNECT 0x80 and closes with 'ClosedAuthFailed'; the request fails with
-- 'NotConnected' ([MQTT-4.12.1-2]).
reauthHandlerThrows :: Exception e => e -> Property
reauthHandlerThrows err =
  once $ ioProperty $ do
    (outcome, fake) <-
      withAuthClient (const (throwIO err)) \client -> do
        result <- timeout 5000000 (reauthenticate client (authM 0x19 "first"))
        -- 'disconnect' on a closed client waits until it is fully closed.
        disconnect client
        reason <- closeReason client
        pure (result, reason)
    sent <- sentPackets MQTT50 fake
    let failedText = case outcome of
          Just (_, Just (ClosedAuthFailed text)) -> Just (text :: Text)
          _ -> Nothing
    pure $
      counterexample ("outcome: " ++ show outcome ++ ", sent: " ++ show sent) $
        property
          ( fmap fst outcome == Just (Just (Left NotConnected))
              && isJust failedText
              && [getReasonCode (disconnectReason d) | DisconnectPacket d <- sent] == [0x80]
          )

-- | A handler that never returns: the CONNACK timeout closes the connection,
-- and the handler's thread is killed with it.
authHandlerKilled :: Property
authHandlerKilled =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT50 (authServer True)
    killed <- newEmptyMVar
    let handler _ = (threadDelay 60000000 >> pure (authM 0x18 "late")) `onException` tryPutMVar killed ()
    result <- guarded (authOptions transport (Just handler)) {optionsConnectTimeout = Just 0.2}
    failed <- expectFailure "connect" (== ConnectTimeout) fake result
    stopped <- timeout 5000000 (readMVar killed)
    pure (failed .&&. counterexample "handler thread still running" (stopped == Just ()))

-- Reconnect --------------------------------------------------------------------

-- | Options for a persistent session on the given version.
persistent :: ProtocolVersion -> Transport -> ConnectOptions
persistent version transport =
  (options transport)
    { optionsVersion = version
    , optionsSession = PersistentSession 600
    }

-- | A CONNACK accepting with this Session Present flag and properties.
accepted :: ProtocolVersion -> Bool -> ConnAckProperties -> Packet
accepted version present properties =
  ConnAckPacket
    ConnAck
      { connAckSessionPresent = present
      , connAckResult =
          case version of
            MQTT311 -> ConnAckV311 ReturnAccepted
            MQTT50 -> ConnAckV50 ReasonSuccess
      , connAckProperties = properties
      }

-- | A server that accepts CONNECT with this Session Present flag and
-- properties, and answers nothing else.
resuming :: ProtocolVersion -> Bool -> ConnAckProperties -> Packet -> [Packet]
resuming version present properties packet =
  case packet of
    ConnectPacket _ -> [accepted version present properties]
    _ -> []

-- | Connect a persistent-session client, or fail the test.
connectPersistent :: ProtocolVersion -> (Packet -> [Packet]) -> IO (Client, Fake)
connectPersistent version script = do
  (transport, fake) <- fakeTransport version script
  result <- guarded (persistent version transport)
  case result of
    Just (Right (client, _)) -> pure (client, fake)
    _ -> ioError (userError ("connect failed: " ++ maybe "timeout" (either show (const "")) result))

-- | 'reconnect' with a five-second guard.
guardedReconnect :: Client -> ConnectOptions -> IO (Maybe (Either ConnectError (Client, ConnAck)))
guardedReconnect old = timeout 5000000 . reconnect old

-- | Wait, for at most five seconds, until the condition holds.
waitUntil :: STM Bool -> IO Bool
waitUntil condition = isJust <$> timeout 5000000 (atomically (condition >>= check))

-- | Wait until this many requests are registered on the client, so their
-- commands are queued ahead of any later one.
waitPending :: Client -> Int -> IO Bool
waitPending client n = waitUntil ((== n) . length <$> readTVar (clientPending client))

-- | Publish in another thread; the outcome lands in the MVar.
forkPublish :: Client -> Message PublishProperties -> IO (MVar (Either LocalError PublishResult))
forkPublish client message = do
  result <- newEmptyMVar
  _ <- forkIO (publish client message >>= putMVar result)
  pure result

-- | A message with this QoS, topic and payload.
messageOf :: QoS -> TopicName -> ByteString -> Message PublishProperties
messageOf qos topic payload =
  Message
    { messageTopic = topic
    , messagePayload = Payload payload
    , messageQoS = qos
    , messageRetain = False
    , messageProperties = P.defaultPublishProperties
    }

-- | The PUBLISHes in a list of packets, as (identifier, DUP, QoS, payload).
publishes :: [Packet] -> [(Maybe PacketId, Bool, QoS, Payload)]
publishes sent =
  [ (publishPacketId p, publishDup p, messageQoS m, messagePayload m)
  | PublishPacket p <- sent
  , let m = publishMessage p
  ]

-- | A successful acknowledgement for this identifier.
ackFor :: Word16 -> Ack
ackFor p = SomeAck {ackPacketId = PacketId p, ackReason = ReasonSuccess, ackProperties = defaultAckProperties}

-- | The identifier of a sent PUBLISH.
pidOf :: Word16 -> Maybe PacketId
pidOf = Just . PacketId

-- | A new transport, and the result of a reconnect over it that must fail.
refusedReconnect :: Client -> ProtocolVersion -> ConnectError -> IO Property
refusedReconnect old version expected = do
  (transport, fake) <- fakeTransport version (resuming version True CA.defaultConnAckProperties)
  result <- guardedReconnect old (persistent version transport)
  failed <- expectFailure "reconnect" (== expected) fake result
  sent <- readIORef (fakeSent fake)
  pure (failed .&&. counterexample ("bytes sent on the new transport: " ++ show sent) (null sent))

-- | 'reconnect' while the old connection is open fails with
-- 'AlreadyConnected': nothing is sent, the new transport is closed, and the
-- old connection stays open.
reconnectWhileOpen :: Property
reconnectWhileOpen =
  once $ ioProperty $ do
    (old, oldFake) <- connectPersistent MQTT311 (resuming MQTT311 False CA.defaultConnAckProperties)
    refusal <- refusedReconnect old MQTT311 (ConnectLocalFailure AlreadyConnected)
    open <- isNothing <$> closeReason old
    oldClosed <- readMVar (fakeClosed oldFake)
    disconnect old
    pure (refusal .&&. counterexample ("old open=" ++ show open ++ ", old transport closed=" ++ show oldClosed) (open && not oldClosed))

-- | The engine thread dies with an exception (an input that throws
-- 'ThreadKilled' when the engine reads it), so no engine is kept: 'reconnect'
-- fails with 'NotConnected', nothing is sent and the new transport is closed.
reconnectAfterDeath :: Property
reconnectAfterDeath =
  once $ ioProperty $ do
    (transport, _) <- fakeTransport MQTT311 (resuming MQTT311 False CA.defaultConnAckProperties)
    result <- guarded (persistent MQTT311 transport)
    case result of
      Just (Right (old, _)) -> do
        atomically (writeTQueue (clientEvents old) (throw ThreadKilled))
        finished <- waitFinished old
        -- Had the engine been kept, the reconnect below would succeed.
        refusal <- refusedReconnect old MQTT311 (ConnectLocalFailure NotConnected)
        pure (counterexample ("finished=" ++ show finished) (property finished) .&&. refusal)
      _ -> pure (counterexample "connect failed" False)

-- | A 3.1.1 session cannot continue on 5.0: 'VersionChanged', nothing sent,
-- the new transport closed. The old client keeps its engine, so a reconnect
-- with the same version then succeeds.
reconnectVersionChanged :: Property
reconnectVersionChanged =
  once $ ioProperty $ do
    (old, _) <- connectPersistent MQTT311 (resuming MQTT311 False CA.defaultConnAckProperties)
    disconnect old
    refusal <- refusedReconnect old MQTT50 (ConnectLocalFailure VersionChanged)
    (transport, _) <- fakeTransport MQTT311 (resuming MQTT311 True CA.defaultConnAckProperties)
    retried <- guardedReconnect old (persistent MQTT311 transport)
    ok <-
      case retried of
        Just (Right (new, _)) -> True <$ disconnect new
        _ -> pure False
    pure (refusal .&&. counterexample "reconnect with the same version failed" ok)

-- | The ClientId identifies the session state (v5 §3.1.3.1, [MQTT-3.1.3-2]),
-- so a session opened as "fake" cannot continue as "other":
-- 'ClientIdChanged', nothing sent, the new transport closed. The refusal
-- comes before the saved engine is taken for good: the old client keeps it,
-- so a reconnect with the same ClientId then resumes the session with
-- Session Present 1.
reconnectClientIdChanged :: Property
reconnectClientIdChanged =
  once $ ioProperty $ do
    (old, _) <- connectPersistent MQTT311 (resuming MQTT311 False CA.defaultConnAckProperties)
    disconnect old
    (refusedTransport, refusedFake) <- fakeTransport MQTT311 (resuming MQTT311 True CA.defaultConnAckProperties)
    refusedResult <-
      guardedReconnect old (persistent MQTT311 refusedTransport) {optionsClientId = ClientId "other"}
    failed <- expectFailure "reconnect" (== ConnectLocalFailure ClientIdChanged) refusedFake refusedResult
    refusedSent <- readIORef (fakeSent refusedFake)
    (transport, _) <- fakeTransport MQTT311 (resuming MQTT311 True CA.defaultConnAckProperties)
    retried <- guardedReconnect old (persistent MQTT311 transport)
    ok <-
      case retried of
        Just (Right (new, _)) -> True <$ disconnect new
        _ -> pure False
    pure
      ( failed
          .&&. counterexample ("bytes sent on the refused transport: " ++ show refusedSent) (null refusedSent)
          .&&. counterexample "reconnect with the same ClientId failed" ok
      )

-- | A 5.0 connect with no ClientId is given "X" by the server. A reconnect
-- with no ClientId sends "X", so the server resumes that session and not a
-- new one ([MQTT-3.1.3-2]).
reconnectAssignedClientId :: Property
reconnectAssignedClientId =
  once $ ioProperty $ do
    let assigned = CA.defaultConnAckProperties {CA.propAssignedClientIdentifier = "X"}
    (firstTransport, _) <- fakeTransport MQTT50 (resuming MQTT50 False assigned)
    first <- guarded (persistent MQTT50 firstTransport) {optionsClientId = ClientId ""}
    case first of
      Just (Right (old, _)) -> do
        disconnect old
        (transport, fake) <- fakeTransport MQTT50 (resuming MQTT50 True CA.defaultConnAckProperties)
        retried <- guardedReconnect old (persistent MQTT50 transport) {optionsClientId = ClientId ""}
        sent <- sentPackets MQTT50 fake
        let sentIds = [connectClientId c | ConnectPacket c <- sent]
        ok <-
          case retried of
            Just (Right (new, _)) -> True <$ disconnect new
            _ -> pure False
        pure
          ( counterexample ("CONNECT ids sent: " ++ show sentIds) (sentIds == [ClientId "X"])
              .&&. counterexample "reconnect failed" ok
          )
      _ -> pure (counterexample "the first connect failed" False)

-- | A store that keeps the bytes of one session in memory.
memoryStore :: IO (SessionStore, IORef (Maybe ByteString))
memoryStore = do
  ref <- newIORef Nothing
  pure
    ( SessionStore
        { sessionLoad = \_ -> readIORef ref
        , sessionSave = \_ bytes -> writeIORef ref (Just bytes)
        , sessionDelete = \_ -> writeIORef ref Nothing
        }
    , ref
    )

-- | The options of a persistent connect over the transport, keeping its
-- session in the store.
storedOptions :: ProtocolVersion -> SessionStore -> Transport -> ConnectOptions
storedOptions version store transport =
  (persistent version transport) {optionsSessionStore = Just store}

-- | Wait, for at most five seconds, until the client's connection has finished
-- and its session has been written to the store.
waitFinished :: Client -> IO Bool
waitFinished client = isJust <$> timeout 5000000 (atomically (awaitFinished client))

-- | A session written to the store when its connection ends is read back by
-- the next connect with the same store. With Session Present 1 the
-- unacknowledged QoS 1 message goes out again with DUP=1 and its identifier
-- ([MQTT-3.1.2-23], [MQTT-4.4.0-1]).
storeResumes :: ProtocolVersion -> Property
storeResumes version =
  once $ ioProperty $ do
    (store, ref) <- memoryStore
    (transport, _) <- fakeTransport version (resuming version False CA.defaultConnAckProperties)
    result <- guarded (storedOptions version store transport)
    case result of
      Just (Right (old, _)) -> do
        first <- forkPublish old (messageOf AtLeastOnce (TopicName "t") "one")
        _ <- waitPending old 1
        disconnect old
        finished <- waitFinished old
        outcome <- timeout 5000000 (readMVar first)
        stored <- readIORef ref
        (transport2, fake) <- fakeTransport version (resuming version True CA.defaultConnAckProperties)
        retried <- guarded (storedOptions version store transport2)
        ok <-
          case retried of
            Just (Right (new, _)) -> True <$ disconnect new
            _ -> pure False
        sent <- sentPackets version fake
        pure
          ( counterexample ("sent: " ++ show sent) $
              finished
                && isJust stored
                && outcome == Just (Left NotConnected)
                && publishes sent == [(pidOf 1, True, AtLeastOnce, Payload "one")]
                && ok
          )
      _ -> pure (counterexample "the first connect failed" False)

-- | A 'sessionSave' that blocks ends nothing that waits on the connection: the
-- pending publish fails and 'receive' reports the end of the connection while
-- the save is still blocked. 'disconnect' waits for the save, so it has not
-- returned until the save is released.
blockedSaveEnds :: ProtocolVersion -> Property
blockedSaveEnds version =
  once $ ioProperty $ do
    gate <- newEmptyMVar :: IO (MVar ())
    let store :: SessionStore
        store =
          SessionStore
            { sessionLoad = \_ -> pure Nothing,
              sessionSave = \_ _ -> readMVar gate,
              sessionDelete = \_ -> pure ()
            }
    (transport, _) <- fakeTransport version (resuming version False CA.defaultConnAckProperties)
    result <- guarded (storedOptions version store transport)
    case result of
      Just (Right (client, _)) -> do
        first <- forkPublish client (messageOf AtLeastOnce (TopicName "t") "one")
        _ <- waitPending client 1
        done <- newEmptyMVar :: IO (MVar ())
        _ <- forkIO (disconnect client >> putMVar done ())
        outcome <- timeout 5000000 (readMVar first)
        received <- timeout 5000000 (try (receive client))
        disconnected <- not <$> isEmptyMVar done
        putMVar gate ()
        finished <- timeout 5000000 (readMVar done)
        let ended :: Bool
            ended = case received of
              Just (Left (ConnectionClosed _)) -> True
              _ -> False
        pure $
          counterexample
            ("publish=" ++ show outcome ++ ", receive ended=" ++ show ended ++ ", disconnect returned=" ++ show disconnected ++ ", released=" ++ show (isJust finished))
            ( property
                ( outcome == Just (Left NotConnected)
                    && ended
                    && not disconnected
                    && isJust finished
                )
            )
      _ -> pure (counterexample "the first connect failed" False)

-- | A session with nothing unacknowledged is stored too, so the next connect
-- with Session Present 1 resumes it and resends nothing ([MQTT-3.1.2-23]).
storeResumesEmpty :: ProtocolVersion -> Property
storeResumesEmpty version =
  once $ ioProperty $ do
    (store, ref) <- memoryStore
    (transport, _) <- fakeTransport version (resuming version False CA.defaultConnAckProperties)
    result <- guarded (storedOptions version store transport)
    case result of
      Just (Right (old, _)) -> do
        disconnect old
        finished <- waitFinished old
        stored <- readIORef ref
        (transport2, fake) <- fakeTransport version (resuming version True CA.defaultConnAckProperties)
        retried <- guarded (storedOptions version store transport2)
        ok <-
          case retried of
            Just (Right (new, _)) -> True <$ disconnect new
            _ -> pure False
        sent <- sentPackets version fake
        pure
          ( counterexample ("sent: " ++ show sent) $
              finished && isJust stored && ok && null (publishes sent)
          )
      _ -> pure (counterexample "the first connect failed" False)

-- | A connect the server refuses ends nothing, so the stored session is left
-- as it was: the same bytes. Here the refused connect asks for no session
-- expiry, which must not make the store lose the session it never ended
-- ([MQTT-3.2.2-4]; v5 [MQTT-3.1.2-23]).
storeKeptOnRefusal :: Property
storeKeptOnRefusal =
  once $ ioProperty $ do
    (store, ref) <- memoryStore
    (transport, _) <- fakeTransport MQTT50 (resuming MQTT50 False CA.defaultConnAckProperties)
    result <- guarded (storedOptions MQTT50 store transport)
    case result of
      Just (Right (old, _)) -> do
        disconnect old
        finished <- waitFinished old
        before <- readIORef ref
        (refusing, _) <- fakeTransport MQTT50 refusal
        refusedConnect <- guarded ((storedOptions MQTT50 store refusing) {optionsSession = PersistentSession 0})
        after <- readIORef ref
        let refusedOnce = case refusedConnect of
              Just (Left (ConnectClosed (ClosedRefused _))) -> True
              _ -> False
        pure
          ( counterexample ("refused: " ++ show (fmap (either show (const "connected")) refusedConnect)) $
              finished && isJust before && before == after && refusedOnce
          )
      _ -> pure (counterexample "the first connect failed" False)
  where
    refusal packet =
      case packet of
        ConnectPacket _ ->
          [ ConnAckPacket
              ConnAck
                { connAckSessionPresent = False
                , connAckResult = ConnAckV50 (ReasonCode 0x87)
                , connAckProperties = CA.defaultConnAckProperties
                }
          ]
        _ -> []

-- | The store holds bytes that are not a session this connect can read, so
-- the connect starts without one. The server refuses it, and the bytes are
-- left as they were: a connection that was never accepted ends nothing.
storeUnreadKeptOnRefusal :: Property
storeUnreadKeptOnRefusal =
  once $ ioProperty $ do
    (store, ref) <- memoryStore
    writeIORef ref (Just "not a session")
    (refusing, _) <- fakeTransport MQTT50 (answering False (ConnAckV50 (ReasonCode 0x87)))
    refusedConnect <- guarded (storedOptions MQTT50 store refusing)
    after <- readIORef ref
    let refusedOnce = case refusedConnect of
          Just (Left (ConnectClosed (ClosedRefused _))) -> True
          _ -> False
    pure
      ( counterexample ("refused: " ++ show (fmap (either show (const "connected")) refusedConnect) ++ ", stored: " ++ show after) $
          refusedOnce && after == Just "not a session"
      )

-- | A CleanSession connect deletes the stored session before it starts: the
-- session it names is a new one, so the store holds nothing once it connects
-- ([MQTT-3.1.2-6]).
storeCleanDeletes :: ProtocolVersion -> Property
storeCleanDeletes version =
  once $ ioProperty $ do
    (store, ref) <- memoryStore
    (transport, _) <- fakeTransport version (resuming version False CA.defaultConnAckProperties)
    result <- guarded (storedOptions version store transport)
    case result of
      Just (Right (old, _)) -> do
        disconnect old
        finished <- waitFinished old
        before <- readIORef ref
        (transport2, _) <- fakeTransport version (resuming version False CA.defaultConnAckProperties)
        cleaned <- guarded ((storedOptions version store transport2) {optionsSession = CleanSession})
        after <- readIORef ref
        connected <-
          case cleaned of
            Just (Right (new, _)) -> True <$ disconnect new
            _ -> pure False
        pure
          ( counterexample ("before: " ++ show (isJust before)) $
              finished && isJust before && isNothing after && connected
          )
      _ -> pure (counterexample "the first connect failed" False)

-- | A store whose every action throws. 'connect' reads the store before it
-- starts ('sessionLoad' for 'PersistentSession', 'sessionDelete' for
-- 'CleanSession'). Whatever it does with the exception, the transport is
-- closed once it has failed, as on every other failure of 'connect'.
storeThrows :: SessionPolicy -> Property
storeThrows policy =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT50 (resuming MQTT50 False CA.defaultConnAckProperties)
    result <- try (guarded ((storedOptions MQTT50 throwingStore transport) {optionsSession = policy}))
    outcome <-
      case result of
        Left err -> pure ("threw " ++ show (err :: IOException))
        Right Nothing -> pure "gave no result within 5 s"
        Right (Just (Left err)) -> pure ("failed with " ++ show err)
        Right (Just (Right (client, _))) -> "connected" <$ disconnect client
    closed <- readMVar (fakeClosed fake)
    pure (counterexample ("connect " ++ outcome ++ ", closed=" ++ show closed) closed)
  where
    throwingStore :: SessionStore
    throwingStore =
      SessionStore
        { sessionLoad = \_ -> unavailable
        , sessionSave = \_ _ -> unavailable
        , sessionDelete = \_ -> unavailable
        }

    unavailable :: IO a
    unavailable = throwIO (userError "store unavailable")

-- | A fresh client has no session state, so 'connect' with
-- 'PersistentSession' to a server that answers Session Present 1 fails with
-- 'ClosedProtocolError' 0x82 (v5 §3.2.2.2 [MQTT-3.2.2-4]; v3 §3.2.2.2) and
-- closes the transport. On 5.0 the client sends DISCONNECT 0x82 after the
-- CONNECT (v5 §4.13.1); on 3.1.1 it sends nothing after the CONNECT.
connectNoSession :: ProtocolVersion -> Property
connectNoSession version =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport version (resuming version True CA.defaultConnAckProperties)
    result <- guarded (persistent version transport)
    failed <- expectFailure "connect" isProtocolError fake result
    sent <- sentPackets version fake
    let expected = [ReasonProtocolError | version == MQTT50]
        disconnects = [disconnectReason d | DisconnectPacket d <- sent]
        shape = case sent of
          ConnectPacket c : rest -> not (connectCleanStart c) && length rest == length expected
          _ -> False
    pure (failed .&&. counterexample ("sent: " ++ show sent) (shape && disconnects == expected))
  where
    isProtocolError (ConnectClosed (ClosedProtocolError code _)) = code == ReasonProtocolError
    isProtocolError _ = False

-- | The session is resumed by 'reconnect' in the same process: a client
-- connected with 'PersistentSession' and Session Present 0, then
-- disconnected, reconnects and the server answers Session Present 1. The
-- engine kept its session state, so the connection is accepted (v5 §3.2.2.2
-- [MQTT-3.2.2-4]; v3 §3.2.2.2) and stays open.
reconnectSessionPresent :: ProtocolVersion -> Property
reconnectSessionPresent version =
  once $ ioProperty $ do
    (old, _) <- connectPersistent version (resuming version False CA.defaultConnAckProperties)
    disconnect old
    (transport, _) <- fakeTransport version (resuming version True CA.defaultConnAckProperties)
    result <- guardedReconnect old (persistent version transport)
    case result of
      Just (Right (new, connAck)) -> do
        open <- isNothing <$> closeReason new
        disconnect new
        pure $
          counterexample ("session present=" ++ show (connAckSessionPresent connAck) ++ ", open=" ++ show open) $
            property (connAckSessionPresent connAck && open)
      Just (Left err) -> pure (counterexample ("reconnect: " ++ show err) False)
      Nothing -> pure (counterexample "reconnect: no result within 5 s" False)

-- | A reconnect times its CONNECT from now, not from the old connection's
-- last tick. With an Authentication Method nothing but AUTH and DISCONNECT
-- goes out before CONNACK ([MQTT-3.1.2-30]), so a CONNECT timed from 800 ms
-- ago would be closed as silent at the first tick. The CONNACK comes 300 ms
-- late, after at least one tick.
reconnectAfterGap :: Property
reconnectAfterGap =
  once $ ioProperty $ do
    (transport, _) <- lateConnAck
    result <- guarded (gapOptions transport)
    case result of
      Just (Right (client, _)) -> do
        rounds <- reconnecting (3 :: Int) client
        pure $
          counterexample (unlines (map show rounds)) $
            property (length rounds == 3 && all fine rounds)
      _ -> pure (counterexample ("connect failed: " ++ maybe "timeout" (either show (const "")) result) False)
  where
    lateConnAck :: IO (Transport, Fake)
    lateConnAck = fakeTransportHooked MQTT50 hook (authServer False)

    hook :: Packet -> IO ()
    hook packet =
      case packet of
        ConnectPacket _ -> threadDelay 300000
        _ -> pure ()

    gapOptions :: Transport -> ConnectOptions
    gapOptions transport = (authOptions transport Nothing) {optionsKeepAlive = KeepAlive 1}

    -- Each round: disconnect, wait past the Keep Alive, reconnect. It gives
    -- whether the connection was open, or why the reconnect failed, and what
    -- the new connection sent. The rounds stop at the first failure.
    reconnecting :: Int -> Client -> IO [(Either String Bool, [Packet])]
    reconnecting 0 client = [] <$ disconnect client
    reconnecting n client = do
      disconnect client
      threadDelay 800000
      (transport, fake) <- lateConnAck
      reconnected <- guardedReconnect client (gapOptions transport)
      case reconnected of
        Just (Right (new, _)) -> do
          open <- isNothing <$> closeReason new
          rest <- reconnecting (n - 1) new
          sent <- sentPackets MQTT50 fake
          pure ((Right open, sent) : rest)
        _ -> do
          sent <- sentPackets MQTT50 fake
          pure [(Left (maybe "no result within 5 s" (either show (const "")) reconnected), sent)]

    fine :: (Either String Bool, [Packet]) -> Bool
    fine (Right True, [ConnectPacket _, DisconnectPacket _]) = True
    fine _ = False

-- | A QoS 1 and a QoS 2 message are sent and not acknowledged; the old
-- connection closes and both 'publish' calls return 'NotConnected', but the
-- messages stay in the session. The server resumes it with Session Present 1,
-- and the new handle resends both PUBLISHes with DUP=1 and their original
-- identifiers, before a new publish, which takes the next identifier
-- ([MQTT-4.4.0-1], [MQTT-3.3.1-1]; [MQTT-3.1.2-4], [MQTT-3.2.2-2] on 3.1.1,
-- [MQTT-3.2.2-3] on 5.0). The PUBREC is answered with PUBREL.
reconnectResend :: ProtocolVersion -> Property
reconnectResend version =
  once $ ioProperty $ do
    (old, oldFake) <- connectPersistent version (resuming version False CA.defaultConnAckProperties)
    first <- forkPublish old (messageOf AtLeastOnce (TopicName "t") "one")
    _ <- waitPending old 1
    second <- forkPublish old (messageOf ExactlyOnce (TopicName "t") "two")
    _ <- waitPending old 2
    disconnect old
    outcomes <- mapM (timeout 5000000 . readMVar) [first, second]
    let script packet =
          case packet of
            ConnectPacket _ -> [accepted version True CA.defaultConnAckProperties]
            PublishPacket p
              | Just (PacketId n) <- publishPacketId p ->
                  case messageQoS (publishMessage p) of
                    ExactlyOnce -> [PubRecPacket (ackFor n)]
                    _ -> [PubAckPacket (ackFor n)]
            PubRelPacket a -> [PubCompPacket a]
            _ -> []
    (transport, fake) <- fakeTransport version script
    result <- guardedReconnect old (persistent version transport)
    third <-
      case result of
        Just (Right (new, _)) -> do
          outcome <- timeout 5000000 (publish new (messageOf AtLeastOnce (TopicName "t") "three"))
          disconnect new
          pure outcome
        _ -> pure Nothing
    oldSent <- sentPackets version oldFake
    sent <- sentPackets version fake
    let rels = [ackPacketId a | PubRelPacket a <- sent]
        resumed = [connectCleanStart c | ConnectPacket c <- sent]
    pure $
      counterexample ("outcomes: " ++ show outcomes ++ ", third: " ++ show third ++ ", old sent: " ++ show oldSent ++ ", new sent: " ++ show sent) $
        property
          ( outcomes == [Just (Left NotConnected), Just (Left NotConnected)]
              && publishes oldSent
                == [(pidOf 1, False, AtLeastOnce, Payload "one"), (pidOf 2, False, ExactlyOnce, Payload "two")]
              && resumed == [False]
              && take 2 (publishes sent)
                == [(pidOf 1, True, AtLeastOnce, Payload "one"), (pidOf 2, True, ExactlyOnce, Payload "two")]
              -- The new message's identifier depends on whether the server's PUBACK
              -- for the resent message has already arrived, so only its DUP and QoS
              -- are fixed.
              && [(dup, qos, payload) | (_, dup, qos, payload) <- publishes sent, payload == Payload "three"]
                == [(False, AtLeastOnce, Payload "three")]
              && rels == [PacketId 2]
              && fmap isAcknowledged third == Just True
          )
  where
    isAcknowledged (Right (Acknowledged _)) = True
    isAcknowledged _ = False

-- | As 'reconnectResend', but the server answers Session Present 0: the
-- session state is discarded ([MQTT-3.2.2-5]), so nothing is resent and the
-- identifiers are free again: a new publish takes identifier 1.
reconnectDiscarded :: ProtocolVersion -> Property
reconnectDiscarded version =
  once $ ioProperty $ do
    (old, _) <- connectPersistent version (resuming version False CA.defaultConnAckProperties)
    first <- forkPublish old (messageOf AtLeastOnce (TopicName "t") "one")
    _ <- waitPending old 1
    second <- forkPublish old (messageOf ExactlyOnce (TopicName "t") "two")
    _ <- waitPending old 2
    disconnect old
    outcomes <- mapM (timeout 5000000 . readMVar) [first, second]
    let script packet =
          case packet of
            ConnectPacket _ -> [accepted version False CA.defaultConnAckProperties]
            PublishPacket p | Just (PacketId n) <- publishPacketId p -> [PubAckPacket (ackFor n)]
            _ -> []
    (transport, fake) <- fakeTransport version script
    result <- guardedReconnect old (persistent version transport)
    third <-
      case result of
        Just (Right (new, _)) -> do
          outcome <- timeout 5000000 (publish new (messageOf AtLeastOnce (TopicName "t") "three"))
          disconnect new
          pure outcome
        _ -> pure Nothing
    sent <- sentPackets version fake
    pure $
      counterexample ("outcomes: " ++ show outcomes ++ ", third: " ++ show third ++ ", new sent: " ++ show sent) $
        property
          ( outcomes == [Just (Left NotConnected), Just (Left NotConnected)]
              && publishes sent == [(pidOf 1, False, AtLeastOnce, Payload "three")]
              && null [() | PubRelPacket _ <- sent]
              && third == Just (Right (Acknowledged ReasonSuccess))
          )

-- | 5.0. The first connection has Receive Maximum 1 and Topic Alias Maximum
-- 5: the first QoS 1 publish on "a" defines alias 1 and takes the whole
-- quota. After a Session Present 1 reconnect with Receive Maximum 2, the
-- resend defines alias 1 again with the full topic, since the table starts
-- empty on each connection ([MQTT-3.3.2-7]), and a second publish goes out at
-- once with the alias alone, since the quota starts again from the new
-- Receive Maximum ([MQTT-4.9.0-1]).
reconnectQuotaAliases :: Property
reconnectQuotaAliases =
  once $ ioProperty $ do
    let limits n = CA.defaultConnAckProperties {CA.propReceiveMaximum = ReceiveMaximum n, CA.propTopicAliasMaximum = TopicAliasMaximum 5}
    (old, oldFake) <- connectPersistent MQTT50 (resuming MQTT50 False (limits 1))
    first <- forkPublish old (messageOf AtLeastOnce (TopicName "a") "one")
    _ <- waitPending old 1
    disconnect old
    (transport, fake) <- fakeTransport MQTT50 (resuming MQTT50 True (limits 2))
    result <- guardedReconnect old (persistent MQTT50 transport)
    outcomes <-
      case result of
        Just (Right (new, _)) -> do
          second <- forkPublish new (messageOf AtLeastOnce (TopicName "a") "two")
          _ <- waitPending new 1
          -- 'disconnect' waits until every packet of the steps before it is sent.
          disconnect new
          mapM (timeout 5000000 . readMVar) [first, second]
        _ -> pure []
    oldSent <- sentPackets MQTT50 oldFake
    sent <- sentPackets MQTT50 fake
    let aliased packets =
          [ (publishPacketId p, publishDup p, messageTopic m, P.propTopicAlias (messageProperties m))
          | PublishPacket p <- packets
          , let m = publishMessage p
          ]
    pure $
      counterexample ("outcomes: " ++ show outcomes ++ ", old: " ++ show (aliased oldSent) ++ ", new: " ++ show (aliased sent)) $
        property
          ( outcomes == [Just (Left NotConnected), Just (Left NotConnected)]
              && aliased oldSent == [(pidOf 1, False, TopicName "a", TopicAlias 1)]
              && aliased sent
                == [ (pidOf 1, True, TopicName "a", TopicAlias 1)
                   , (pidOf 2, False, TopicName "", TopicAlias 1)
                   ]
          )

-- | No loss and no duplicate of a QoS 2 message across a close and a resumed
-- session. With a delivery capacity of 1, the server sends two QoS 2
-- PUBLISHes: the first fills the application's queue and is answered with
-- PUBREC; the second is accepted by the engine but waits in the internal
-- queue, so no PUBREC goes out. The client disconnects, and the second
-- message leaves the session with its identifier: the server still owns it.
-- The server resumes the session, resends the second PUBLISH with DUP=1 and
-- sends PUBREL for the first ([MQTT-4.4.0-1]). The engine delivers the
-- resent message and answers PUBREC. The old handle receives the first
-- message, then end of file; the new handle receives the second, once, and
-- then what follows ([MQTT-4.3.3-10]).
reconnectNoLoss :: Property
reconnectNoLoss =
  once $ ioProperty $ do
    let inbound dup n payload =
          PublishPacket
            Publish
              { publishDup = dup
              , publishPacketId = Just (PacketId n)
              , publishMessage = messageOf ExactlyOnce (TopicName "t") payload
              }
        firstScript packet =
          case packet of
            ConnectPacket _ -> [accepted MQTT311 False CA.defaultConnAckProperties, inbound False 1 "m1", inbound False 2 "m2"]
            _ -> []
    pubrec <- newEmptyMVar
    let hook packet =
          case packet of
            PubRecPacket _ -> void (tryPutMVar pubrec ())
            _ -> pure ()
    (transport, oldFake) <- fakeTransportHooked MQTT311 hook firstScript
    result <- guarded (persistent MQTT311 transport) {optionsDeliveryCapacity = ReceiveMaximum 1}
    case result of
      Just (Right (old, _)) -> do
        -- PUBREC 1 means the first message is in the application's queue;
        -- then the second is accepted and waits in the internal queue.
        recorded <- timeout 5000000 (readMVar pubrec)
        waiting <- waitUntil ((== 1) <$> clientInboxSize old)
        disconnect old
        let sentinel = PublishPacket Publish {publishDup = False, publishPacketId = Nothing, publishMessage = messageOf AtMostOnce (TopicName "t") "after"}
            script packet =
              case packet of
                ConnectPacket _ ->
                  [accepted MQTT311 True CA.defaultConnAckProperties, inbound True 2 "m2", PubRelPacket (ackFor 1)]
                PubRecPacket a -> [PubRelPacket a]
                PubCompPacket a | ackPacketId a == PacketId 2 -> [sentinel]
                _ -> []
        (transport2, fake) <- fakeTransport MQTT311 script
        resumed <- guardedReconnect old (persistent MQTT311 transport2)
        newMessages <-
          case resumed of
            Just (Right (new, _)) -> do
              messages <- sequence [timeout 5000000 (receive new), timeout 5000000 (receive new)]
              disconnect new
              pure [messagePayload m | Just m <- messages]
            _ -> pure []
        let next = timeout 5000000 (try (receive old) :: IO (Either ConnectionClosed (Message PublishProperties)))
        oldMessages <- sequence [next, next]
        oldSent <- sentPackets MQTT311 oldFake
        sent <- sentPackets MQTT311 fake
        let oldPayloads = [messagePayload m | Just (Right m) <- oldMessages]
            ended = case oldMessages of
              [_, Just (Left _)] -> True
              _ -> False
        pure $
          counterexample
            ( "recorded=" ++ show (isJust recorded) ++ ", waiting=" ++ show waiting
                ++ ", new handle: " ++ show newMessages ++ ", old handle: " ++ show oldPayloads
                ++ ", ended=" ++ show ended ++ ", old sent: " ++ show oldSent ++ ", new sent: " ++ show sent
            )
            $ property
              ( isJust recorded
                  && waiting
                  && [ackPacketId a | PubRecPacket a <- oldSent] == [PacketId 1]
                  && newMessages == [Payload "m2", Payload "after"]
                  && oldPayloads == [Payload "m1"]
                  && ended
                  && [ackPacketId a | PubRecPacket a <- sent] == [PacketId 2]
                  && [ackPacketId a | PubCompPacket a <- sent] == [PacketId 1, PacketId 2]
              )
      _ -> pure (counterexample "connect failed" False)

-- | The two handles share one 'RequestId' counter: the new client's
-- 'clientNextRequest' is the old one's, and it keeps counting from where the
-- old client stopped.
reconnectRequestIds :: Property
reconnectRequestIds =
  once $ ioProperty $ do
    (old, _) <- connectPersistent MQTT311 (resuming MQTT311 False CA.defaultConnAckProperties)
    _ <- publish old (messageOf AtMostOnce (TopicName "t") "x")
    disconnect old
    before <- readTVarIO (clientNextRequest old)
    (transport, _) <- fakeTransport MQTT311 (resuming MQTT311 True CA.defaultConnAckProperties)
    result <- guardedReconnect old (persistent MQTT311 transport)
    case result of
      Just (Right (new, _)) -> do
        afterConnect <- readTVarIO (clientNextRequest new)
        _ <- publish new (messageOf AtMostOnce (TopicName "t") "y")
        afterPublish <- readTVarIO (clientNextRequest old)
        disconnect new
        pure $
          counterexample ("before=" ++ show before ++ ", after connect=" ++ show afterConnect ++ ", after publish=" ++ show afterPublish) $
            property
              ( clientNextRequest new == clientNextRequest old
                  && before == 3
                  && afterConnect == before + 1
                  && afterPublish == afterConnect + 1
              )
      _ -> pure (counterexample "reconnect failed" False)

-- | Connect a persistent-session client, send a QoS 1 publish that is never
-- acknowledged, and close the connection: the message stays in flight with
-- identifier 1. Returns the client and the publish's outcome, which is
-- 'NotConnected'.
inFlightThenClosed :: ProtocolVersion -> IO (Client, Maybe (Either LocalError PublishResult))
inFlightThenClosed version = do
  (old, _) <- connectPersistent version (resuming version False CA.defaultConnAckProperties)
  first <- forkPublish old (messageOf AtLeastOnce (TopicName "t") "one")
  _ <- waitPending old 1
  disconnect old
  outcome <- timeout 5000000 (readMVar first)
  pure (old, outcome)

-- | A server that resumes the session with Session Present 1 and acknowledges
-- each QoS 1 PUBLISH sent for the first time (DUP=0). A resend (DUP=1) is
-- left unacknowledged, so its packet identifier stays in use and a new
-- publish cannot take it: had the resend been acknowledged first, the new
-- publish would take its identifier or the next one depending on which the
-- engine handled first, and a test of the identifier would be racy.
resumingAcking :: ProtocolVersion -> Packet -> [Packet]
resumingAcking version packet =
  case packet of
    ConnectPacket _ -> [accepted version True CA.defaultConnAckProperties]
    PublishPacket p
      | not (publishDup p)
      , Just (PacketId n) <- publishPacketId p ->
          [PubAckPacket (ackFor n)]
    _ -> []

-- | Reconnect with Session Present 1, publish a new QoS 1 message and
-- disconnect. Returns the new publish's outcome and the PUBLISHes sent on the
-- new transport.
resumeAndPublish :: Client -> ProtocolVersion -> IO (Maybe (Either LocalError PublishResult), [(Maybe PacketId, Bool, QoS, Payload)])
resumeAndPublish old version = do
  (transport, fake) <- fakeTransport version (resumingAcking version)
  result <- guardedReconnect old (persistent version transport)
  outcome <-
    case result of
      Just (Right (new, _)) -> do
        outcome <- timeout 5000000 (publish new (messageOf AtLeastOnce (TopicName "t") "two"))
        disconnect new
        pure outcome
      _ -> pure Nothing
  sent <- sentPackets version fake
  pure (outcome, publishes sent)

-- | 5.0. A QoS 1 message is in flight when the connection closes. A
-- reconnect is accepted with Session Present 0, which discards the session
-- state ([MQTT-3.2.2-5]), and the server then closes at once with DISCONNECT.
-- The reconnect was accepted, so it returns the new handle, which reports the
-- close. A further reconnect from that handle with Session Present 1 resends
-- nothing, and a new publish takes identifier 1 again, which shows the
-- discarded message's identifier was freed.
reconnectClosedAfterDiscard :: Property
reconnectClosedAfterDiscard =
  once $ ioProperty $ do
    (old, outcome) <- inFlightThenClosed MQTT50
    (transport, _) <- fakeTransport MQTT50 closing
    result <- guardedReconnect old (persistent MQTT50 transport)
    case result of
      Just (Right (new, _)) -> do
        finished <- waitFinished new
        reason <- closeReason new
        (second, sent) <- resumeAndPublish new MQTT50
        pure $
          counterexample
            ("outcome: " ++ show outcome ++ ", reason: " ++ show reason ++ ", second: " ++ show second ++ ", sent: " ++ show sent)
            ( finished
                && reason == Just (ClosedByServer closingDisconnect)
                && outcome == Just (Left NotConnected)
                && second == Just (Right (Acknowledged ReasonSuccess))
                && sent == [(pidOf 1, False, AtLeastOnce, Payload "two")]
            )
      _ -> pure (counterexample ("reconnect: " ++ maybe "no result within 5 s" (either show (const "connected")) result) False)
  where
    closingDisconnect :: Disconnect
    closingDisconnect = Disconnect {disconnectReason = ReasonNormalDisconnection, disconnectProperties = D.defaultDisconnectProperties}

    closing packet =
      case packet of
        ConnectPacket _ -> [accepted MQTT50 False CA.defaultConnAckProperties, DisconnectPacket closingDisconnect]
        _ -> []

-- | A QoS 1 message is in flight when the connection closes. A reconnect is
-- refused by CONNACK, which keeps the local session state (coordinator
-- decision), so a further reconnect with Session Present 1 resends the
-- message with DUP=1 and identifier 1 ([MQTT-4.4.0-1]), and a new publish
-- takes identifier 2.
reconnectFailedAfterRefusal :: Property
reconnectFailedAfterRefusal =
  once $ ioProperty $ do
    (old, outcome) <- inFlightThenClosed MQTT311
    let refusal = ConnAckV311 ReturnIdentifierRejected
        connAck = ConnAck {connAckSessionPresent = False, connAckResult = refusal, connAckProperties = CA.defaultConnAckProperties}
    (transport, fake) <- fakeTransport MQTT311 (answering False refusal)
    result <- guardedReconnect old (persistent MQTT311 transport)
    failed <- expectFailure "first reconnect" (== ConnectClosed (ClosedRefused connAck)) fake result
    (second, sent) <- resumeAndPublish old MQTT311
    pure $
      failed
        .&&. counterexample
          ("outcome: " ++ show outcome ++ ", second: " ++ show second ++ ", sent: " ++ show sent)
          ( outcome == Just (Left NotConnected)
              && second == Just (Right (Acknowledged ReasonSuccess))
              && sent
                == [ (pidOf 1, True, AtLeastOnce, Payload "one")
                   , (pidOf 2, False, AtLeastOnce, Payload "two")
                   ]
          )

-- Reader and writer -----------------------------------------------------------

-- | A QoS 0 PUBLISH from the server on topic "t".
inboundQoS0 :: ByteString -> Packet
inboundQoS0 payload =
  PublishPacket Publish {publishDup = False, publishPacketId = Nothing, publishMessage = messageOf AtMostOnce (TopicName "t") payload}

-- | With a delivery capacity of 1 and an application that does not call
-- 'receive', the reader stops reading once two of the server's ten messages
-- are held, so the PINGRESP the server sends is not read. That is not a ping
-- timeout: well after the timeout has passed the connection is still open.
-- The application then receives all ten messages, and the connection stays
-- open.
pausedReceiveStaysOpen :: Property
pausedReceiveStaysOpen =
  once $ ioProperty $ do
    pinged <- newEmptyMVar
    let script packet =
          case packet of
            ConnectPacket _ -> accepted MQTT311 False CA.defaultConnAckProperties : map (inboundQoS0 . ByteString.singleton) [1 .. 10]
            PingReqPacket -> [PingRespPacket]
            _ -> []
        hook packet =
          case packet of
            PingReqPacket -> void (tryPutMVar pinged ())
            _ -> pure ()
    (transport, _) <- fakeTransportHooked MQTT311 hook script
    result <- guarded (options transport) {optionsKeepAlive = KeepAlive 1, optionsPingTimeout = Just 0.1, optionsDeliveryCapacity = ReceiveMaximum 1}
    case result of
      Just (Right (client, _)) -> do
        sawPing <- timeout 5000000 (readMVar pinged)
        threadDelay 700000
        paused <- closeReason client
        messages <- forM [1 .. 10 :: Int] (const (timeout 5000000 (receive client)))
        threadDelay 400000
        drained <- closeReason client
        disconnect client
        pure $
          counterexample ("PINGREQ seen=" ++ show (isJust sawPing) ++ ", while paused: " ++ show paused ++ ", after: " ++ show drained) $
            property
              ( isJust sawPing
                  && isNothing paused
                  && [messagePayload m | Just m <- messages] == map (Payload . ByteString.singleton) [1 .. 10]
                  && isNothing drained
              )
      _ -> pure (counterexample "connect failed" False)

-- | The transport, with writes that block once the flag is set, until the
-- transport is closed.
blockingTransport :: Transport -> IO (Transport, IORef Bool)
blockingTransport transport = do
  blocked <- newIORef False
  closed <- newEmptyMVar :: IO (MVar ())
  let send bytes = do
        blocking <- readIORef blocked
        if blocking
          then readMVar closed >> throwIO (userError "closed")
          else transportSend transport bytes
      close = tryPutMVar closed () >> transportClose transport
  pure (transport {transportSend = send, transportClose = close}, blocked)

-- | The peer stops reading after CONNACK, so the write of a QoS 0 PUBLISH
-- blocks. The client goes on: its PINGREQ waits behind the blocked write, no
-- PINGRESP comes, and the ping timeout closes the connection. The publish
-- fails with 'NotConnected'.
blockedWriteClosed :: Property
blockedWriteClosed =
  once $ ioProperty $ do
    (fake, _) <- fakeTransport MQTT311 (resuming MQTT311 False CA.defaultConnAckProperties)
    (transport, blocked) <- blockingTransport fake
    result <- guarded (options transport) {optionsKeepAlive = KeepAlive 1, optionsPingTimeout = Just 0.1}
    case result of
      Just (Right (client, _)) -> do
        writeIORef blocked True
        outcome <- forkPublish client (messageOf AtMostOnce (TopicName "t") "x")
        finished <- waitFinished client
        reason <- closeReason client
        failed <- timeout 5000000 (readMVar outcome)
        pure $
          counterexample ("finished=" ++ show finished ++ ", reason=" ++ show reason ++ ", publish=" ++ show failed) $
            property (finished && reason == Just ClosedPingTimeout && failed == Just (Left NotConnected))
      _ -> pure (counterexample "connect failed" False)

-- | With Keep Alive 0 nothing notices the blocked write, but the client
-- still takes requests: 'disconnect' returns once the wait for the writer
-- has run out, and the blocked publish fails with 'NotConnected'.
blockedWriteDisconnect :: Property
blockedWriteDisconnect =
  once $ ioProperty $ do
    (fake, _) <- fakeTransport MQTT311 (resuming MQTT311 False CA.defaultConnAckProperties)
    (transport, blocked) <- blockingTransport fake
    result <- guarded (options transport) {optionsPingTimeout = Just 0.2}
    case result of
      Just (Right (client, _)) -> do
        writeIORef blocked True
        outcome <- forkPublish client (messageOf AtMostOnce (TopicName "t") "x")
        _ <- waitPending client 1
        returned <- timeout 5000000 (disconnect client)
        reason <- closeReason client
        failed <- timeout 5000000 (readMVar outcome)
        pure $
          counterexample ("disconnect returned=" ++ show (isJust returned) ++ ", reason=" ++ show reason ++ ", publish=" ++ show failed) $
            property (isJust returned && reason == Just ClosedByUser && failed == Just (Left NotConnected))
      _ -> pure (counterexample "connect failed" False)

-- | Every write takes 50 ms. 'disconnect' still puts the DISCONNECT on the
-- wire before the transport is closed (v3 §3.14.4; v5 §3.14.4).
disconnectFlushed :: Property
disconnectFlushed =
  once $ ioProperty $ do
    (fake, _) <- fakeTransport MQTT311 (resuming MQTT311 False CA.defaultConnAckProperties)
    events <- newIORef []
    let record event = atomicModifyIORef' events (\seen -> (event : seen, ()))
        slow =
          fake
            { transportSend = \bytes -> do
                threadDelay 50000
                transportSend fake bytes
                record (Just bytes)
            , transportClose = record Nothing >> transportClose fake
            }
    result <- guarded (options slow)
    case result of
      Just (Right (client, _)) -> do
        returned <- timeout 5000000 (disconnect client)
        seen <- reverse <$> readIORef events
        let written = concat [packetsIn MQTT311 bytes | Just bytes <- takeWhile isJust seen]
        pure $
          counterexample ("written before the first close: " ++ show written) $
            property (isJust returned && [() | DisconnectPacket _ <- written] == [()])
      _ -> pure (counterexample "connect failed" False)

-- | 'disconnectWith' sends the DISCONNECT it is given. Reason 0x87 is one only
-- a server may send (v5 [MQTT-3.14.2-1]): it is refused, nothing is sent and
-- the connection stays open. So is a Session Expiry Interval of 60, since the
-- CONNECT's was 0 (v5 §3.14.2.2.2). Reason 0x04 with a Session Expiry Interval
-- of 0 then reaches the server as given, and the connection closes.
disconnectWithReason :: Property
disconnectWithReason =
  once $ ioProperty $ do
    (transport, fake) <- fakeTransport MQTT50 (accepting50 CA.defaultConnAckProperties)
    result <- guarded (options transport) {optionsVersion = MQTT50}
    case result of
      Just (Right (client, _)) -> do
        refusal <- timeout 5000000 (disconnectWith client (disconnectPacket (ReasonCode 0x87) D.defaultDisconnectProperties))
        afterRefusal <- closeReason client
        extended <- timeout 5000000 (disconnectWith client (disconnectPacket (ReasonCode 0x00) extending))
        afterExtended <- closeReason client
        done <- timeout 5000000 (disconnectWith client (disconnectPacket ReasonDisconnectWithWill expiring))
        afterDone <- closeReason client
        sent <- sentPackets MQTT50 fake
        let disconnects = [d | DisconnectPacket d <- sent]
        pure $
          counterexample (show (refusal, afterRefusal, extended, afterExtended, done, afterDone, disconnects)) $
            property
              ( refusal == Just (Left (InvalidDisconnectReason (ReasonCode 0x87)))
                  && isNothing afterRefusal
                  && extended == Just (Left SessionExpiryNotAllowed)
                  && isNothing afterExtended
                  && done == Just (Right ())
                  && afterDone == Just ClosedByUser
                  && disconnects == [disconnectPacket ReasonDisconnectWithWill expiring]
              )
      _ -> pure (counterexample "connect failed" False)
  where
    disconnectPacket :: ReasonCode -> DisconnectProperties -> Disconnect
    disconnectPacket reason properties = Disconnect {disconnectReason = reason, disconnectProperties = properties}

    expiring :: DisconnectProperties
    expiring = D.defaultDisconnectProperties {D.propSessionExpiryInterval = Just (SessionExpiryInterval 0)}

    extending :: DisconnectProperties
    extending = D.defaultDisconnectProperties {D.propSessionExpiryInterval = Just (SessionExpiryInterval 60)}

-- | The write of a QoS 0 PUBLISH fails: the connection closes with
-- 'ClosedTransport' and the publish fails with 'NotConnected', since it was
-- not written.
writeFailureCloses :: Property
writeFailureCloses =
  once $ ioProperty $ do
    let hook packet =
          case packet of
            PublishPacket _ -> throwIO (userError "write failed")
            _ -> pure ()
    (transport, _) <- fakeTransportHooked MQTT311 hook (resuming MQTT311 False CA.defaultConnAckProperties)
    result <- guarded (options transport)
    case result of
      Just (Right (client, _)) -> do
        outcome <- timeout 5000000 (publish client (messageOf AtMostOnce (TopicName "t") "x"))
        finished <- waitFinished client
        reason <- closeReason client
        let transportFailed = case reason of
              Just (ClosedTransport _) -> True
              _ -> False
        pure $
          counterexample ("publish=" ++ show outcome ++ ", reason=" ++ show reason) $
            property (outcome == Just (Left NotConnected) && finished && transportFailed)
      _ -> pure (counterexample "connect failed" False)

-- | A publish whose payload throws when it is evaluated: the exception is
-- thrown by 'publish', in the caller's thread. The connection stays open, and
-- the next publish is sent.
lazyPublishThrows :: Property
lazyPublishThrows =
  once $ ioProperty $ do
    (transport, _) <- fakeTransport MQTT311 (resuming MQTT311 False CA.defaultConnAckProperties)
    result <- guarded (options transport)
    case result of
      Just (Right (client, _)) -> do
        let failing = (messageOf AtMostOnce (TopicName "t") "x") {messagePayload = Payload (throw (userError "no payload"))}
        thrown <- timeout 5000000 (try (publish client failing))
        reason <- closeReason client
        next <- timeout 5000000 (publish client (messageOf AtMostOnce (TopicName "t") "y"))
        disconnect client
        pure $
          counterexample ("thrown=" ++ show thrown ++ ", reason=" ++ show reason ++ ", next=" ++ show next) $
            property (thrown == Just (Left (userError "no payload")) && isNothing reason && next == Just (Right Sent))
      _ -> pure (counterexample "connect failed" False)

-- | After the CONNACK, a read returns a chunk that throws when it is
-- evaluated, which ends the reader thread with a non-IO exception. The
-- connection closes with 'ClosedTransport' instead of staying open with
-- nothing reading it (v3 [MQTT-4.8.0-2]).
readerDeathCloses :: Property
readerDeathCloses =
  once $ ioProperty $ do
    unread <- newIORef (either (const ByteString.empty) id (encodePacket MQTT311 connAck))
    started <- newEmptyMVar
    failing <- newEmptyMVar
    let recv _ = do
          readMVar started
          chunk <- atomicModifyIORef' unread (ByteString.empty,)
          if ByteString.null chunk then error "read failed" <$ readMVar failing else pure chunk
        transport =
          Transport
            { transportSend = \_ -> void (tryPutMVar started ())
            , transportRecv = recv
            , transportClose = void (tryPutMVar failing ())
            }
    result <- guarded (options transport)
    case result of
      Just (Right (client, _)) -> do
        _ <- tryPutMVar failing ()
        finished <- waitFinished client
        reason <- closeReason client
        disconnect client
        let transportFailed = case reason of
              Just (ClosedTransport _) -> True
              _ -> False
        pure $
          counterexample ("finished=" ++ show finished ++ ", reason=" ++ show reason) $
            property (finished && transportFailed)
      _ -> pure (counterexample "connect failed" False)
  where
    connAck :: Packet
    connAck =
      ConnAckPacket ConnAck {connAckSessionPresent = False, connAckResult = ConnAckV311 ReturnAccepted, connAckProperties = CA.defaultConnAckProperties}

-- | The first connection of 'reconnectNoLoss', with a session store, and
-- then a new 'connect' from the store, as a restarted process makes. The
-- second message had no PUBREC sent when the connection closed, so the
-- stored session does not hold its identifier: the server's resend is
-- delivered by the new client, which answers PUBREC. The first message was
-- acknowledged, so the old handle still has it and the new client only
-- completes its flow.
storeStrandedQoS2 :: Property
storeStrandedQoS2 =
  once $ ioProperty $ do
    (store, _) <- memoryStore
    let inbound dup n payload =
          PublishPacket
            Publish
              { publishDup = dup
              , publishPacketId = Just (PacketId n)
              , publishMessage = messageOf ExactlyOnce (TopicName "t") payload
              }
        firstScript packet =
          case packet of
            ConnectPacket _ -> [accepted MQTT311 False CA.defaultConnAckProperties, inbound False 1 "m1", inbound False 2 "m2"]
            _ -> []
    pubrec <- newEmptyMVar
    let hook packet =
          case packet of
            PubRecPacket _ -> void (tryPutMVar pubrec ())
            _ -> pure ()
    (transport, _) <- fakeTransportHooked MQTT311 hook firstScript
    result <- guarded (storedOptions MQTT311 store transport) {optionsDeliveryCapacity = ReceiveMaximum 1}
    case result of
      Just (Right (old, _)) -> do
        recorded <- timeout 5000000 (readMVar pubrec)
        waiting <- waitUntil ((== 1) <$> clientInboxSize old)
        disconnect old
        let script packet =
              case packet of
                ConnectPacket _ -> [accepted MQTT311 True CA.defaultConnAckProperties, inbound True 2 "m2", PubRelPacket (ackFor 1)]
                PubRecPacket a -> [PubRelPacket a]
                _ -> []
        (transport2, fake) <- fakeTransport MQTT311 script
        restarted <- guarded (storedOptions MQTT311 store transport2)
        newMessage <-
          case restarted of
            Just (Right (new, _)) -> do
              message <- timeout 5000000 (receive new)
              completed <- waitSent fake (\sent -> [ackPacketId a | PubCompPacket a <- sent] == [PacketId 1, PacketId 2])
              disconnect new
              pure (if completed then messagePayload <$> message else Nothing)
            _ -> pure Nothing
        oldMessage <- timeout 5000000 (receive old)
        sent <- sentPackets MQTT311 fake
        pure $
          counterexample
            ( "recorded=" ++ show (isJust recorded) ++ ", waiting=" ++ show waiting
                ++ ", new handle: " ++ show newMessage ++ ", old handle: " ++ show (messagePayload <$> oldMessage)
                ++ ", new sent: " ++ show sent
            )
            $ property
              ( isJust recorded
                  && waiting
                  && newMessage == Just (Payload "m2")
                  && fmap messagePayload oldMessage == Just (Payload "m1")
                  && [ackPacketId a | PubRecPacket a <- sent] == [PacketId 2]
              )
      _ -> pure (counterexample "connect failed" False)

-- | Wait, for at most five seconds, until the packets the fake server
-- decoded satisfy the condition.
waitSent :: Fake -> ([Packet] -> Bool) -> IO Bool
waitSent fake condition = isJust <$> timeout 5000000 poll
  where
    poll :: IO ()
    poll = do
      sent <- sentPackets MQTT311 fake
      unless (condition sent) (threadDelay 10000 >> poll)
