{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Client" over a fake transport: connecting,
-- authenticating, publishing, closing and reconnecting. A plain connect runs
-- first, and every other client test requires it.
module MQTT.Client
  ( tests,
    -- * Properties
    prop_connects,
    prop_connectFailures,
    prop_connAckRefused,
    prop_endOfStreamConnect,
    prop_connectTimeoutZero,
    prop_interruptedConnect,
    prop_assignedClientIdReturned,
    prop_requestResponseInfo,
    prop_authExchange,
    prop_authHandlerKilled,
    prop_reauthRoundTrip,
    prop_reauthHandlerThrows,
    prop_lazyPublishThrows,
    prop_invalidPayloadRefused,
    prop_receiveMaximumOnWire,
    prop_serverCloses,
    prop_serverDisconnectReason,
    prop_acceptedThenClosed,
    prop_disconnectWithReason,
    prop_reconnectRefusals,
    prop_reconnectAssignedClientId,
    prop_reconnectResend,
    prop_reconnectDiscarded,
    prop_reconnectSessionPresent,
    prop_reconnectQuotaAliases,
    prop_reconnectNoLoss,
    prop_reconnectRequestIds,
    prop_reconnectClosedAfterDiscard,
    prop_reconnectFailedAfterRefusal,
    prop_reconnectAfterGap,
  )
where

import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, readMVar, tryPutMVar)
import Control.Concurrent.STM (atomically, readTVarIO, writeTQueue)
import Control.DeepSeq (NFData)
import Control.Exception (AsyncException (..), IOException, onException, throw,
                          throwIO, toException, try)
import Control.Monad (forM, forM_, replicateM, void)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Data (Data)
import Data.Default (def)
import Data.Either (fromRight)
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef)
import Data.Maybe (isJust, isNothing)
import Data.Text qualified as Text
import Data.Word (Word16, Word32)
import GHC.Generics (Generic)
import Hedgehog (Gen, Property, annotate, cover, evalIO, forAll, property,
                 withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Language.Haskell.TH.Syntax (Lift)
import System.Timeout (timeout)
import Test.Tasty (TestTree, testGroup)
import Test.Vectors (named)

import MQTT.Client.Internal qualified as Internal
import MQTT.Client.Session qualified as Session
import MQTT.Client.Threads qualified as Threads
import MQTT.Client.WriteBuffer qualified as WriteBuffer
import Network.MQTT (Auth (..), AuthHandler, Client (..), ClientId (..),
                     ConnectError (..), ConnectOptions (..), KeepAlive (..),
                     LocalError (..), Message (..), Payload (..),
                     PublishResult (..), ReceiveMaximum (..),
                     SessionExpiryInterval (..), SessionPolicy (..),
                     TopicAlias (..), TopicAliasMaximum (..), Transport (..),
                     closeReason, connect, disconnect, disconnectWith, publish,
                     reauthenticate, serverReference)
import Network.MQTT.Codec (EncodeError (..), encodePacket)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckResult (..),
                                    ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Disconnect qualified as Disconnect
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Property (Authentication (..), ReasonString (..),
                              getReasonString)
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Topic (Topic)
import Test.Client
import Test.Engine (accepting, ackOf, renderPacket)
import Test.Gen.Core (genVersion)
import Test.Gen.Packet (message)
import Test.Gen.Property (genConnAckProperties, genDisconnectProperties,
                          genReasonCode)
import Test.Tree (example, prop, requires, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  requires
    ["MQTT.Engine.Connect.handshake"]
    ( testGroup
        "Client"
        ( example "connects" prop_connects
            : map
              (requires ["MQTT.Client.connects"])
              [ testGroup
                  "connect"
                  [ example "connectFailures" prop_connectFailures,
                    prop "connAckRefused" prop_connAckRefused,
                    example "endOfStreamConnect" prop_endOfStreamConnect,
                    example "connectTimeoutZero" prop_connectTimeoutZero,
                    example "interruptedConnect" prop_interruptedConnect,
                    example "assignedClientIdReturned" prop_assignedClientIdReturned,
                    example "requestResponseInfo" prop_requestResponseInfo
                  ],
                testGroup
                  "auth"
                  [ example "authExchange" prop_authExchange,
                    example "authHandlerKilled" prop_authHandlerKilled,
                    example "reauthRoundTrip" prop_reauthRoundTrip,
                    example "reauthHandlerThrows" prop_reauthHandlerThrows
                  ],
                testGroup
                  "publish"
                  [ example "lazyPublishThrows" prop_lazyPublishThrows,
                    example "invalidPayloadRefused" prop_invalidPayloadRefused,
                    example "receiveMaximumOnWire" prop_receiveMaximumOnWire
                  ],
                testGroup
                  "close"
                  [ example "serverCloses" prop_serverCloses,
                    prop "serverDisconnectReason" prop_serverDisconnectReason,
                    example "acceptedThenClosed" prop_acceptedThenClosed,
                    example "disconnectWithReason" prop_disconnectWithReason
                  ],
                testGroup
                  "reconnect"
                  [ example "reconnectRefusals" prop_reconnectRefusals,
                    example "reconnectAssignedClientId" prop_reconnectAssignedClientId,
                    example "reconnectResend" prop_reconnectResend,
                    example "reconnectDiscarded" prop_reconnectDiscarded,
                    example "reconnectSessionPresent" prop_reconnectSessionPresent,
                    example "reconnectQuotaAliases" prop_reconnectQuotaAliases,
                    example "reconnectNoLoss" prop_reconnectNoLoss,
                    example "reconnectRequestIds" prop_reconnectRequestIds,
                    example "reconnectClosedAfterDiscard" prop_reconnectClosedAfterDiscard,
                    example "reconnectFailedAfterRefusal" prop_reconnectFailedAfterRefusal,
                    example "reconnectAfterGap" prop_reconnectAfterGap
                  ],
                Session.tests,
                Threads.tests,
                Internal.tests,
                WriteBuffer.tests
              ]
        )
    )

--------------------------------------------------------------------------------

-- | A connect to a server that accepts it connects, at either version: the
-- CONNECT goes out, 'connect' returns the CONNACK, and 'disconnect' sends
-- DISCONNECT and closes the transport.
prop_connects :: Property
prop_connects = property do
  forM_ [minBound .. maxBound] \version -> do
    annotate (show version)
    observed <- evalIO (runClient version (resuming version False def) (options version) (const (pure ())))
    observedResult observed === Connected (accepting version False def)
    observedReason observed === Nothing
    wire (observedSent observed) === [cleanConnect, disconnectOf ReasonNormalDisconnection]
    observedClosed observed === True

-- Connect ---------------------------------------------------------------------

-- | A connect that fails: its server, whether its writes block, its options,
-- and the result and packets written it must come to.
data Failing = Failing
  { failingName    :: String,
    failingVersion :: ProtocolVersion,
    failingScript  :: Script,
    failingBlocked :: Bool,
    failingOptions :: Transport -> ConnectOptions,
    failingResult  :: Result,
    failingWritten :: [String]
  }
  deriving stock (Generic)
  deriving anyclass (NFData)

-- | Every way a connect fails ends with the transport closed. A silent server
-- or a write that never ends runs out the connect timeout, or the ping
-- timeout, which is reported the same; a refusal returns the CONNACK; a
-- request that cannot be sent writes nothing; Session Present 1 for a client
-- with no session state is a Protocol Error, answered with DISCONNECT 0x82
-- on 5.0; a failed authentication sends nothing more.
prop_connectFailures :: Property
prop_connectFailures = property do
  spec "MQTT-3.1.3-7, MQTT-3.2.2-4, MQTT-4.12.0-4, MQTT-4.12.0-6, v5 §4.13.1"
  forM_ failures \row -> do
    annotate (failingName row)
    observed <- evalIO (failingRun row)
    observedResult observed === failingResult row
    observedClosed observed === True
    wire (observedSent observed) === failingWritten row
  where
    failingRun :: Failing -> IO (Observed ())
    failingRun row = do
      (fake, server) <- fakeTransport (failingVersion row) (failingScript row)
      (transport, blocked) <- blockable fake
      atomicModifyIORef' blocked (const (failingBlocked row, ()))
      observe server (failingOptions row transport) (const (pure ()))

failures :: [Failing]
failures =
  [ Failing "connackTimeout" MQTT311 silent False (\t -> (options MQTT311 t) {optionsConnectTimeout = Just 0.2}) TimedOut [cleanConnect],
    Failing
      "pingTimeoutBeforeConnack"
      MQTT311
      silent
      False
      (\t -> (options MQTT311 t) {optionsKeepAlive = KeepAlive 1, optionsPingTimeout = Just 0.2, optionsConnectTimeout = Just 3})
      TimedOut
      [cleanConnect, "PINGREQ"],
    Failing "blockedSendTimeout" MQTT311 silent True (\t -> (options MQTT311 t) {optionsConnectTimeout = Just 0.2}) TimedOut [],
    Failing
      "emptyClientIdRefused"
      MQTT311
      (answering identifierRejected)
      False
      (\t -> (options MQTT311 t) {optionsClientId = ClientId "", optionsSession = PersistentSession 0xFFFFFFFF})
      (Declined ConnectEmptyClientId)
      [],
    Failing "refused" MQTT311 (answering identifierRejected) False (options MQTT311) (Failed (Refused identifierRejected)) [cleanConnect],
    Failing "sessionPresentAfterClean" MQTT311 (resuming MQTT311 True def) False (options MQTT311) (Failed (ProtocolError ReasonProtocolError)) [cleanConnect],
    Failing "refusedServerMoved" MQTT50 (answering (redirect ReasonServerMoved "other:1883")) False (options MQTT50) (Failed (Refused (redirect ReasonServerMoved "other:1883"))) [cleanConnect],
    Failing
      "refusedUseAnotherServer"
      MQTT50
      (answering (redirect ReasonUseAnotherServer "a:1883 b:1883"))
      False
      (options MQTT50)
      (Failed (Refused (redirect ReasonUseAnotherServer "a:1883 b:1883")))
      [cleanConnect],
    Failing "authHandlerThrows" MQTT50 (authServer True) False (authOptions (Just (const (throwIO (userError "no credentials"))))) (Failed AuthFailed) [cleanConnect],
    Failing "authHandlerThrowsAsync" MQTT50 (authServer True) False (authOptions (Just (const (throwIO ThreadKilled)))) (Failed AuthFailed) [cleanConnect],
    Failing "authNoHandler" MQTT50 (authServer True) False (authOptions Nothing) (Failed AuthFailed) [cleanConnect],
    Failing
      "authWithoutMethod"
      MQTT50
      (authServer True)
      False
      (\t -> (authOptions (Just answer) t) {optionsProperties = def})
      (Declined ConnectAuthMethodMissing)
      []
  ]
    ++ [ Failing
           ("connectNoSession " <> show version)
           version
           (resuming version True def)
           False
           (persistentOptions version)
           (Failed (ProtocolError ReasonProtocolError))
           ("CONNECT clean=False" : [disconnectOf ReasonProtocolError | version == MQTT50])
       | version <- [minBound .. maxBound]
       ]
  where
    identifierRejected :: ConnAck
    identifierRejected = ConnAck False (ConnAckV311 ReturnIdentifierRejected) def

    redirect :: ReasonCode -> Text.Text -> ConnAck
    redirect code reference = ConnAck False (ConnAckV50 code) def {ConnAck.propServerReference = reference}

    answer :: AuthHandler
    answer _ = pure (authOf 0x18 "x")

-- | A CONNACK that refuses, with any code and, on 5.0, any properties, ends
-- the connect with 'ClosedRefused' and that CONNACK, so its Server Reference
-- reaches the caller; only the CONNECT was sent, and the transport is closed.
prop_connAckRefused :: Property
prop_connAckRefused = withTests 100 $ property do
  spec "v3 §3.2.2.3, MQTT-3.2.2-6, v5 §3.2.2.3.16, v5 §4.11"
  version <- forAll genVersion
  connAck <- forAll (genRefusal version)
  cover 30 "MQTT 3.1.1" (version == MQTT311)
  cover 30 "MQTT 5.0" (version == MQTT50)
  cover 5 "a reserved 3.1.1 return code" (connAckResult connAck > ConnAckV311 ReturnNotAuthorized && version == MQTT311)
  cover 5 "a redirection" (connAckResult connAck `elem` [ConnAckV50 ReasonUseAnotherServer, ConnAckV50 ReasonServerMoved])
  cover 15 "a Server Reference" (not (Text.null (ConnAck.propServerReference (connAckProperties connAck))))
  observed <- evalIO (runClient version (answering connAck) (options version) (const (pure ())))
  observedResult observed === Failed (Refused connAck)
  observedClosed observed === True
  wire (observedSent observed) === [cleanConnect]
  serverReference (ClosedRefused connAck) === nonEmpty (ConnAck.propServerReference (connAckProperties connAck))
  where
    genRefusal :: ProtocolVersion -> Gen ConnAck
    -- A refusal has Session Present 0 [MQTT-3.2.2-4] [MQTT-3.2.2-6].
    genRefusal MQTT311 =
      ConnAck
        <$> pure False
        <*> (ConnAckV311 . ConnectReturnCode <$> Gen.frequency [(3, Gen.word8 (Range.constant 0x01 0x05)), (1, Gen.word8 (Range.constant 0x06 0xFF))])
        <*> pure def
    genRefusal MQTT50 =
      ConnAck
        <$> pure False
        <*> (ConnAckV50 . ReasonCode <$> Gen.frequency [(3, Gen.word8 (Range.constant 0x80 0xFF)), (1, Gen.element [0x9C, 0x9D])])
        <*> genConnAckProperties

    nonEmpty :: Text.Text -> Maybe Text.Text
    nonEmpty t = if Text.null t then Nothing else Just t

-- | A transport already at end of stream fails each of 1,000 connects with
-- 'ClosedTransport', never at the connect timeout of 1 s: the CONNECT is
-- queued before the reader starts, so the end of stream cannot reach the
-- engine first and be dropped.
prop_endOfStreamConnect :: Property
prop_endOfStreamConnect = property do
  results <- evalIO (timeout 10000000 (replicateM 1000 (resultOf . Just <$> connect (options MQTT311 ended) {optionsConnectTimeout = Just 1})))
  fmap (filter (/= Failed TransportFailed)) results === Just []
  where
    ended :: Transport
    ended = Transport {transportSend = \_ -> pure (), transportRecv = \_ -> pure ByteString.empty, transportClose = pure ()}

-- | A connect timeout of 0 means the default of 30 s, as for the ping
-- timeout, so a server that answers connects.
prop_connectTimeoutZero :: Property
prop_connectTimeoutZero = property do
  observed <- evalIO (runClient MQTT311 (resuming MQTT311 False def) (\t -> (options MQTT311 t) {optionsConnectTimeout = Just 0}) (const (pure ())))
  observedResult observed === Connected (accepting MQTT311 False def)

-- | A connect to a silent server, interrupted after 100 ms, has closed its
-- transport by the time the interruption returns.
prop_interruptedConnect :: Property
prop_interruptedConnect = property do
  (result, closed) <- evalIO do
    (transport, fake) <- fakeTransport MQTT311 silent
    result <- timeout 100000 (connect (options MQTT311 transport))
    (resultOf result,) <$> transportClosed fake
  result === NoResult
  closed === True

-- | On 5.0 an empty ClientId with a clean session is sent as it is, and the
-- CONNACK 'connect' returns carries the identifier the server assigned and
-- its Response Information.
prop_assignedClientIdReturned :: Property
prop_assignedClientIdReturned = property do
  spec "MQTT-3.1.3-6, MQTT-3.2.2-16, v5 §3.2.2.3.7, v5 §3.2.2.3.15"
  observed <- evalIO (runClient MQTT50 (resuming MQTT50 False assigned) (\t -> (options MQTT50 t) {optionsClientId = ClientId ""}) (const (pure ())))
  observedResult observed === Connected (accepting MQTT50 False assigned)
  [connectClientId c | ConnectPacket c <- observedSent observed] === [ClientId ""]
  where
    assigned :: ConnAck.ConnAckProperties
    assigned = def {ConnAck.propAssignedClientIdentifier = "auto-1", ConnAck.propResponseInformation = "reply/"}

-- | Request Response Information in the options goes out in the CONNECT.
prop_requestResponseInfo :: Property
prop_requestResponseInfo = property do
  spec "v5 §3.1.2.11.6"
  observed <- evalIO (runClient MQTT50 (resuming MQTT50 False def) requesting (const (pure ())))
  observedResult observed === Connected (accepting MQTT50 False def)
  [Connect.propRequestResponseInformation (connectProperties c) | ConnectPacket c <- observedSent observed] === [True]
  where
    requesting :: Transport -> ConnectOptions
    requesting t = (options MQTT50 t) {optionsProperties = def {Connect.propRequestResponseInformation = True}}

-- Auth ------------------------------------------------------------------------

-- | A handler that records each challenge and answers with method @M@ and
-- this data.
recording :: ByteString -> IO (AuthHandler, IORef [Auth])
recording reply = do
  seen <- newIORef []
  pure (\challenge -> atomicModifyIORef' seen (\cs -> (challenge : cs, ())) >> pure (authOf 0x18 reply), seen)

-- | The server challenges the CONNECT: the handler gets its AUTH, its answer
-- goes out as AUTH 0x18 with method @M@, and the CONNACK with the method
-- connects.
prop_authExchange :: Property
prop_authExchange = property do
  spec "MQTT-4.12.0-3, MQTT-4.12.0-5, v5 §4.12"
  (observed, challenges) <- evalIO do
    (handler, seen) <- recording "client-final"
    observed <- runClient MQTT50 (authServer True) (authOptions (Just handler)) (const (pure ()))
    (observed,) <$> readIORef seen
  observedResult observed === Connected (accepting MQTT50 False def {ConnAck.propAuthentication = def {propAuthenticationMethod = "M"}})
  challenges === [authOf 0x18 "server-first"]
  [a | AuthPacket a <- observedSent observed] === [authOf 0x18 "client-final"]
  wire (observedSent observed) === [cleanConnect, renderPacket (AuthPacket (authOf 0x18 "client-final")), disconnectOf ReasonNormalDisconnection]

-- | A handler that never returns: the connect timeout closes the connection,
-- and the handler's thread is killed with it.
prop_authHandlerKilled :: Property
prop_authHandlerKilled = property do
  (observed, stopped) <- evalIO do
    (transport, fake) <- fakeTransport MQTT50 (authServer True)
    killed <- newEmptyMVar
    let handler :: AuthHandler
        handler _ = (threadDelay 60000000 >> pure (authOf 0x18 "late")) `onException` tryPutMVar killed ()
    observed <- observe fake (authOptions (Just handler) transport) {optionsConnectTimeout = Just 0.2} (const (pure ()))
    (observed,) <$> within (readMVar killed)
  observedResult observed === TimedOut
  observedClosed observed === True
  stopped === Just ()

-- | 'reauthenticate' sends AUTH 0x19 with method @M@ and the caller's data,
-- whatever method the caller gave; the server's 0x18 goes to the handler,
-- whose answer goes out as 0x18; the server's 0x00 is the result, and the
-- connection stays open.
prop_reauthRoundTrip :: Property
prop_reauthRoundTrip = property do
  spec "MQTT-4.12.1-1, v5 §4.12.1"
  (observed, challenges) <- evalIO do
    (handler, seen) <- recording "reauth-answer"
    observed <- runClient MQTT50 (authServer False) (authOptions (Just handler)) \client -> within (reauthenticate client start)
    (observed,) <$> readIORef seen
  observedValue observed === Just (Just (Right (authOf 0x00 "reauth-done")))
  observedReason observed === Nothing
  challenges === [authOf 0x18 "reauth-challenge"]
  [a | AuthPacket a <- observedSent observed] === [authOf 0x19 "first", authOf 0x18 "reauth-answer"]
  where
    start :: Auth
    start = Auth (ReasonCode 0) def {Auth.propAuthentication = Authentication {propAuthenticationData = "first", propAuthenticationMethod = "other"}}

-- | A handler that throws during a re-authentication, synchronously or not:
-- the client sends DISCONNECT 0x80 and closes with 'ClosedAuthFailed', and the
-- request fails with 'NotConnected'.
prop_reauthHandlerThrows :: Property
prop_reauthHandlerThrows = property do
  spec "MQTT-4.12.1-2"
  forM_ [("userError", toException (userError "expired")), ("ThreadKilled", toException ThreadKilled)] \(name, err) -> do
    annotate name
    observed <- evalIO (runClient MQTT50 (authServer False) (authOptions (Just (const (throwIO err)))) reauthenticating)
    observedValue observed === Just (Just (Left NotConnected))
    observedReason observed === Just AuthFailed
    [disconnectReason d | DisconnectPacket d <- observedSent observed] === [ReasonCode 0x80]
  where
    reauthenticating :: Client -> IO (Maybe (Either LocalError Auth))
    reauthenticating client = do
      result <- within (reauthenticate client (authOf 0x19 "first"))
      result <$ waitFinished client

-- Publish ---------------------------------------------------------------------

-- | A publish whose payload throws when evaluated throws to its caller; the
-- connection stays open, and the next publish is sent.
prop_lazyPublishThrows :: Property
prop_lazyPublishThrows = property do
  observed <- evalIO (runClient MQTT311 (resuming MQTT311 False def) (options MQTT311) publishing)
  fmap fst (observedValue observed) === Just (Just (Left (userError "no payload")))
  fmap snd (observedValue observed) === Just (Just (Right Sent))
  observedReason observed === Nothing
  where
    publishing :: Client -> IO (Maybe (Either IOException (Either LocalError PublishResult)), Maybe (Either LocalError PublishResult))
    publishing client = do
      thrown <- within (try (publish client (message "t" "x" AtMostOnce False) {messagePayload = Payload (throw (userError "no payload"))}))
      (thrown,) <$> within (publish client (message "t" "y" AtMostOnce False))

-- | A publish of a payload marked as UTF-8 that is not UTF-8 is refused; the
-- connection stays open, and the next publish is sent.
prop_invalidPayloadRefused :: Property
prop_invalidPayloadRefused = property do
  spec "v5 §3.3.2.3.2"
  observed <- evalIO (runClient MQTT50 (resuming MQTT50 False def) (options MQTT50) publishing)
  fmap fst (observedValue observed) === Just (Just (Left (InvalidRequest (PayloadNotUtf8 "Payload"))))
  fmap snd (observedValue observed) === Just (Just (Right Sent))
  observedReason observed === Nothing
  where
    publishing :: Client -> IO (Maybe (Either LocalError PublishResult), Maybe (Either LocalError PublishResult))
    publishing client = do
      refused <- within (publish client (marked (message "t" (ByteString.pack [0x61, 0xFF]) AtMostOnce False)))
      (refused,) <$> within (publish client (marked (message "t" "y" AtMostOnce False)))

    marked :: Message Topic Publish.PublishProperties -> Message Topic Publish.PublishProperties
    marked m = m {messageProperties = (messageProperties m) {Publish.propPayloadFormatIndicator = True}}

-- | What 'prop_receiveMaximumOnWire' saw.
data OnWire = OnWire
  { onWireRequested :: Bool,
    onWireTwo       :: Bool,
    onWireHeld      :: [Payload],
    onWireThree     :: Bool,
    onWireSent      :: [Payload],
    onWireResults   :: [Maybe (Either LocalError PublishResult)]
  }
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | With the server's Receive Maximum 2 and no acknowledgement yet, of three
-- QoS 1 publishes two PUBLISHes go out and the third waits. One PUBACK lets
-- the third go out, and two more complete all three.
prop_receiveMaximumOnWire :: Property
prop_receiveMaximumOnWire = property do
  spec "MQTT-4.9.0-2, v5 §4.9"
  w <- evalIO do
    (transport, fake) <- fakeTransport MQTT50 (resuming MQTT50 False def {ConnAck.propReceiveMaximum = ReceiveMaximum 2})
    client <- connectOrFail (guarded (options MQTT50 transport))
    -- One at a time, so that the engine sees them in order.
    outcomes <- forM (zip [1 ..] ["one", "two", "three"]) \(n, body) -> do
      outcome <- forkPublish client (message "t" body AtLeastOnce False)
      outcome <$ waitPending client n
    requested <- waitPending client 3
    two <- waitSent fake ((>= 2) . length . publishes)
    -- Time for a third PUBLISH, if it would go out.
    threadDelay 200000
    held <- publishes <$> sentPackets fake
    fakeInject fake (PubAckPacket (ackOf 1 0))
    three <- waitSent fake ((>= 3) . length . publishes)
    thirdId <- (\ps -> [n | (Just (PacketId n), _, _, _) <- take 1 (drop 2 (publishes ps))]) <$> sentPackets fake
    mapM_ (fakeInject fake . PubAckPacket . (`ackOf` 0)) (2 : thirdId)
    results <- mapM (within . readMVar) outcomes
    sentAll <- publishes <$> sentPackets fake
    void (within (disconnect client))
    pure (OnWire requested two (map payloadOf held) three (map payloadOf sentAll) results)
  onWireRequested w === True
  onWireTwo w === True
  onWireHeld w === [Payload "one", Payload "two"]
  onWireThree w === True
  onWireSent w === [Payload "one", Payload "two", Payload "three"]
  onWireResults w === replicate 3 (Just (Right (Acknowledged ReasonSuccess)))

payloadOf :: (Maybe PacketId, Bool, QoS, Payload) -> Payload
payloadOf (_, _, _, payload) = payload

-- Close -----------------------------------------------------------------------

-- | A server close: its DISCONNECT, and whether it answers the client's
-- PUBLISH or comes right after the CONNACK.
data ServerClose = ServerClose
  { serverCloseName       :: String,
    serverCloseDisconnect :: Disconnect,
    serverCloseOnPublish  :: Bool,
    serverCloseReference  :: Maybe Text.Text
  }
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | The server's DISCONNECT, right after the CONNACK or in answer to a
-- PUBLISH, closes the connection: 'connect' still returns the handle,
-- 'closeReason' gives the DISCONNECT, properties included, 'serverReference'
-- reads its Server Reference, and nothing is sent back.
prop_serverCloses :: Property
prop_serverCloses = property do
  spec "MQTT-3.14.4-1, v5 §3.1.4, v5 §4.11"
  forM_ rows \row -> do
    annotate (serverCloseName row)
    observed <- evalIO (closing row)
    observedResult observed === Connected (accepting MQTT50 False def)
    observedReason observed === Just (ByServer (serverCloseDisconnect row))
    serverReference (ClosedByServer (serverCloseDisconnect row)) === serverCloseReference row
    wire (observedSent observed) === cleanConnect : [renderPacket (PublishPacket (Publish False Nothing (named outgoing))) | serverCloseOnPublish row]
    observedClosed observed === True
  where
    rows :: [ServerClose]
    rows =
      [ ServerClose "disconnectAfterConnack" (moved Nothing) False (Just "other:1883"),
        ServerClose "redirectedMidSession" (moved (Just "moved")) True (Just "other:1883"),
        ServerClose "sessionTakenOver" (Disconnect ReasonSessionTakenOver def {Disconnect.propReasonString = ReasonString (Just "taken over")}) True Nothing
      ]

    moved :: Maybe Text.Text -> Disconnect
    moved reason = Disconnect ReasonServerMoved def {Disconnect.propServerReference = "other:1883", Disconnect.propReasonString = ReasonString reason}

    outgoing :: Message Topic Publish.PublishProperties
    outgoing = message "t" "x" AtMostOnce False

    closing :: ServerClose -> IO (Observed Bool)
    closing row
      | serverCloseOnPublish row =
          runClient MQTT50 (onPublish [DisconnectPacket (serverCloseDisconnect row)] (resuming MQTT50 False def)) (options MQTT50) \client ->
            publish client outgoing >> waitFinished client
      | otherwise =
          runClient MQTT50 afterConnAck (options MQTT50) waitFinished
      where
        afterConnAck :: Script
        afterConnAck (ConnectPacket _) = [ConnAckPacket (accepting MQTT50 False def), DisconnectPacket (serverCloseDisconnect row)]
        afterConnAck _ = []

-- | Any DISCONNECT from the server on an open 5.0 connection, whatever its
-- reason and properties, is what 'closeReason' gives, and nothing is sent
-- back.
prop_serverDisconnectReason :: Property
prop_serverDisconnectReason = withTests 100 $ property do
  spec "MQTT-3.14.4-1, v5 §4.11"
  disconnecting <- forAll (Disconnect <$> Gen.frequency [(1, ReasonCode <$> Gen.element [0x00, 0x8E, 0x9C, 0x9D]), (2, genReasonCode)] <*> genDisconnectProperties)
  cover 10 "Session taken over or a redirection" (disconnectReason disconnecting `elem` [ReasonSessionTakenOver, ReasonUseAnotherServer, ReasonServerMoved])
  cover 20 "a Server Reference" (not (Text.null (Disconnect.propServerReference (disconnectProperties disconnecting))))
  cover 20 "a Reason String" (isJust (getReasonString (Disconnect.propReasonString (disconnectProperties disconnecting))))
  observed <- evalIO do
    (transport, fake) <- fakeTransport MQTT50 (resuming MQTT50 False def)
    observe fake (options MQTT50 transport) \client -> fakeInject fake (DisconnectPacket disconnecting) >> waitFinished client
  observedValue observed === Just True
  observedReason observed === Just (ByServer disconnecting)
  wire (observedSent observed) === [cleanConnect]
  observedClosed observed === True

-- | The CONNACK, a QoS 1 PUBLISH and a DISCONNECT arrive in one read, so the
-- connection has closed before 'connect' can return. It returns the handle
-- all the same: 'receive' gives the message and then reports the close.
prop_acceptedThenClosed :: Property
prop_acceptedThenClosed = property do
  (result, received) <- evalIO do
    transport <- streamTransport [foldMap (fromRight ByteString.empty . encodePacket MQTT50) [ConnAckPacket (accepting MQTT50 False def), serverPublish False 1 AtLeastOnce "m1", DisconnectPacket closing]]
    whileConnected (guarded (options MQTT50 transport)) (replicateM 2 . receiveNext)
  result === Connected (accepting MQTT50 False def)
  fmap (map (fmap (fmap messagePayload))) received === Just [Just (Right (Payload "m1")), Just (Left (ByServer closing))]
  where
    closing :: Disconnect
    closing = Disconnect ReasonNormalDisconnection def

-- | What 'prop_disconnectWithReason' saw.
data Disconnecting = Disconnecting
  { refusedReason      :: Maybe (Either LocalError ()),
    afterRefusedReason :: Maybe CloseReason,
    refusedExpiry      :: Maybe (Either LocalError ()),
    afterRefusedExpiry :: Maybe CloseReason,
    accepted           :: Maybe (Either LocalError ()),
    afterAccepted      :: Maybe CloseReason
  }
  deriving stock (Generic)
  deriving anyclass (NFData)

-- | 'disconnectWith' sends the DISCONNECT it is given. Reason 0x87, which
-- only a server may send, is refused, nothing is sent and the connection
-- stays open; so is a Session Expiry Interval of 60 after a CONNECT with 0.
-- Reason 0x04 with a Session Expiry Interval of 0 then goes out as given, and
-- the connection closes.
prop_disconnectWithReason :: Property
prop_disconnectWithReason = property do
  spec "MQTT-3.14.2-1, v5 §3.14.2.2.2"
  observed <- evalIO (runClient MQTT50 (resuming MQTT50 False def) (options MQTT50) disconnecting)
  fmap refusedReason (observedValue observed) === Just (Just (Left (InvalidDisconnectReason (ReasonCode 0x87))))
  fmap afterRefusedReason (observedValue observed) === Just Nothing
  fmap refusedExpiry (observedValue observed) === Just (Just (Left SessionExpiryNotAllowed))
  fmap afterRefusedExpiry (observedValue observed) === Just Nothing
  fmap accepted (observedValue observed) === Just (Just (Right ()))
  fmap afterAccepted (observedValue observed) === Just (Just ClosedByUser)
  [d | DisconnectPacket d <- observedSent observed] === [Disconnect ReasonDisconnectWithWill (expiry 0)]
  where
    disconnecting :: Client -> IO Disconnecting
    disconnecting client =
      Disconnecting
        <$> within (disconnectWith client (Disconnect (ReasonCode 0x87) def))
        <*> closeReason client
        <*> within (disconnectWith client (Disconnect (ReasonCode 0x00) (expiry 60)))
        <*> closeReason client
        <*> within (disconnectWith client (Disconnect ReasonDisconnectWithWill (expiry 0)))
        <*> closeReason client

    expiry :: Word32 -> Disconnect.DisconnectProperties
    expiry seconds = def {Disconnect.propSessionExpiryInterval = Just (SessionExpiryInterval seconds)}

-- Reconnect -------------------------------------------------------------------

-- | A reconnect that is refused: what happens to the old connection first,
-- the new options, and what must come of it.
data Refusal = Refusal
  { refusalName    :: String,
    refusalEnd     :: Client -> IO (),
    refusalVersion :: ProtocolVersion,
    refusalOptions :: Transport -> ConnectOptions,
    refusalError   :: Result,
    -- | Whether the old connection is still open after the refusal.
    refusalOldOpen :: Bool,
    -- | The result of a reconnect with the old connection's options after.
    refusalRetry   :: Result
  }
  deriving stock (Generic)
  deriving anyclass (NFData)

-- | What a refused reconnect saw.
data RefusedReconnect = RefusedReconnect
  { refusedObserved  :: Observed (),
    refusedOldOpen   :: Bool,
    refusedOldClosed :: Bool,
    refusedRetry     :: Result
  }
  deriving stock (Generic)
  deriving anyclass (NFData)

-- | A reconnect is refused, with nothing sent and the new transport closed,
-- while the old connection is open, after its engine thread died, for
-- another protocol version and for another ClientId. The refusal leaves the
-- old client as it was: a reconnect with its own options is refused the same
-- way while it is open or has no engine, and otherwise resumes its session.
prop_reconnectRefusals :: Property
prop_reconnectRefusals = property do
  spec "MQTT-3.1.3-2, v5 §3.1.3.1"
  forM_ refusals \row -> do
    annotate (refusalName row)
    r <- evalIO (refusing row)
    observedResult (refusedObserved r) === refusalError row
    wire (observedSent (refusedObserved r)) === []
    observedClosed (refusedObserved r) === True
    refusedOldOpen r === refusalOldOpen row
    refusedOldClosed r === not (refusalOldOpen row)
    refusedRetry r === refusalRetry row
  where
    refusals :: [Refusal]
    refusals =
      [ Refusal "reconnectWhileOpen" (const (pure ())) MQTT311 (persistentOptions MQTT311) (Local AlreadyConnected) True (Local AlreadyConnected),
        Refusal "reconnectAfterDeath" killEngine MQTT311 (persistentOptions MQTT311) (Declined ConnectStateUnavailable) False (Declined ConnectStateUnavailable),
        Refusal "reconnectVersionChanged" disconnect MQTT50 (persistentOptions MQTT50) (Declined ConnectVersionChanged) False (Connected resumed),
        Refusal
          "reconnectClientIdChanged"
          disconnect
          MQTT311
          (\t -> (persistentOptions MQTT311 t) {optionsClientId = ClientId "other"})
          (Declined ConnectClientIdChanged)
          False
          (Connected resumed)
      ]

    resumed :: ConnAck
    resumed = accepting MQTT311 True def

    -- An input that throws 'ThreadKilled' when the engine reads it.
    killEngine :: Client -> IO ()
    killEngine old = do
      atomically (writeTQueue (clientEvents old) (throw ThreadKilled))
      void (waitFinished old)

    refusing :: Refusal -> IO RefusedReconnect
    refusing row = do
      (oldTransport, oldFake) <- fakeTransport MQTT311 (resuming MQTT311 False def)
      old <- connectOrFail (guarded (persistentOptions MQTT311 oldTransport))
      refusalEnd row old
      (transport, fake) <- fakeTransport (refusalVersion row) (resuming (refusalVersion row) True def)
      observed <- observeWith fake (guardedReconnect old (refusalOptions row transport)) (const (pure ()))
      oldOpen <- isNothing <$> closeReason old
      oldClosed <- transportClosed oldFake
      (retryTransport, _) <- fakeTransport MQTT311 (resuming MQTT311 True def)
      (retried, _) <- whileConnected (guardedReconnect old (persistentOptions MQTT311 retryTransport)) (const (pure ()))
      void (within (disconnect old))
      pure (RefusedReconnect observed oldOpen oldClosed retried)

-- | A 5.0 connect with no ClientId is given @X@ by the server. A reconnect
-- with no ClientId sends @X@, so the server resumes that session.
prop_reconnectAssignedClientId :: Property
prop_reconnectAssignedClientId = property do
  spec "MQTT-3.1.3-2"
  observed <- evalIO do
    (firstTransport, _) <- fakeTransport MQTT50 (resuming MQTT50 False def {ConnAck.propAssignedClientIdentifier = "X"})
    old <- connectOrFail (guarded (anonymous firstTransport))
    disconnect old
    (transport, fake) <- fakeTransport MQTT50 (resuming MQTT50 True def)
    observeWith fake (guardedReconnect old (anonymous transport)) (const (pure ()))
  observedResult observed === Connected (accepting MQTT50 True def)
  [connectClientId c | ConnectPacket c <- observedSent observed] === [ClientId "X"]
  where
    anonymous :: Transport -> ConnectOptions
    anonymous t = (persistentOptions MQTT50 t) {optionsClientId = ClientId ""}

-- | A persistent client whose QoS 1 and QoS 2 publishes are sent and not
-- acknowledged when it disconnects. Returns the client, the publishes'
-- outcomes and what the old connection sent.
twoInFlight :: ProtocolVersion -> IO (Client, [Maybe (Either LocalError PublishResult)], [Packet])
twoInFlight version = do
  (transport, fake) <- fakeTransport version (resuming version False def)
  old <- connectOrFail (guarded (persistentOptions version transport))
  first <- forkPublish old (message "t" "one" AtLeastOnce False)
  _ <- waitPending old 1
  second <- forkPublish old (message "t" "two" ExactlyOnce False)
  _ <- waitPending old 2
  disconnect old
  outcomes <- mapM (within . readMVar) [first, second]
  (old,outcomes,) <$> sentPackets fake

-- | What a reconnect after 'twoInFlight' saw.
data Resent = Resent
  { resentOutcomes :: [Maybe (Either LocalError PublishResult)],
    resentOld      :: [Packet],
    resentNew      :: Observed (Maybe (Either LocalError PublishResult))
  }
  deriving stock (Generic)
  deriving anyclass (NFData)

-- | Reconnect after 'twoInFlight' to a server running the script, and
-- publish a third message.
resend :: ProtocolVersion -> Script -> IO Resent
resend version script = do
  (old, outcomes, oldSent) <- twoInFlight version
  (transport, fake) <- fakeTransport version script
  observed <- observeWith fake (guardedReconnect old (persistentOptions version transport)) \new ->
    within (publish new (message "t" "three" AtLeastOnce False))
  pure (Resent outcomes oldSent observed)

-- | The publishes of a connection closed under them fail with
-- 'NotConnected', but the messages stay in the session: on Session Present 1
-- they are resent with DUP and their identifiers, before a new publish, and
-- the PUBREC is answered with PUBREL.
prop_reconnectResend :: Property
prop_reconnectResend = property do
  spec "MQTT-4.4.0-1, MQTT-3.3.1-1, MQTT-3.1.2-4, MQTT-3.2.2-2, MQTT-3.2.2-3"
  forM_ [minBound .. maxBound] \version -> do
    annotate (show version)
    r <- evalIO (resend version acking)
    resentOutcomes r === [Just (Left NotConnected), Just (Left NotConnected)]
    publishes (resentOld r) === [(pid 1, False, AtLeastOnce, Payload "one"), (pid 2, False, ExactlyOnce, Payload "two")]
    [connectCleanStart c | ConnectPacket c <- observedSent (resentNew r)] === [False]
    take 2 (publishes (observedSent (resentNew r))) === [(pid 1, True, AtLeastOnce, Payload "one"), (pid 2, True, ExactlyOnce, Payload "two")]
    -- The new message's identifier depends on whether the PUBACK for the
    -- resent message has arrived, so only its DUP and QoS are fixed.
    [(dup, qos) | (_, dup, qos, Payload "three") <- publishes (observedSent (resentNew r))] === [(False, AtLeastOnce)]
    [ackPacketId a | PubRelPacket a <- observedSent (resentNew r)] === [PacketId 2]
    observedValue (resentNew r) === Just (Just (Right (Acknowledged ReasonSuccess)))
  where
    acking :: Script
    acking packet =
      case packet of
        ConnectPacket c -> resuming (connectVersion c) True def packet
        PublishPacket Publish {publishPacketId = Just (PacketId n), publishMessage = m}
          | messageQoS m == ExactlyOnce -> [PubRecPacket (ackOf n 0)]
          | otherwise -> [PubAckPacket (ackOf n 0)]
        PubRelPacket a -> [PubCompPacket a]
        _ -> []

-- | As 'prop_reconnectResend', but the server answers Session Present 0: the
-- session is discarded, so nothing is resent and a new publish takes
-- identifier 1.
prop_reconnectDiscarded :: Property
prop_reconnectDiscarded = property do
  spec "MQTT-3.2.2-5"
  forM_ [minBound .. maxBound] \version -> do
    annotate (show version)
    r <- evalIO (resend version acking)
    resentOutcomes r === [Just (Left NotConnected), Just (Left NotConnected)]
    publishes (observedSent (resentNew r)) === [(pid 1, False, AtLeastOnce, Payload "three")]
    [a | PubRelPacket a <- observedSent (resentNew r)] === []
    observedValue (resentNew r) === Just (Just (Right (Acknowledged ReasonSuccess)))
  where
    acking :: Script
    acking packet =
      case packet of
        ConnectPacket c -> resuming (connectVersion c) False def packet
        PublishPacket Publish {publishPacketId = Just (PacketId n)} -> [PubAckPacket (ackOf n 0)]
        _ -> []

pid :: Word16 -> Maybe PacketId
pid = Just . PacketId

-- | A persistent session closed by 'disconnect' is resumed by 'reconnect'
-- in the same process: Session Present 1 is accepted, and the connection
-- stays open.
prop_reconnectSessionPresent :: Property
prop_reconnectSessionPresent = property do
  spec "MQTT-3.2.2-4, v3 §3.2.2.2"
  forM_ [minBound .. maxBound] \version -> do
    annotate (show version)
    observed <- evalIO do
      (oldTransport, _) <- fakeTransport version (resuming version False def)
      old <- connectOrFail (guarded (persistentOptions version oldTransport))
      disconnect old
      (transport, fake) <- fakeTransport version (resuming version True def)
      observeWith fake (guardedReconnect old (persistentOptions version transport)) (const (pure ()))
    observedResult observed === Connected (accepting version True def)
    observedReason observed === Nothing

-- | The first connection has Receive Maximum 1 and Topic Alias Maximum 5: a
-- QoS 1 publish on @a@ defines alias 1 and takes the whole quota. After a
-- Session Present 1 reconnect with Receive Maximum 2, the resend defines
-- alias 1 again with the full topic, since the alias table starts empty on
-- each connection, and a second publish goes out at once with the alias
-- alone, since the quota starts again from the new Receive Maximum.
prop_reconnectQuotaAliases :: Property
prop_reconnectQuotaAliases = property do
  spec "MQTT-4.9.0-1, MQTT-3.3.2-7"
  (outcomes, oldSent, sentNew) <- evalIO do
    (oldTransport, oldFake) <- fakeTransport MQTT50 (resuming MQTT50 False (limits 1))
    old <- connectOrFail (guarded (persistentOptions MQTT50 oldTransport))
    first <- forkPublish old (message "a" "one" AtLeastOnce False)
    _ <- waitPending old 1
    disconnect old
    (transport, fake) <- fakeTransport MQTT50 (resuming MQTT50 True (limits 2))
    new <- connectOrFail (guardedReconnect old (persistentOptions MQTT50 transport))
    second <- forkPublish new (message "a" "two" AtLeastOnce False)
    _ <- waitPending new 1
    -- 'disconnect' waits until every packet of the steps before it is sent.
    disconnect new
    outcomes <- mapM (within . readMVar) [first, second]
    (outcomes,,) <$> sentPackets oldFake <*> sentPackets fake
  outcomes === [Just (Left NotConnected), Just (Left NotConnected)]
  aliased oldSent === [(pid 1, False, Publish.NamedWithAlias "a" (TopicAlias 1))]
  aliased sentNew === [(pid 1, True, Publish.NamedWithAlias "a" (TopicAlias 1)), (pid 2, False, Publish.AliasOnly (TopicAlias 1))]
  where
    limits :: Word16 -> ConnAck.ConnAckProperties
    limits n = def {ConnAck.propReceiveMaximum = ReceiveMaximum n, ConnAck.propTopicAliasMaximum = TopicAliasMaximum 5}

    aliased :: [Packet] -> [(Maybe PacketId, Bool, Publish.PublishTopic)]
    aliased packets =
      [ (publishPacketId p, publishDup p, messageTopic (publishMessage p))
      | PublishPacket p <- packets
      ]

-- | What 'prop_reconnectNoLoss' saw.
data NoLoss = NoLoss
  { noLossRecorded :: Bool,
    noLossWaiting  :: Bool,
    noLossNew      :: Maybe [Maybe (Either Reason Payload)],
    noLossOld      :: [Maybe (Either Reason Payload)],
    noLossOldSent  :: [Packet],
    noLossNewSent  :: [Packet]
  }
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | No loss and no duplicate of a QoS 2 message across a close and a resumed
-- session. Of two QoS 2 messages the first reached the application and was
-- answered with PUBREC; the second waited inside, unanswered, so the server
-- still owns it. The server resumes the session, resends the second and
-- releases the first. The old handle receives the first message, then the
-- close; the new handle receives the second, once, and what follows.
prop_reconnectNoLoss :: Property
prop_reconnectNoLoss = property do
  spec "MQTT-4.3.3-10, MQTT-4.4.0-1"
  r <- evalIO do
    (old, oldFake, recorded, waiting) <- strandedQoS2 (persistentOptions MQTT311)
    disconnect old
    (transport, fake) <- fakeTransport MQTT311 (resumeStranded [serverPublish False 0 AtMostOnce "after"])
    (_, newMessages) <- whileConnected (guardedReconnect old (persistentOptions MQTT311 transport)) (replicateM 2 . receiveNext)
    oldMessages <- replicateM 2 (receiveNext old)
    NoLoss recorded waiting (payloads <$> newMessages) (payloads oldMessages) <$> sentPackets oldFake <*> sentPackets fake
  noLossRecorded r === True
  noLossWaiting r === True
  [ackPacketId a | PubRecPacket a <- noLossOldSent r] === [PacketId 1]
  noLossNew r === Just [Just (Right (Payload "m2")), Just (Right (Payload "after"))]
  noLossOld r === [Just (Right (Payload "m1")), Just (Left ByUser)]
  [ackPacketId a | PubRecPacket a <- noLossNewSent r] === [PacketId 2]
  [ackPacketId a | PubCompPacket a <- noLossNewSent r] === [PacketId 1, PacketId 2]
  where
    payloads :: [Maybe (Either Reason (Message Topic Publish.PublishProperties))] -> [Maybe (Either Reason Payload)]
    payloads = map (fmap (fmap messagePayload))

-- | The two handles share one request counter: the new client's is the old
-- one's, and it counts on from where the old one stopped.
prop_reconnectRequestIds :: Property
prop_reconnectRequestIds = property do
  (shared, counts) <- evalIO do
    (oldTransport, _) <- fakeTransport MQTT311 (resuming MQTT311 False def)
    old <- connectOrFail (guarded (persistentOptions MQTT311 oldTransport))
    _ <- publish old (message "t" "x" AtMostOnce False)
    disconnect old
    before <- readTVarIO (clientNextRequest old)
    (transport, _) <- fakeTransport MQTT311 (resuming MQTT311 True def)
    new <- connectOrFail (guardedReconnect old (persistentOptions MQTT311 transport))
    afterConnect <- readTVarIO (clientNextRequest new)
    _ <- publish new (message "t" "y" AtMostOnce False)
    afterPublish <- readTVarIO (clientNextRequest old)
    disconnect new
    pure (clientNextRequest new == clientNextRequest old, [before, afterConnect, afterPublish])
  shared === True
  counts === [3, 4, 5]

-- | A persistent client whose QoS 1 publish is sent and not acknowledged
-- when it disconnects, and the publish's outcome.
inFlightThenClosed :: ProtocolVersion -> IO (Client, Maybe (Either LocalError PublishResult))
inFlightThenClosed version = do
  (transport, _) <- fakeTransport version (resuming version False def)
  old <- connectOrFail (guarded (persistentOptions version transport))
  first <- forkPublish old (message "t" "one" AtLeastOnce False)
  _ <- waitPending old 1
  disconnect old
  (old,) <$> within (readMVar first)

-- | Reconnect with Session Present 1 to a server that acknowledges only
-- PUBLISHes sent for the first time, and publish a new QoS 1 message. A
-- resend stays unacknowledged, so its identifier stays in use and the new
-- publish's identifier does not race with it.
resumeAndPublish :: Client -> ProtocolVersion -> IO (Observed (Maybe (Either LocalError PublishResult)))
resumeAndPublish old version = do
  (transport, fake) <- fakeTransport version acking
  observeWith fake (guardedReconnect old (persistentOptions version transport)) \new ->
    within (publish new (message "t" "two" AtLeastOnce False))
  where
    acking :: Script
    acking packet =
      case packet of
        PublishPacket Publish {publishDup = False, publishPacketId = Just (PacketId n)} -> [PubAckPacket (ackOf n 0)]
        _ -> resuming version True def packet

-- | A QoS 1 message is in flight when the connection closes. A reconnect is
-- accepted with Session Present 0, which discards the session, and the
-- server closes at once: the reconnect returns the new handle, which reports
-- the close. A further reconnect from it with Session Present 1 resends
-- nothing, and a new publish takes identifier 1 again.
prop_reconnectClosedAfterDiscard :: Property
prop_reconnectClosedAfterDiscard = property do
  spec "MQTT-3.2.2-5"
  (outcome, finished, reason, final) <- evalIO do
    (old, outcome) <- inFlightThenClosed MQTT50
    (transport, _) <- fakeTransport MQTT50 closing
    new <- connectOrFail (guardedReconnect old (persistentOptions MQTT50 transport))
    finished <- waitFinished new
    reason <- closeReason new
    (outcome,finished,reasonOf <$> reason,) <$> resumeAndPublish new MQTT50
  outcome === Just (Left NotConnected)
  finished === True
  reason === Just (ByServer closingDisconnect)
  observedValue final === Just (Just (Right (Acknowledged ReasonSuccess)))
  publishes (observedSent final) === [(pid 1, False, AtLeastOnce, Payload "two")]
  where
    closingDisconnect :: Disconnect
    closingDisconnect = Disconnect ReasonNormalDisconnection def

    closing :: Script
    closing (ConnectPacket _) = [ConnAckPacket (accepting MQTT50 False def), DisconnectPacket closingDisconnect]
    closing _ = []

-- | A QoS 1 message is in flight when the connection closes. A reconnect
-- refused by CONNACK keeps the session, so a further reconnect with Session
-- Present 1 resends the message with DUP and identifier 1, and a new publish
-- takes identifier 2.
prop_reconnectFailedAfterRefusal :: Property
prop_reconnectFailedAfterRefusal = property do
  spec "MQTT-4.4.0-1"
  (outcome, refused, final) <- evalIO do
    (old, outcome) <- inFlightThenClosed MQTT311
    (transport, fake) <- fakeTransport MQTT311 (answering refusal)
    refused <- observeWith fake (guardedReconnect old (persistentOptions MQTT311 transport)) (const (pure ()))
    (outcome,refused,) <$> resumeAndPublish old MQTT311
  outcome === Just (Left NotConnected)
  observedResult refused === Failed (Refused refusal)
  observedClosed refused === True
  observedValue final === Just (Just (Right (Acknowledged ReasonSuccess)))
  publishes (observedSent final) === [(pid 1, True, AtLeastOnce, Payload "one"), (pid 2, False, AtLeastOnce, Payload "two")]
  where
    refusal :: ConnAck
    refusal = ConnAck False (ConnAckV311 ReturnIdentifierRejected) def

-- | A reconnect times its CONNECT from now, not from the old connection's
-- last tick. With an Authentication Method only the CONNECT goes out before
-- the CONNACK, so a CONNECT timed from 800 ms ago would be closed as silent
-- at the first tick. The CONNACK comes 300 ms late, after at least one tick.
-- Three rounds of disconnect, wait past the Keep Alive and reconnect each
-- connect.
prop_reconnectAfterGap :: Property
prop_reconnectAfterGap = property do
  spec "MQTT-3.1.2-30, MQTT-3.1.2-20"
  rounds <- evalIO do
    (transport, _) <- lateConnAck
    client <- connectOrFail (guarded (gapOptions transport))
    reconnecting (3 :: Int) client
  forM_ (zip [1 :: Int ..] rounds) \(n, (result, open, written)) -> do
    annotate ("round " <> show n)
    result === Connected (accepting MQTT50 False def {ConnAck.propAuthentication = def {propAuthenticationMethod = "M"}})
    open === Just True
    wire written === [cleanConnect, disconnectOf ReasonNormalDisconnection]
  length rounds === 3
  where
    lateConnAck :: IO (Transport, Fake)
    lateConnAck = fakeTransportHooked MQTT50 late (authServer False)

    late :: Packet -> IO ()
    late (ConnectPacket _) = threadDelay 300000
    late _                 = pure ()

    gapOptions :: Transport -> ConnectOptions
    gapOptions transport = (authOptions Nothing transport) {optionsKeepAlive = KeepAlive 1}

    -- Each round gives the reconnect's result, whether the new connection
    -- was open, and what it sent. The rounds stop at the first failure.
    reconnecting :: Int -> Client -> IO [(Result, Maybe Bool, [Packet])]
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
          written <- sentPackets fake
          pure ((resultOf reconnected, Just open, written) : rest)
        _ -> do
          written <- sentPackets fake
          pure [(resultOf reconnected, Nothing, written)]
