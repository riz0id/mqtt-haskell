{-# LANGUAGE OverloadedStrings #-}

-- | Integration tests: the public API ("Network.MQTT") against a real
-- Mosquitto broker, MQTT 3.1.1 and 5.0 (implementation plan §6 Phase 5;
-- plan Step 7). Every common case runs on both versions; the 5.0 group adds
-- the cases for 5.0 features.
--
-- The suite is gated by the environment variable named by 'brokerVariable'.
-- When it is unset, every integration test is left out of the tree, the group
-- name says so, and a notice goes to stderr; nothing is counted as a pass.
module Integration.Suite
  ( tests
  )
where

import Control.Concurrent (forkIO, threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, readMVar, takeMVar)
import Control.Exception
  ( Exception,
    SomeException,
    bracket,
    displayException,
    finally,
    throwIO,
    try
  )
import Control.Monad (forM, forM_, unless, when)
import Data.Attoparsec.ByteString qualified as AP
import Data.Bits (complement, (.&.))
import Data.ByteString (ByteString)
import qualified Data.ByteString as ByteString
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.List (sort)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (maybeToList)
import Data.Text (Text)
import qualified Data.Text as Text
import Data.Word (Word8)
import GHC.Conc (TVar, atomically, newTVarIO, readTVar, readTVarIO, retry, writeTVar)
import System.IO (hPutStrLn, stderr)
import System.Timeout (timeout)
import Test.Tasty (TestName, TestTree, testGroup, withResource)
import Test.Tasty.Providers (IsTest (..), singleTest, testFailed, testPassed)

import Integration.Broker
  ( Broker,
    brokerHost,
    brokerInflight,
    brokerPort,
    brokerTopicAliasMaximum,
    brokerVariable,
    lookupMosquitto,
    startBroker,
    stopBroker
  )
import Network.MQTT
import Network.MQTT.Codec (DecodeResult (..), decodePacket)
import Network.MQTT.Codec.Property
  ( connectFromEntries,
    publishFromEntries,
    subscribeFromEntries,
    unsubscribeFromEntries,
    willFromEntries
  )
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.ConnAck qualified as CA
import Network.MQTT.Packet.Connect qualified as C
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.Packet.Publish qualified as P
import Network.MQTT.Packet.Subscribe qualified as S
import Network.MQTT.Property (integralToSubscriptionIdentifier)

-- CheckFailed -----------------------------------------------------------------

-- | A failed expectation inside an integration test.
newtype CheckFailed = CheckFailed
  { getCheckFailed :: String }
  deriving stock (Show)

instance Exception CheckFailed where
  displayException = getCheckFailed

-- Check -----------------------------------------------------------------------

-- | An integration test: an IO action that throws on failure.
newtype Check = Check
  { getCheck :: IO () }

instance IsTest Check where
  run _ check _ = do
    result <- try (getCheck check)
    pure $ case result of
      Right () -> testPassed ""
      Left (err :: SomeException) -> testFailed (displayException err)
  testOptions = pure []

-- | Fail the current test.
failWith :: String -> IO a
failWith = throwIO . CheckFailed

-- | Fail unless the two values are equal.
expectEq :: (Eq a, Show a) => String -> a -> a -> IO ()
expectEq what expected actual =
  unless (expected == actual) $
    failWith (what ++ ": expected " ++ show expected ++ ", got " ++ show actual)

-- | The integration test tree, or an empty group naming the reason it was
-- skipped.
tests :: IO TestTree
tests = do
  mosquitto <- lookupMosquitto
  case mosquitto of
    Nothing -> do
      hPutStrLn stderr skipped
      pure (testGroup ("Integration (SKIPPED: " ++ skipped ++ ")") [])
    Just path ->
      pure $
        withResource (startBroker path) stopBroker $ \broker ->
          testGroup "Integration (Mosquitto)" [suite broker MQTT311, suite broker MQTT50]
  where
    skipped = brokerVariable ++ " is unset, so every integration test is skipped"

-- | Every case, for one protocol version: the common cases, and on 5.0 the
-- 5.0 cases as well.
suite :: IO Broker -> ProtocolVersion -> TestTree
suite broker version =
  testGroup (show version) $
    common ++ case version of
      MQTT311 -> []
      MQTT50 -> [testGroup "5.0 features" (map (uncurry check) features50)]
  where
    check :: TestName -> (ProtocolVersion -> IO ()) -> TestTree
    check name body = singleTest name (Check (broker >> body version))

    common =
      map
        (uncurry check)
        [ ("connect and disconnect", connectDisconnect),
          ("publish and receive at QoS 0", publishReceive AtMostOnce),
          ("publish and receive at QoS 1", publishReceive AtLeastOnce),
          ("publish and receive at QoS 2", publishReceive ExactlyOnce),
          ("wildcard subscription", wildcard),
          ("unsubscribe stops delivery", unsubscribeStops),
          ("will on abrupt close", willOnAbruptClose),
          ("persistent session is resumed", persistentSession),
          ("a fresh connect refuses the broker's session (v5 [MQTT-3.2.2-4])", freshConnectRefusesSession),
          ("refused connection", refusedConnection),
          ("keep-alive holds an idle connection", keepAlive)
        ]

-- | The 5.0-only cases, each run with 'MQTT50'.
features50 :: [(TestName, ProtocolVersion -> IO ())]
features50 =
  [ ("empty ClientId gets an Assigned Client Identifier (v5 [MQTT-3.1.3-7])", assignedIdentifier),
    ("empty ClientId with Clean Start 0 is accepted (v5 [MQTT-3.1.3-6])", assignedIdentifierPersistent),
    ("CONNACK properties are returned by connect (v5 §3.2.2.3)", connAckProperties50),
    ("Session Expiry: the session survives a reconnect, then expires (v5 §3.1.2.11.2)", sessionExpiry),
    ("Will Delay Interval holds the Will back (v5 §3.1.3.2.2)", willDelay),
    ("shared subscription delivers each message to one member (v5 §4.8.2)", sharedSubscription),
    ("No Local: own publishes are not delivered (v5 [MQTT-3.8.3-3])", noLocal),
    ("Retain As Published keeps the RETAIN flag (v5 §3.8.3.1)", retainAsPublished),
    ("Retain Handling 1 and 2 (v5 §3.8.3.1)", retainHandling),
    ("Subscription Identifier comes back on delivery (v5 [MQTT-3.3.4-3])", subscriptionIdentifier),
    ("Message Expiry removes a retained message (v5 [MQTT-3.3.2-5])", retainedExpiry),
    ("topic alias round trip: the subscriber sees the full topic (v5 §3.3.2.3.4)", topicAliasRoundTrip),
    ("request/response and user properties round trip (v5 §3.3.2.3)", propertiesRoundTrip),
    ("Receive Maximum from max_inflight_messages is respected (v5 [MQTT-4.9.0-2])", receiveMaximum)
  ]

-- Helpers ---------------------------------------------------------------------

fromEntries :: Show e => Either e a -> a
fromEntries = either (error . show) id

noConnect :: ConnectProperties
noConnect = fromEntries (connectFromEntries [])

noWill :: WillProperties
noWill = fromEntries (willFromEntries [])

noPublish :: PublishProperties
noPublish = fromEntries (publishFromEntries [])

noSubscribe :: SubscribeProperties
noSubscribe = fromEntries (subscribeFromEntries [])

noUnsubscribe :: UnsubscribeProperties
noUnsubscribe = fromEntries (unsubscribeFromEntries [])

-- | Options for a test client; tests override fields as needed.
baseOptions :: ProtocolVersion -> Text -> Transport -> ConnectOptions
baseOptions version clientId transport =
  ConnectOptions
    { optionsVersion = version
    , optionsClientId = ClientId clientId
    , optionsKeepAlive = 60
    , optionsSession = CleanSession
    , optionsWill = Nothing
    , optionsUserName = Nothing
    , optionsPassword = Nothing
    , optionsProperties = noConnect
    , optionsDeliveryCapacity = 64
    , optionsPingTimeout = 5000000000
    , optionsConnectTimeout = Just 5000000000
    , optionsPayloadFormatCheck = False
    , optionsAuth = Nothing
    , optionsTransport = transport
    , optionsSessionStore = Nothing
    }

-- | Open a TCP transport to the broker.
openTransport :: IO Transport
openTransport = do
  opened <- tcpTransport brokerHost (show brokerPort)
  either (\err -> failWith ("tcpTransport: " ++ show err)) pure opened

-- | Connect, failing the test on any 'ConnectError'.
open :: ConnectOptions -> IO Client
open options = fst <$> openAck options

-- | Connect, failing the test on any 'ConnectError', and keep the CONNACK.
openAck :: ConnectOptions -> IO (Client, ConnAck)
openAck options = do
  result <- within "connect" (connect options)
  either (\err -> failWith ("connect: " ++ show err)) pure result

-- | Reconnect a closed client in the same process, failing the test on any
-- 'ConnectError', and keep the CONNACK.
reopenAck :: Client -> ConnectOptions -> IO (Client, ConnAck)
reopenAck old options = do
  result <- within "reconnect" (reconnect old options)
  either (\err -> failWith ("reconnect: " ++ show err)) pure result

-- | Run an action with a connected client, and disconnect afterwards.
withClient :: (Transport -> ConnectOptions) -> (Client -> IO a) -> IO a
withClient options =
  bracket
    (openTransport >>= open . options)
    (within "disconnect" . disconnect)

-- | Fail if an action takes more than five seconds.
within :: String -> IO a -> IO a
within what action = do
  result <- timeout 5000000 action
  maybe (failWith (what ++ ": no result within 5 s")) pure result

-- | Wait for the next message, at most five seconds.
receiveNext :: Client -> IO (Message PublishProperties)
receiveNext client = within "receive" (receive client)

-- | A message with no properties and the retain flag clear.
message :: Text -> ByteString -> QoS -> Message PublishProperties
message topic payload qos =
  Message
    { messageTopic = TopicName topic
    , messagePayload = Payload payload
    , messageQoS = qos
    , messageRetain = False
    , messageProperties = noPublish
    }

-- | A plain filter at the given maximum QoS.
subscription :: Text -> QoS -> Subscription
subscription topicFilter qos =
  Subscription
    { subscriptionFilter = PlainFilter (TopicFilter topicFilter)
    , subscriptionOptions =
        SubscribeOptions
          { subOptMaxQoS = qos
          , subOptNoLocal = False
          , subOptRetainAsPublished = False
          , subOptRetainHandling = SendRetainedOnSubscribe
          }
    }

-- | The SUBACK code granting a QoS (v3 §3.9.3; v5 §3.9.3).
granted :: QoS -> ReasonCode
granted qos =
  case qos of
    AtMostOnce -> reasonGrantedQoS0
    AtLeastOnce -> reasonGrantedQoS1
    ExactlyOnce -> reasonGrantedQoS2

-- | Subscribe and check that every filter is granted the QoS asked for.
subscribeAll :: Client -> NonEmpty Subscription -> IO ()
subscribeAll client = subscribeWith client noSubscribe

-- | 'subscribeAll' with SUBSCRIBE properties.
subscribeWith :: Client -> SubscribeProperties -> NonEmpty Subscription -> IO ()
subscribeWith client properties subscriptions = do
  outcome <- within "subscribe" (subscribe client subscriptions properties)
  expectEq
    "SUBACK"
    (SubscribeResult [granted (subOptMaxQoS (subscriptionOptions s)) | s <- toList subscriptions])
    outcome
  where
    toList (x :| xs) = x : xs

-- | Publish and check the outcome expected for the message's QoS.
publishOk :: Client -> Message PublishProperties -> IO ()
publishOk client msg = do
  outcome <- within "publish" (publish client msg)
  case messageQoS msg of
    AtMostOnce -> expectEq "QoS 0 publish" PublishSent outcome
    _ -> expectEq "acknowledged publish" (PublishAcknowledged reasonSuccess) outcome

-- | Check a received message's topic and payload.
expectMessage :: Text -> ByteString -> Message PublishProperties -> IO ()
expectMessage topic payload received = do
  expectEq "topic" (TopicName topic) (messageTopic received)
  expectEq "payload" (Payload payload) (messagePayload received)

-- | A client identifier and topic prefix unique to a test and version.
scoped :: ProtocolVersion -> Text -> Text
scoped version name =
  "mqtt-haskell-it-" <> (if version == MQTT311 then "v311" else "v50") <> "-" <> name

-- | Publish a message that no subscription matches. A QoS 1 or 2 publish is
-- acknowledged with 0x00 on 3.1.1, which has no other code, and with 0x10, No
-- matching subscribers, on 5.0 (v5 §3.4.2.1, §3.5.2.1).
publishUnmatched :: ProtocolVersion -> Client -> Message PublishProperties -> IO ()
publishUnmatched version client msg = do
  outcome <- within "publish" (publish client msg)
  expectEq "publish with no matching subscriber" expected outcome
  where
    expected = case (messageQoS msg, version) of
      (AtMostOnce, _) -> PublishSent
      (_, MQTT311) -> PublishAcknowledged reasonSuccess
      (_, MQTT50) -> PublishAcknowledged reasonNoMatchingSubscribers

-- | Run an action with a connected client and the CONNACK 'connect' returned,
-- and disconnect afterwards.
withConnected :: (Transport -> ConnectOptions) -> ((Client, ConnAck) -> IO a) -> IO a
withConnected options =
  bracket
    (openTransport >>= openAck . options)
    (within "disconnect" . disconnect . fst)

-- | Wrap a transport so that every packet the client writes is decoded and
-- recorded, oldest first.
recordSent :: ProtocolVersion -> Transport -> IO (Transport, TVar [Packet])
recordSent version transport = do
  sent <- newTVarIO []
  let send bytes = do
        atomically (readTVar sent >>= writeTVar sent . (++ packets bytes))
        transportSend transport bytes
  pure (transport {transportSend = send}, sent)
  where
    packets bytes = case decodePacket version bytes of
      Decoded packet rest -> packet : packets rest
      _ -> []

-- | The PUBLISHes among the recorded packets.
sentPublishes :: TVar [Packet] -> IO [Publish]
sentPublishes sent = do
  packets <- readTVarIO sent
  pure [p | PublishPacket p <- packets]

-- | Change a subscription's options.
withOptions :: (SubscribeOptions -> SubscribeOptions) -> Subscription -> Subscription
withOptions change s = s {subscriptionOptions = change (subscriptionOptions s)}

-- | A message with the retain flag set.
retained :: Text -> ByteString -> QoS -> Message PublishProperties
retained topic payload qos = (message topic payload qos) {messageRetain = True}

-- | Remove the retained message on a topic: a retained message with an empty
-- payload (v5 [MQTT-3.3.1-6]; v3 [MQTT-3.3.1-10]).
clearRetained :: Client -> Text -> IO ()
clearRetained client topic = do
  _ <- within "clear retained" (publish client (retained topic "" AtMostOnce))
  pure ()

-- Cases -----------------------------------------------------------------------

-- | Connect, then disconnect. Afterwards a request fails locally with
-- 'NotConnected' (Network.MQTT.Client.disconnect; v3 [MQTT-3.14.4-1]).
connectDisconnect :: ProtocolVersion -> IO ()
connectDisconnect version = do
  client <- openTransport >>= open . baseOptions version (scoped version "connect")
  within "disconnect" (disconnect client)
  outcome <- within "publish after disconnect" (publish client (message (scoped version "connect/t") "x" AtMostOnce))
  expectEq "publish after disconnect" (LocalFailure NotConnected) outcome

-- | Subscribe and publish on the same client at one QoS; the message comes back
-- with the same topic, payload and QoS (v3 §3.3, §4.3; [MQTT-3.8.4-1]: SUBACK
-- answers SUBSCRIBE).
publishReceive :: QoS -> ProtocolVersion -> IO ()
publishReceive qos version =
  withClient (baseOptions version (scoped version ("pub-" <> label))) $ \client -> do
    subscribeAll client (subscription topic qos :| [])
    publishOk client (message topic payload qos)
    received <- receiveNext client
    expectMessage topic payload received
    expectEq "QoS" qos (messageQoS received)
  where
    label = case qos of
      AtMostOnce -> "q0"
      AtLeastOnce -> "q1"
      ExactlyOnce -> "q2"
    topic = scoped version ("pub/" <> label)
    payload = "payload \0\255 " <> ByteString.replicate 300 0x41

-- | A filter with @+@ and @#@: a topic two levels deep where @+@ stands is not
-- delivered, and the parent of @#@ is (v3 [MQTT-4.7.1-2], [MQTT-4.7.1-3],
-- §4.7.1.2). Both are published at QoS 1 from the same client, the
-- non-matching one first, so if it were delivered it would arrive first. On
-- 5.0 the broker also says so: the non-matching one is acknowledged with
-- 0x10, No matching subscribers.
wildcard :: ProtocolVersion -> IO ()
wildcard version =
  withClient (baseOptions version (scoped version "wild")) $ \client -> do
    subscribeAll client (subscription (prefix <> "/+/temp/#") AtLeastOnce :| [])
    publishUnmatched version client (message (prefix <> "/a/b/temp") "no" AtLeastOnce)
    publishOk client (message (prefix <> "/kitchen/temp") "yes" AtLeastOnce)
    received <- receiveNext client
    expectMessage (prefix <> "/kitchen/temp") "yes" received
  where
    prefix = scoped version "wild"

-- | After UNSUBSCRIBE is acknowledged, the server stops delivering to that
-- filter (v3 [MQTT-3.10.4-2]). A second filter stays subscribed and serves as
-- the marker that delivery for the first has been decided. On 5.0 the PUBLISH
-- to the removed filter is acknowledged with 0x10, No matching subscribers.
unsubscribeStops :: ProtocolVersion -> IO ()
unsubscribeStops version =
  withClient (baseOptions version (scoped version "unsub")) $ \client -> do
    subscribeAll client (subscription gone AtLeastOnce :| [subscription kept AtLeastOnce])
    outcome <- within "unsubscribe" (unsubscribe client (PlainFilter (TopicFilter gone) :| []) noUnsubscribe)
    case (version, outcome) of
      (MQTT311, UnsubscribeResult []) -> pure ()
      (MQTT50, UnsubscribeResult [code]) -> expectEq "UNSUBACK" reasonSuccess code
      _ -> failWith ("UNSUBACK: unexpected outcome " ++ show outcome)
    publishUnmatched version client (message gone "no" AtLeastOnce)
    publishOk client (message kept "yes" AtLeastOnce)
    received <- receiveNext client
    expectMessage kept "yes" received
  where
    gone = scoped version "unsub/gone"
    kept = scoped version "unsub/kept"

-- | A client with a Will closes its transport without DISCONNECT; the server
-- publishes the Will to a subscriber (v3 [MQTT-3.1.2-8], §3.1.2.5). The
-- abrupt close uses the public 'clientTransport' field.
willOnAbruptClose :: ProtocolVersion -> IO ()
willOnAbruptClose version =
  withClient (baseOptions version (scoped version "will-sub")) $ \subscriber -> do
    subscribeAll subscriber (subscription topic AtLeastOnce :| [])
    transport <- openTransport
    dying <- open (baseOptions version (scoped version "will-pub") transport) {optionsWill = Just will}
    transportClose (clientTransport dying)
    received <- receiveNext subscriber
    expectMessage topic "gone" received
    within "disconnect after abrupt close" (disconnect dying)
  where
    topic = scoped version "will/t"
    will = (message topic "gone" AtLeastOnce) {messageProperties = noWill}

-- | Connect with 'PersistentSession', subscribe, disconnect, and 'reconnect'
-- the same client in the same process, which keeps its session state. The
-- second CONNACK has Session Present 1 (v3 [MQTT-3.1.2-4], [MQTT-3.2.2-2]),
-- which the client accepts because it holds the session (v5 [MQTT-3.2.2-4]),
-- and the subscription still delivers without a new SUBSCRIBE.
persistentSession :: ProtocolVersion -> IO ()
persistentSession version = do
  first <- connectAck
  withClient' first $ \client ->
    subscribeAll client (subscription topic AtLeastOnce :| [])
  expectEq "Session Present on the first CONNACK" False (connAckSessionPresent (snd first))
  transport <- openTransport
  second <- reopenAck (fst first) (persistentOptions transport)
  withClient' second $ \client -> do
    expectEq "Session Present on the second CONNACK" True (connAckSessionPresent (snd second))
    publishOk client (message topic "resumed" AtLeastOnce)
    received <- receiveNext client
    expectMessage topic "resumed" received
  -- Remove the session from the broker.
  withClient (baseOptions version clientId) (\_ -> pure ())
  where
    clientId = scoped version "persist"
    topic = scoped version "persist/t"

    persistentOptions transport = (baseOptions version clientId transport) {optionsSession = PersistentSession 0xFFFFFFFF}

    connectAck = openTransport >>= openAck . persistentOptions

    withClient' (client, _) body = bracket (pure client) (within "disconnect" . disconnect) (const (body client))

-- | A fresh 'connect' has no session state, so it must not accept a session
-- the broker kept (v5 §3.2.2.2 [MQTT-3.2.2-4]; v3 §3.2.2.2). Connect with
-- 'PersistentSession', subscribe and disconnect; the broker keeps the
-- session. A fresh 'connect' with the same client identifier then gets
-- Session Present 1 and fails with 'ConnectProtocolError' 0x82. Afterwards a
-- connection with 'CleanSession' removes the session from the broker.
freshConnectRefusesSession :: ProtocolVersion -> IO ()
freshConnectRefusesSession version =
  ( do
      first <- openTransport >>= open . persistentOptions
      subscribeAll first (subscription topic AtLeastOnce :| []) `finally` within "disconnect" (disconnect first)
      transport <- openTransport
      result <- within "connect" (connect (persistentOptions transport))
      case result of
        Left (ConnectProtocolError code _) -> expectEq "Protocol Error reason" reasonProtocolError code
        Left err -> failWith ("unexpected connect error: " ++ show err)
        Right (client, _) -> do
          within "disconnect" (disconnect client)
          failWith "connect accepted Session Present 1 with no session state"
  )
    `finally` withClient (baseOptions version clientId) (\_ -> pure ())
  where
    clientId = scoped version "fresh-session"
    topic = scoped version "fresh-session/t"
    persistentOptions transport = (baseOptions version clientId transport) {optionsSession = PersistentSession 0xFFFFFFFF}

-- | On 3.1.1, a zero-byte client identifier with CleanSession 0 is refused by
-- the broker with return code 0x02, Identifier rejected (v3 [MQTT-3.1.3-8]);
-- 'connect' returns 'ConnectRefused'.
--
-- 'connect' itself refuses to send that CONNECT (v3 [MQTT-3.1.3-7]), so the
-- client connects with an empty identifier and CleanSession 1, and the
-- transport clears the CleanSession bit of the CONNECT on its way to the
-- broker. The refusal still comes from the broker.
--
-- 5.0 allows that CONNECT: the server assigns an identifier ([MQTT-3.1.3-6]),
-- which 'assignedIdentifierPersistent' checks. The 5.0 refusal here is for an
-- Authentication Method the broker does not support: CONNACK 0x8C, Bad
-- authentication method (v5 §4.12, §3.2.2.2).
refusedConnection :: ProtocolVersion -> IO ()
refusedConnection version = do
  result <- case version of
    MQTT311 -> do
      transport <- persistentOnTheWire <$> openTransport
      within "connect" (connect (baseOptions version "" transport))
    MQTT50 -> do
      transport <- openTransport
      within "connect" $
        connect
          (baseOptions version (scoped version "refused") transport)
            { optionsProperties = noConnect {C.propAuthenticationMethod = "mqtt-haskell-unsupported"}
            }
  case result of
    Left (ConnectRefused connAck) -> expectEq "connect refusal" expected (connAckResult connAck)
    Left err -> failWith ("unexpected connect error: " ++ show err)
    Right (client, _) -> do
      within "disconnect" (disconnect client)
      failWith "connect succeeded; expected a refusal"
  where
    expected = case version of
      MQTT311 -> ConnAckV311 ReturnIdentifierRejected
      MQTT50 -> ConnAckV50 reasonBadAuthenticationMethod

-- | Wrap a transport so that a CONNECT written in one chunk goes out with its
-- CleanSession (5.0: Clean Start) bit cleared. The Connect Flags byte is at
-- offset 9 when the Remaining Length takes one byte: the fixed header (2),
-- the protocol name "MQTT" (6) and the protocol level (1) come first (v3
-- §3.1.2; v5 §3.1.2).
persistentOnTheWire :: Transport -> Transport
persistentOnTheWire transport = transport {transportSend = transportSend transport . rewrite}
  where
    rewrite bytes = case AP.parseOnly connectFlags bytes of
      Right (before, flags, after) -> before <> ByteString.cons (flags .&. complement 0x02) after
      Left _ -> bytes

-- | Split a CONNECT whose Remaining Length is one byte at its Connect Flags
-- byte: the bytes before the flags, the flags, and the bytes after them.
connectFlags :: AP.Parser (ByteString, Word8, ByteString)
connectFlags = do
  packetType <- AP.word8 0x10
  remaining <- AP.satisfy (< 0x80)
  -- The protocol name "MQTT" with its length (6 bytes), then the protocol level.
  nameAndLevel <- AP.take 7
  flags <- AP.anyWord8
  after <- AP.takeByteString
  pure (ByteString.pack [packetType, remaining] <> nameAndLevel, flags, after)

-- | With a keep-alive of 1 second and 5 seconds without application
-- traffic, the client's PINGREQs keep the connection open (v3
-- [MQTT-3.1.2-23], §3.1.2.10; v5 [MQTT-3.1.2-20]; plan §5.1). A QoS 1 round
-- trip afterwards proves the connection is up, and the packets on the wire
-- show that PINGREQs went out.
--
-- A keep-alive of 1 is the strict case: Mosquitto 2.0 checks keep-alive in
-- whole seconds against @keepalive * 3 / 2@ in integer arithmetic, so it
-- allows one second, not 1.5, and drops a client whose gap between packets
-- is just over 1 s. The client sends PINGREQ one tick before the keep-alive
-- ends ('Network.MQTT.Engine.Config.configPingLead'), so its gaps stay
-- within 1 s.
keepAlive :: ProtocolVersion -> IO ()
keepAlive version = do
  (transport, sent) <- openTransport >>= recordSent version
  bracket
    (open (baseOptions version (scoped version "keepalive") transport) {optionsKeepAlive = 1})
    (within "disconnect" . disconnect)
    $ \client -> do
      subscribeAll client (subscription topic AtLeastOnce :| [])
      threadDelay 5000000
      pings <- length . filter isPingReq <$> readTVarIO sent
      unless (pings >= 1) (failWith "no PINGREQ sent during 5 s idle with keep-alive 1")
      publishOk client (message topic "alive" AtLeastOnce)
      received <- receiveNext client
      expectMessage topic "alive" received
  where
    topic = scoped version "keepalive/t"
    isPingReq PingReqPacket = True
    isPingReq _ = False

-- 5.0 cases -------------------------------------------------------------------

-- | An empty ClientId with a clean session: the broker assigns one and
-- returns it as the Assigned Client Identifier, which the 'ConnAck' that
-- 'connect' returns carries (v5 [MQTT-3.1.3-7], §3.2.2.3.7).
assignedIdentifier :: ProtocolVersion -> IO ()
assignedIdentifier version =
  withConnected (baseOptions version "") $ \(_, connAck) ->
    expectAssigned connAck

-- | Fail unless the CONNACK carries a non-empty Assigned Client Identifier.
expectAssigned :: ConnAck -> IO ()
expectAssigned connAck =
  case CA.propAssignedClientIdentifier (connAckProperties connAck) of
    assigned | not (Text.null assigned) -> pure ()
    other -> failWith ("Assigned Client Identifier: " ++ show other)

-- | Unlike 3.1.1 ('refusedConnection'), 5.0 lets a client send an empty
-- ClientId with Clean Start 0: the server may accept it and must assign an
-- identifier ([MQTT-3.1.3-6], [MQTT-3.1.3-7]). The CONNECT goes out with Clean
-- Start 0 through 'persistentOnTheWire'; the session is new, so Session
-- Present is 0.
assignedIdentifierPersistent :: ProtocolVersion -> IO ()
assignedIdentifierPersistent version = do
  transport <- persistentOnTheWire <$> openTransport
  result <- within "connect" (connect (baseOptions version "" transport))
  case result of
    Left err -> failWith ("connect: " ++ show err)
    Right (client, connAck) -> do
      within "disconnect" (disconnect client)
      expectEq "CONNACK result" (ConnAckV50 reasonSuccess) (connAckResult connAck)
      expectEq "Session Present" False (connAckSessionPresent connAck)
      expectAssigned connAck

-- | The CONNACK properties Mosquitto sends reach the caller through the
-- returned 'ConnAck': Receive Maximum from @max_inflight_messages@ and Topic
-- Alias Maximum from @max_topic_alias@ (v5 §3.2.2.3.3, §3.2.2.3.8).
connAckProperties50 :: ProtocolVersion -> IO ()
connAckProperties50 version =
  withConnected (baseOptions version (scoped version "connack")) $ \(_, connAck) -> do
    let properties = connAckProperties connAck
    expectEq "CONNACK result" (ConnAckV50 reasonSuccess) (connAckResult connAck)
    expectEq "Receive Maximum" (ReceiveMaximum (fromIntegral brokerInflight)) (CA.propReceiveMaximum properties)
    expectEq "Topic Alias Maximum" (fromIntegral brokerTopicAliasMaximum) (CA.propTopicAliasMaximum properties)

-- | 'PersistentSession' 2 sends Session Expiry Interval 2 (v5
-- §3.1.2.11.2). The session survives an immediate 'reconnect' of the same
-- client, which keeps its session state (v5 [MQTT-3.2.2-4]): Session Present
-- 1 and the subscription still delivers. Four seconds after a disconnect it
-- has expired: a fresh connect gets Session Present 0 ([MQTT-3.1.2-23]).
sessionExpiry :: ProtocolVersion -> IO ()
sessionExpiry version = do
  (first, ack1) <- connectExpiring
  subscribeAll first (subscription topic AtLeastOnce :| []) `finally` within "disconnect" (disconnect first)
  expectEq "Session Present on the first CONNACK" False (connAckSessionPresent ack1)
  (second, ack2) <- openTransport >>= reopenAck first . expiringOptions
  ( do
      expectEq "Session Present after an immediate reconnect" True (connAckSessionPresent ack2)
      publishOk second (message topic "resumed" AtLeastOnce)
      receiveNext second >>= expectMessage topic "resumed"
    )
    `finally` within "disconnect" (disconnect second)
  threadDelay 4000000
  (third, ack3) <- connectExpiring
  within "disconnect" (disconnect third)
  expectEq "Session Present after the Session Expiry Interval" False (connAckSessionPresent ack3)
  where
    clientId = scoped version "expiry"
    topic = scoped version "expiry/t"
    expiringOptions transport = (baseOptions version clientId transport) {optionsSession = PersistentSession 2}
    connectExpiring = openTransport >>= openAck . expiringOptions

-- | A Will with Will Delay Interval 3 (v5 §3.1.3.2.2): after an abrupt close
-- the broker holds it back, so nothing arrives within 1.5 s, and then
-- publishes it. The dying client's session lasts 60 s, since
-- the Will is sent when the session ends if that comes first.
willDelay :: ProtocolVersion -> IO ()
willDelay version =
  withClient (baseOptions version (scoped version "willdelay-sub")) $ \subscriber -> do
    subscribeAll subscriber (subscription topic AtLeastOnce :| [])
    transport <- openTransport
    dying <-
      open
        (baseOptions version dyingId transport)
          { optionsWill = Just will
          , optionsSession = PersistentSession 60
          }
    transportClose (clientTransport dying)
    early <- timeout 1500000 (receive subscriber)
    late <- timeout 5000000 (receive subscriber)
    within "disconnect after abrupt close" (disconnect dying)
    -- Remove the dying client's session from the broker.
    withClient (baseOptions version dyingId) (\_ -> pure ())
    forM_ early $ \msg -> failWith ("Will delivered within 1.5 s despite Will Delay 3: " ++ show msg)
    maybe (failWith "no Will within 6.5 s") (expectMessage topic "gone") late
  where
    dyingId = scoped version "willdelay-pub"
    topic = scoped version "willdelay/t"
    will = (message topic "gone" AtLeastOnce) {messageProperties = noWill {C.propWillDelayInterval = 3}}

-- | Two members of @$share/g/...@ and six QoS 1 messages: each message is
-- delivered to exactly one member, so the two together receive each one once
-- (v5 §4.8.2), on the topic it was published to.
sharedSubscription :: ProtocolVersion -> IO ()
sharedSubscription version =
  withClient (baseOptions version (scoped version "share-a")) $ \a ->
    withClient (baseOptions version (scoped version "share-b")) $ \b ->
      withClient (baseOptions version (scoped version "share-pub")) $ \publisher -> do
        forM_ [a, b] $ \member -> subscribeAll member (shared :| [])
        forM_ payloads $ \p -> publishOk publisher (message topic p AtLeastOnce)
        received <- (++) <$> drain a <*> drain b
        expectEq "topics" (map (const (TopicName topic)) received) (map messageTopic received)
        expectEq "payloads across the group" (sort payloads) (sort (map (getPayload . messagePayload) received))
  where
    topic = scoped version "share/t"
    shared =
      (subscription topic AtLeastOnce)
        { subscriptionFilter = SharedSubscription (SharedFilter "g" (TopicFilter topic))
        }
    payloads = [ByteString.singleton (0x61 + i) | i <- [0 .. 5]]
    drain client = do
      next <- timeout 500000 (receive client)
      maybe (pure []) (\msg -> (msg :) <$> drain client) next

-- | No Local: the client's own PUBLISH is not delivered to its own
-- subscription ([MQTT-3.8.3-3]); another client's is. The own one is
-- published first and acknowledged, so if it were delivered it would arrive
-- first. Its PUBACK code is not checked: whether a subscriber skipped for No
-- Local counts as a match for 0x10 is not specified.
noLocal :: ProtocolVersion -> IO ()
noLocal version =
  withClient (baseOptions version (scoped version "nolocal")) $ \client ->
    withClient (baseOptions version (scoped version "nolocal-other")) $ \other -> do
      subscribeAll client (withOptions (\o -> o {subOptNoLocal = True}) (subscription topic AtLeastOnce) :| [])
      own <- within "publish" (publish client (message topic "own" AtLeastOnce))
      unless (acknowledged own) (failWith ("own publish: " ++ show own))
      publishOk other (message topic "other" AtLeastOnce)
      receiveNext client >>= expectMessage topic "other"
  where
    topic = scoped version "nolocal/t"

-- | Whether a QoS 1 or 2 publish was accepted: 0x00, or 0x10 when no
-- subscriber matched (v5 §3.4.2.1).
acknowledged :: Outcome -> Bool
acknowledged outcome =
  outcome `elem` [PublishAcknowledged reasonSuccess, PublishAcknowledged reasonNoMatchingSubscribers]

-- | Retain As Published (v5 §3.8.3.1, [MQTT-3.3.1-12], [MQTT-3.3.1-13]): a
-- retained PUBLISH forwarded live keeps RETAIN 1 for a subscription with the
-- option set, and has RETAIN 0 for one without it.
retainAsPublished :: ProtocolVersion -> IO ()
retainAsPublished version =
  withClient (baseOptions version (scoped version "rap-kept")) $ \kept ->
    withClient (baseOptions version (scoped version "rap-cleared")) $ \cleared ->
      withClient (baseOptions version (scoped version "rap-pub")) $ \publisher -> do
        subscribeAll kept (withOptions (\o -> o {subOptRetainAsPublished = True}) (subscription topic AtLeastOnce) :| [])
        subscribeAll cleared (subscription topic AtLeastOnce :| [])
        publishOk publisher (retained topic "live" AtLeastOnce)
        fromKept <- receiveNext kept
        fromCleared <- receiveNext cleared
        clearRetained publisher topic
        expectMessage topic "live" fromKept
        expectEq "RETAIN with Retain As Published" True (messageRetain fromKept)
        expectMessage topic "live" fromCleared
        expectEq "RETAIN without Retain As Published" False (messageRetain fromCleared)
  where
    topic = scoped version "rap/t"

-- | Retain Handling (v5 §3.8.3.1; [MQTT-3.3.1-9], [MQTT-3.3.1-10],
-- [MQTT-3.3.1-11]). With a retained message on the topic: 2 sends nothing at
-- subscribe; 1 sends nothing for a subscription that already exists; 0 sends
-- it again; 1 sends it for a new subscription. A marker publish after each
-- SUBACK shows that nothing came before it.
retainHandling :: ProtocolVersion -> IO ()
retainHandling version =
  withClient (baseOptions version (scoped version "rh-pub")) $ \publisher ->
    withClient (baseOptions version (scoped version "rh-sub")) ( \client -> do
        publishUnmatched version publisher (retained topic "kept" AtLeastOnce)
        subscribeAll client (handling DoNotSendRetained :| [subscription marker AtLeastOnce])
        publishOk publisher (message marker "after 2" AtLeastOnce)
        receiveNext client >>= expectMessage marker "after 2"
        subscribeAll client (handling SendRetainedIfNew :| [])
        publishOk publisher (message marker "after 1" AtLeastOnce)
        receiveNext client >>= expectMessage marker "after 1"
        subscribeAll client (handling SendRetainedOnSubscribe :| [])
        again <- receiveNext client
        expectMessage topic "kept" again
        expectEq "RETAIN on a retained message sent at subscribe" True (messageRetain again)
        withClient (baseOptions version (scoped version "rh-new")) $ \fresh -> do
          subscribeAll fresh (handling SendRetainedIfNew :| [])
          receiveNext fresh >>= expectMessage topic "kept"
      )
      `finally` clearRetained publisher topic
  where
    topic = scoped version "rh/t"
    marker = scoped version "rh/marker"
    handling h = withOptions (\o -> o {subOptRetainHandling = h}) (subscription topic AtLeastOnce)

-- | A SUBSCRIBE with Subscription Identifier 42: messages matching it carry
-- 42 ([MQTT-3.3.4-3]); a subscription made without one gives messages with
-- none.
subscriptionIdentifier :: ProtocolVersion -> IO ()
subscriptionIdentifier version =
  withClient (baseOptions version (scoped version "subid")) $ \client -> do
    subscribeWith client noSubscribe {S.propSubscriptionIdentifier = tag} (subscription tagged AtLeastOnce :| [])
    subscribeAll client (subscription plain AtLeastOnce :| [])
    publishOk client (message tagged "tagged" AtLeastOnce)
    first <- receiveNext client
    expectMessage tagged "tagged" first
    expectEq "Subscription Identifiers" (maybeToList tag) (P.propSubscriptionIdentifiers (messageProperties first))
    publishOk client (message plain "plain" AtLeastOnce)
    second <- receiveNext client
    expectMessage plain "plain" second
    expectEq "Subscription Identifiers without one" [] (P.propSubscriptionIdentifiers (messageProperties second))
  where
    tag = integralToSubscriptionIdentifier (42 :: Int)
    tagged = scoped version "subid/tagged"
    plain = scoped version "subid/plain"

-- | Two retained messages, with Message Expiry 1 and 60. After 2.5 s a new
-- subscription gets only the second ([MQTT-3.3.2-5]), with the interval
-- lowered by the time it waited ([MQTT-3.3.2-6]), and then a marker.
retainedExpiry :: ProtocolVersion -> IO ()
retainedExpiry version =
  withClient (baseOptions version (scoped version "expire-pub")) $ \publisher ->
    ( do
        publishUnmatched version publisher (expiring short 1)
        publishUnmatched version publisher (expiring long 60)
        threadDelay 2500000
        withClient (baseOptions version (scoped version "expire-sub")) $ \client -> do
          subscribeAll client (subscription (prefix <> "/+") AtLeastOnce :| [])
          publishOk publisher (message marker "marker" AtLeastOnce)
          first <- receiveNext client
          expectMessage long "60" first
          case P.propMessageExpiryInterval (messageProperties first) of
            MessageExpiryInterval (Just remaining) | remaining >= 1 && remaining <= 58 -> pure ()
            other -> failWith ("Message Expiry Interval after 2.5 s: expected 1 to 58, got " ++ show other)
          receiveNext client >>= expectMessage marker "marker"
    )
      `finally` mapM_ (clearRetained publisher) [short, long]
  where
    prefix = scoped version "expire"
    short = prefix <> "/short"
    long = prefix <> "/long"
    marker = prefix <> "/marker"
    expiring topic seconds =
      (retained topic (ByteString.pack (map (fromIntegral . fromEnum) (show seconds))) AtLeastOnce)
        { messageProperties = noPublish {P.propMessageExpiryInterval = MessageExpiryInterval (Just seconds)}
        }

-- | The broker's Topic Alias Maximum lets the publisher alias its topic: the
-- first PUBLISH carries the topic and alias 1, the second only the alias (v5
-- §3.3.2.3.4). The subscriber, which also offers aliases, sees the full topic
-- both times and no Topic Alias.
topicAliasRoundTrip :: ProtocolVersion -> IO ()
topicAliasRoundTrip version =
  withClient subscriberOptions $ \subscriber -> do
    subscribeAll subscriber (subscription topic AtLeastOnce :| [])
    (transport, sent) <- openTransport >>= recordSent version
    bracket (open (baseOptions version (scoped version "alias-pub") transport)) (within "disconnect" . disconnect) $ \publisher -> do
      publishOk publisher (message topic "one" AtLeastOnce)
      publishOk publisher (message topic "two" AtLeastOnce)
      onWire <- map aliasForm <$> sentPublishes sent
      expectEq "PUBLISHes on the wire (topic, alias)" [(TopicName topic, TopicAlias 1), (TopicName "", TopicAlias 1)] onWire
    forM_ ["one", "two"] $ \payload -> do
      received <- receiveNext subscriber
      expectMessage topic payload received
      expectEq "Topic Alias on delivery" NoTopicAlias (P.propTopicAlias (messageProperties received))
  where
    topic = scoped version "alias/a-long-topic-name-worth-aliasing"
    subscriberOptions transport =
      (baseOptions version (scoped version "alias-sub") transport)
        { optionsProperties = noConnect {C.propTopicAliasMaximum = 4}
        }
    aliasForm p = (messageTopic (publishMessage p), P.propTopicAlias (messageProperties (publishMessage p)))

-- | Payload Format Indicator, Content Type, Response Topic, Correlation Data
-- and User Properties, in order and with a repeated name, reach the
-- subscriber unchanged ([MQTT-3.3.2-4], [MQTT-3.3.2-15], [MQTT-3.3.2-16],
-- [MQTT-3.3.2-17], [MQTT-3.3.2-18], [MQTT-3.3.2-20]).
propertiesRoundTrip :: ProtocolVersion -> IO ()
propertiesRoundTrip version =
  withClient (baseOptions version (scoped version "props")) $ \client -> do
    subscribeAll client (subscription topic AtLeastOnce :| [])
    publishOk client (message topic "{}" AtLeastOnce) {messageProperties = sentProperties}
    received <- messageProperties <$> receiveNext client
    expectEq "Payload Format Indicator" True (P.propPayloadFormatIndicator received)
    expectEq "Content Type" (Just "application/json") (P.propContentType received)
    expectEq "Response Topic" (Just (scoped version "props/reply")) (P.propResponseTopic received)
    expectEq "Correlation Data" (Just "\0\1\2corr") (P.propCorrelationData received)
    expectEq "User Properties" users (P.propUserProperties received)
  where
    topic = scoped version "props/t"
    users = [("k", "1"), ("other", "x"), ("k", "2")]
    sentProperties =
      noPublish
        { P.propPayloadFormatIndicator = True
        , P.propContentType = Just "application/json"
        , P.propResponseTopic = Just (scoped version "props/reply")
        , P.propCorrelationData = Just "\0\1\2corr"
        , P.propUserProperties = users
        }

-- | The CONNACK's Receive Maximum, from the broker's @max_inflight_messages@,
-- bounds the unacknowledged QoS 1 PUBLISHes ([MQTT-4.9.0-2]). Once connected,
-- the transport holds back everything the broker sends, PUBACKs included,
-- until released. Six publishes are requested; exactly Receive Maximum of them
-- go out and the rest wait. After the release, all six are acknowledged.
receiveMaximum :: ProtocolVersion -> IO ()
receiveMaximum version = do
  (recorded, sent) <- openTransport >>= recordSent version
  holding <- newIORef False
  gate <- newEmptyMVar
  let held =
        recorded
          { transportRecv = \n -> do
              bytes <- transportRecv recorded n
              hold <- readIORef holding
              when hold (readMVar gate)
              pure bytes
          }
      release = putMVar gate ()
  (client, connAck) <- openAck (baseOptions version (scoped version "inflight") held)
  released <- newIORef False
  let releaseOnce = readIORef released >>= \done -> unless done (writeIORef released True >> release)
  flip finally (releaseOnce >> within "disconnect" (disconnect client)) $ do
    let limit = fromIntegral (getReceiveMaximum (CA.propReceiveMaximum (connAckProperties connAck)))
    expectEq "Receive Maximum" brokerInflight limit
    writeIORef holding True
    results <- forM payloads $ \p -> do
      result <- newEmptyMVar
      _ <- forkIO (publish client (message topic p AtLeastOnce) >>= putMVar result)
      pure result
    within "publish requests" (atomically (readTVar (clientPending client) >>= \m -> unless (length m == count) retry))
    within "first PUBLISHes" (atomically (readTVar sent >>= \ps -> unless (publishCount ps >= brokerInflight) retry))
    threadDelay 300000
    whileHeld <- publishCount <$> readTVarIO sent
    expectEq "PUBLISHes sent while no PUBACK has been read" brokerInflight whileHeld
    releaseOnce
    outcomes <- forM results (within "publish" . takeMVar)
    forM_ outcomes $ \o -> unless (acknowledged o) (failWith ("publish: " ++ show o))
    total <- publishCount <$> readTVarIO sent
    expectEq "PUBLISHes sent in all" count total
  where
    topic = scoped version "inflight/t"
    count = 6
    payloads = [ByteString.singleton (0x61 + fromIntegral i) | i <- [0 .. count - 1]]
    publishCount packets = length [() | PublishPacket _ <- packets]
