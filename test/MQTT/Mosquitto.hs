{-# LANGUAGE OverloadedStrings #-}

-- | The public API against a real Mosquitto broker, at MQTT 3.1.1 and 5.0.
-- Every common test runs at both versions; the 5.0 group adds the tests for
-- 5.0 features. In each version a plain connect runs first, and every other
-- test of that version requires it.
--
-- The tests are gated by the environment variable 'brokerVariable'; see
-- 'withMosquitto'.
module MQTT.Mosquitto
  ( tests,
    -- * Properties
    prop_connects,
    prop_publishReceive,
    prop_wildcardDelivery,
    prop_unsubscribeStops,
    prop_willOnAbruptClose,
    prop_persistentSession,
    prop_freshConnectRefusesSession,
    prop_refusedConnection,
    prop_keepAlive,
    prop_assignedIdentifier,
    prop_assignedIdentifierPersistent,
    prop_connAckProperties,
    prop_sessionExpiry,
    prop_willDelay,
    prop_sharedDeliversOnce,
    prop_noLocal,
    prop_retainAsPublished,
    prop_retainHandling,
    prop_subscriptionIdentifierDelivered,
    prop_retainedExpiry,
    prop_topicAliasRoundTrip,
    prop_propertiesRoundTrip,
    prop_receiveMaximumRespected,
  )
where

import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (MVar, newEmptyMVar, readMVar, tryPutMVar)
import Control.Concurrent.STM (STM, atomically)
import Control.Exception (finally)
import Control.Monad (forM, forM_, void, when)
import Data.Bits (complement, (.&.))
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Default (def)
import Data.IORef (IORef, newIORef, readIORef, writeIORef)
import Data.List (sort)
import Data.List.NonEmpty (NonEmpty (..))
import Data.String (fromString)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Unique (hashUnique, newUnique)
import Data.Word (Word32)
import Hedgehog (Gen, Property, annotate, cover, diff, evalIO, forAll,
                 forAllWith, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import System.Timeout (timeout)
import Test.Tasty (TestTree, testGroup)

import Network.MQTT (Client (..), ClientId (..), ConnAck (..),
                     ConnAckResult (..), ConnectError, ConnectOptions (..),
                     ConnectReturnCode (..), KeepAlive (..), LocalError (..),
                     Message (..), MessageExpiryInterval (..), Payload (..),
                     PublishResult (..), ReceiveMaximum (..),
                     SessionPolicy (..), SubscriptionIdentifier, Topic (..),
                     TopicAlias (..), Transport (..), clientTransport,
                     disconnect, publish, receive, subscribe, unsubscribe)
import Network.MQTT.Core (ProtocolVersion (..), QoS (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties)
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe qualified as Subscribe
import Network.MQTT.Property (Authentication (..), SubscriptionIdentifier (..),
                              TopicAliasMaximum (..), WillDelayInterval (..),
                              getMessageExpiryInterval)
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (RetainHandling (..), SharedFilter (..),
                                  SubscribeOptions (..), Subscription,
                                  SubscriptionFilter (..), TopicFilter (..))
import Network.MQTT.Topic (matches, mkTopicFilter, mkTopicName,
                           renderTopicFilter, renderTopicName)
import Test.Client (Reason (..), Result (..), forkPublish, guarded,
                    guardedReconnect, options, receiveNext, recordingTransport,
                    resultOf, waitPending, waitUntil, whileConnected, within)
import Test.Gen.Core (genQoS)
import Test.Gen.Packet (message, subscription)
import Test.Gen.Topic (MatchPair (..), genMatchPair)
import Test.Mosquitto (brokerInflight, brokerTopicAliasMaximum, openTransport,
                       withMosquitto)
import Test.Tree (example, exampleAt, hex, propAt, requires, spec)

--------------------------------------------------------------------------------

-- | The broker tests, or an empty group saying they were skipped.
tests :: IO TestTree
tests =
  requires ["MQTT.Client.connects"]
    <$> withMosquitto "Mosquitto" [versionGroup MQTT311 [], versionGroup MQTT50 features50]

-- | The tests for one version: @connects@ first, then the common tests and
-- the ones given, each requiring @connects@.
versionGroup :: ProtocolVersion -> [TestTree] -> TestTree
versionGroup version only =
  testGroup
    (versionName version)
    ( exampleAt version "connects" (prop_connects version)
        : map (requires ["MQTT.Mosquitto." <> versionName version <> ".connects"]) (common <> only)
    )
  where
    common :: [TestTree]
    common =
      [ propAt version "publishReceive" (prop_publishReceive version),
        propAt version "wildcardDelivery" (prop_wildcardDelivery version),
        exampleAt version "unsubscribeStops" (prop_unsubscribeStops version),
        exampleAt version "willOnAbruptClose" (prop_willOnAbruptClose version),
        exampleAt version "persistentSession" (prop_persistentSession version),
        exampleAt version "freshConnectRefusesSession" (prop_freshConnectRefusesSession version),
        exampleAt version "refusedConnection" (prop_refusedConnection version),
        exampleAt version "keepAlive" (prop_keepAlive version)
      ]

features50 :: [TestTree]
features50 =
  [ example "assignedIdentifier" prop_assignedIdentifier,
    example "assignedIdentifierPersistent" prop_assignedIdentifierPersistent,
    example "connAckProperties" prop_connAckProperties,
    example "sessionExpiry" prop_sessionExpiry,
    example "willDelay" prop_willDelay,
    example "sharedDeliversOnce" prop_sharedDeliversOnce,
    example "noLocal" prop_noLocal,
    example "retainAsPublished" prop_retainAsPublished,
    example "retainHandling" prop_retainHandling,
    example "subscriptionIdentifierDelivered" prop_subscriptionIdentifierDelivered,
    example "retainedExpiry" prop_retainedExpiry,
    example "topicAliasRoundTrip" prop_topicAliasRoundTrip,
    example "propertiesRoundTrip" prop_propertiesRoundTrip,
    example "receiveMaximumRespected" prop_receiveMaximumRespected
  ]

versionName :: ProtocolVersion -> String
versionName MQTT311 = "v311"
versionName MQTT50  = "v50"

-- Helpers ---------------------------------------------------------------------

-- | A client identifier or topic unique to a test and version.
scoped :: ProtocolVersion -> Text -> Text
scoped version name = "mqtt-haskell-" <> Text.pack (versionName version) <> "-" <> name

-- | A topic prefix unique to this trial of a test.
fresh :: ProtocolVersion -> Text -> IO Text
fresh version name = (\u -> scoped version name <> "/" <> Text.pack (show (hashUnique u))) <$> newUnique

-- | A topic under a prefix.
under :: Text -> Text -> Text
under prefix rest = prefix <> "/" <> rest

-- | A topic name or filter from text that is known to be valid.
topicOf :: Text -> Topic
topicOf = either (error . show) id . mkTopicName

filterOf :: Text -> TopicFilter
filterOf = either (error . show) id . mkTopicFilter

-- | A clean session with this scoped client identifier.
clientOf :: ProtocolVersion -> Text -> Transport -> ConnectOptions
clientOf version name transport = (options version transport) {optionsClientId = ClientId (scoped version name)}

-- | 'clientOf' with a session that lasts this many seconds.
persistentOf :: ProtocolVersion -> Text -> Word32 -> Transport -> ConnectOptions
persistentOf version name expiry transport = (clientOf version name transport) {optionsSession = PersistentSession expiry}

-- | A clean session with an empty client identifier.
anonymous :: ProtocolVersion -> Transport -> ConnectOptions
anonymous version transport = (options version transport) {optionsClientId = ClientId ""}

-- | The client and CONNACK of a connect that succeeded, or an exception
-- saying how it failed.
connected :: IO (Maybe (Either ConnectError (Client, ConnAck))) -> IO (Client, ConnAck)
connected attempt = do
  result <- attempt
  case result of
    Just (Right pair) -> pure pair
    _ -> ioError (userError ("connect: " <> show (resultOf result)))

-- | Connect to the broker with these options.
connectTo :: (Transport -> ConnectOptions) -> IO (Client, ConnAck)
connectTo optionsFor = connected (openTransport >>= guarded . optionsFor)

-- | Run the action, then disconnect the client.
andDisconnect :: Client -> IO a -> IO a
andDisconnect client action = action `finally` within (disconnect client)

-- | Run the action with a client connected with these options, and disconnect
-- afterwards.
withClient :: (Transport -> ConnectOptions) -> (Client -> IO a) -> IO a
withClient optionsFor action = do
  (client, _) <- connectTo optionsFor
  andDisconnect client (action client)

-- | Connect with these options and disconnect; the CONNACK.
connAckOf :: (Transport -> ConnectOptions) -> IO ConnAck
connAckOf optionsFor = do
  (client, connAck) <- connectTo optionsFor
  connAck <$ within (disconnect client)

-- | Connect and disconnect a clean session with this scoped identifier, which
-- removes the session the broker kept for it.
cleanUp :: ProtocolVersion -> Text -> IO ()
cleanUp version name = withClient (clientOf version name) (const (pure ()))

-- | 'message' with these properties.
messageWith :: p -> Text -> ByteString -> QoS -> Bool -> Message Topic p
messageWith properties topic payload qos retain = Message (topicOf topic) (Payload payload) qos retain properties

-- | A plain filter with these options.
optioned :: Text -> SubscribeOptions -> Subscription
optioned topicFilter = subscription (PlainFilter (filterOf topicFilter))

-- | A plain filter at this maximum QoS, with the other options cleared.
plain :: Text -> QoS -> Subscription
plain topicFilter qos = optioned topicFilter (SubscribeOptions qos False False SendRetainedOnSubscribe)

-- | Subscribe with no properties.
subscribeTo :: Client -> NonEmpty Subscription -> IO (Maybe (Either LocalError [ReasonCode]))
subscribeTo client subscriptions = within (subscribe client subscriptions def)

publishTo :: Client -> Message Topic PublishProperties -> IO (Maybe (Either LocalError PublishResult))
publishTo client = within . publish client

-- | Clear the retained message on a topic with an empty retained message (v5
-- [MQTT-3.3.1-6]; v3 [MQTT-3.3.1-10]).
clearRetained :: Client -> Text -> IO ()
clearRetained client topic = void (publishTo client (message topic "" AtMostOnce True))

-- | The SUBACK code that grants this QoS (v3 §3.9.3; v5 §3.9.3).
granting :: QoS -> ReasonCode
granting AtMostOnce  = ReasonGrantedQoS0
granting AtLeastOnce = ReasonGrantedQoS1
granting ExactlyOnce = ReasonGrantedQoS2

-- | The outcome of a publish that a subscription matches.
delivered :: QoS -> PublishResult
delivered AtMostOnce = Sent
delivered _          = Acknowledged ReasonSuccess

-- | The acknowledgement of a QoS 1 or 2 PUBLISH that no subscription matches:
-- 0x00 on 3.1.1, which has no other code, and 0x10, No matching subscribers,
-- on 5.0 (v5 §3.4.2.1, §3.5.2.1).
unmatched :: ProtocolVersion -> PublishResult
unmatched MQTT311 = Acknowledged ReasonSuccess
unmatched MQTT50  = Acknowledged ReasonNoMatchingSubscribers

-- | The CONNACK result that accepts a connection.
accepted :: ProtocolVersion -> ConnAckResult
accepted MQTT311 = ConnAckV311 ReturnAccepted
accepted MQTT50  = ConnAckV50 ReasonSuccess

-- | The CONNACK result of a refused connect.
refusal :: Result -> Maybe ConnAckResult
refusal (Failed (Refused connAck)) = Just (connAckResult connAck)
refusal _                          = Nothing

-- | The transport, but a CONNECT written in one chunk goes out with its
-- CleanSession (5.0: Clean Start) bit cleared. The Connect Flags byte is at
-- offset 9 when the Remaining Length takes one byte: the fixed header (2),
-- the protocol name with its length (6) and the protocol level (1) come first
-- (v3 §3.1.2; v5 §3.1.2).
persistentOnTheWire :: Transport -> Transport
persistentOnTheWire transport = transport {transportSend = transportSend transport . clearCleanStart}
  where
    clearCleanStart :: ByteString -> ByteString
    clearCleanStart bytes = case ByteString.unpack (ByteString.take 10 bytes) of
      [0x10, remaining, _, _, _, _, _, _, _, flags]
        | remaining < 0x80 -> ByteString.take 9 bytes <> ByteString.cons (flags .&. complement 0x02) (ByteString.drop 10 bytes)
      _ -> bytes

-- Connect ---------------------------------------------------------------------

-- | Connect, then disconnect. The broker accepts the clean session, and
-- afterwards a request fails locally with 'NotConnected'.
prop_connects :: ProtocolVersion -> Property
prop_connects version = property do
  spec "v3 MQTT-3.2.2-1, v3 MQTT-3.14.4-1"
  (connAck, outcome) <- evalIO do
    (client, connAck) <- connectTo (clientOf version "connect")
    _ <- within (disconnect client)
    (connAck,) <$> publishTo client (message (scoped version "connect/t") "x" AtMostOnce False)
  connAckResult connAck === accepted version
  connAckSessionPresent connAck === False
  outcome === Just (Left NotConnected)

-- Delivery --------------------------------------------------------------------

-- | A client subscribes to a topic and publishes a binary payload to it: the
-- message comes back with the same topic and payload, at the lower of the
-- two QoS. Payload sizes cross the 127/128 and 16383/16384 bytes where the
-- Remaining Length grows a byte.
prop_publishReceive :: ProtocolVersion -> Property
prop_publishReceive version = withTests 100 $ property do
  spec "v3 MQTT-3.8.4-1, v3 MQTT-3.8.4-6, v5 MQTT-3.8.4-8, v3 §4.3"
  publishQoS <- forAll genQoS
  subscribeQoS <- forAll genQoS
  payload <- forAllWith renderPayload genPayload
  path <- forAll genLevels
  forM_ [minBound .. maxBound] \qos -> do
    cover 15 (fromString ("published at " <> show qos)) (publishQoS == qos)
    cover 15 (fromString ("subscribed at " <> show qos)) (subscribeQoS == qos)
  cover 15 "payload of 0 to 127 bytes" (ByteString.length payload <= 127)
  cover 15 "payload of 128 to 16383 bytes" (ByteString.length payload >= 128 && ByteString.length payload <= 16383)
  cover 5 "payload of 16384 bytes or more" (ByteString.length payload >= 16384)
  (topic, granted, outcome, received) <- evalIO do
    topic <- (`under` path) <$> fresh version "pub"
    withClient (clientOf version "pub") \client -> do
      granted <- subscribeTo client (plain topic subscribeQoS :| [])
      outcome <- publishTo client (message topic payload publishQoS False)
      (topic,granted,outcome,) <$> receiveNext client
  annotate (Text.unpack topic)
  granted === Just (Right [granting subscribeQoS])
  outcome === Just (Right (delivered publishQoS))
  received === Just (Right (message topic payload (min publishQoS subscribeQoS) False))
  where
    renderPayload :: ByteString -> String
    renderPayload p = show (ByteString.length p) <> " bytes: " <> hex (ByteString.take 8 p) <> if ByteString.length p > 8 then " ..." else ""

-- | Binary payloads of any size up to 300 bytes, or next to 128 or 16384
-- bytes. Shrinks towards the empty payload.
genPayload :: Gen ByteString
genPayload = do
  size <- Gen.choice [Gen.int (Range.linear 0 300), next 128, next 16384]
  Gen.bytes (Range.singleton size)
  where
    next :: Int -> Gen Int
    next boundary = (boundary +) <$> Gen.int (Range.constantFrom 0 (-2) 1)

-- | One to three topic levels the broker accepts: no wildcards, no U+0000,
-- and none of the control characters and non-characters a receiver may
-- treat as malformed (v5 §1.5.4; v3 §1.5.3).
genLevels :: Gen Text
genLevels = Text.intercalate "/" <$> Gen.list (Range.linear 1 3) (Gen.text (Range.linear 0 4) genLevelChar)
  where
    genLevelChar :: Gen Char
    genLevelChar =
      Gen.frequency
        [ (8, Gen.alphaNum),
          (2, Gen.element (" !\"$%&'()*,-.:;<=>?@[\\]^_`{|}~" :: String)),
          (1, Gen.enum '\xa0' '\x7ff'),
          (1, Gen.enum '\x800' '\xd7ff'),
          (1, Gen.enum '\xe000' '\xfdcf'),
          (1, Gen.enum '\x10000' '\x1fffd')
        ]

-- | For a filter and a topic under a prefix unique to the trial, the broker
-- delivers the message exactly when 'matches' says the filter matches the
-- topic. A sentinel published afterwards to a topic only a second filter
-- matches bounds the wait: whatever is delivered for the topic arrives
-- before it. On 5.0 the PUBACK also says whether a subscription matched.
prop_wildcardDelivery :: ProtocolVersion -> Property
prop_wildcardDelivery version = withTests 100 $ property do
  spec "v3 MQTT-4.7.1-2, v3 MQTT-4.7.1-3, v3 §4.7.1.2, v5 §3.4.2.1"
  pair <- forAll genMatchPair
  (prefix, granted, outcome, received) <- evalIO do
    prefix <- fresh version "wild"
    withClient (clientOf version "wild") \client -> do
      granted <- subscribeTo client (plain (under prefix (renderTopicFilter (pairFilter pair))) AtLeastOnce :| [plain (sentinel prefix) AtLeastOnce])
      outcome <- publishTo client (message (under prefix (renderTopicName (pairTopic pair))) "m" AtLeastOnce False)
      _ <- publishTo client (message (sentinel prefix) "sentinel" AtLeastOnce False)
      (prefix,granted,outcome,) <$> topicsBefore (sentinel prefix) client
  annotate (Text.unpack (under prefix (renderTopicFilter (pairFilter pair))) <> " against " <> Text.unpack (under prefix (renderTopicName (pairTopic pair))))
  cover 20 "delivered" (deliveredUnder prefix pair)
  cover 20 "not delivered" (not (deliveredUnder prefix pair))
  granted === Just (Right [ReasonGrantedQoS1, ReasonGrantedQoS1])
  received === Just [topicOf (under prefix (renderTopicName (pairTopic pair))) | deliveredUnder prefix pair]
  outcome === Just (Right (if deliveredUnder prefix pair then Acknowledged ReasonSuccess else unmatched version))
  where
    sentinel :: Text -> Text
    sentinel prefix = prefix <> "-sentinel"

    deliveredUnder :: Text -> MatchPair -> Bool
    deliveredUnder prefix pair = matches (filterOf (under prefix (renderTopicFilter (pairFilter pair)))) (topicOf (under prefix (renderTopicName (pairTopic pair))))

-- | The topics of the messages received before the one on this topic, or
-- 'Nothing' if a receive failed or found nothing within five seconds.
topicsBefore :: Text -> Client -> IO (Maybe [Topic])
topicsBefore sentinel client = do
  next <- receiveNext client
  case next of
    Just (Right m)
      | messageTopic m == topicOf sentinel -> pure (Just [])
      | otherwise -> fmap (messageTopic m :) <$> topicsBefore sentinel client
    _ -> pure Nothing

-- | After UNSUBSCRIBE is acknowledged the broker stops delivering to that
-- filter. A second filter stays subscribed, and its message shows that
-- delivery for the first has been decided; on 5.0 the PUBLISH to the removed
-- filter is acknowledged with 0x10, No matching subscribers.
prop_unsubscribeStops :: ProtocolVersion -> Property
prop_unsubscribeStops version = property do
  spec "v3 MQTT-3.10.4-2, v5 MQTT-3.10.4-2"
  (granted, unsubscribed, goneOutcome, keptOutcome, received) <- evalIO $
    withClient (clientOf version "unsub") \client -> do
      granted <- subscribeTo client (plain gone AtLeastOnce :| [plain kept AtLeastOnce])
      unsubscribed <- within (unsubscribe client (PlainFilter (filterOf gone) :| []) def)
      goneOutcome <- publishTo client (message gone "no" AtLeastOnce False)
      keptOutcome <- publishTo client (message kept "yes" AtLeastOnce False)
      (granted,unsubscribed,goneOutcome,keptOutcome,) <$> receiveNext client
  granted === Just (Right [ReasonGrantedQoS1, ReasonGrantedQoS1])
  unsubscribed === Just (Right [ReasonSuccess | version == MQTT50])
  goneOutcome === Just (Right (unmatched version))
  keptOutcome === Just (Right (Acknowledged ReasonSuccess))
  received === Just (Right (message kept "yes" AtLeastOnce False))
  where
    gone, kept :: Text
    gone = scoped version "unsub/gone"
    kept = scoped version "unsub/kept"

-- | A client with a Will closes its transport without DISCONNECT, and the
-- broker publishes the Will to a subscriber. The abrupt close uses the
-- public 'clientTransport'.
prop_willOnAbruptClose :: ProtocolVersion -> Property
prop_willOnAbruptClose version = property do
  spec "v3 MQTT-3.1.2-8, v3 §3.1.2.5"
  (granted, received) <- evalIO $
    withClient (clientOf version "will-sub") \subscriber -> do
      granted <- subscribeTo subscriber (plain topic AtLeastOnce :| [])
      (dying, _) <- connectTo (\t -> (clientOf version "will-pub" t) {optionsWill = Just (message topic "gone" AtLeastOnce False)})
      transportClose (clientTransport dying)
      received <- receiveNext subscriber
      (granted, received) <$ within (disconnect dying)
  granted === Just (Right [ReasonGrantedQoS1])
  received === Just (Right (message topic "gone" AtLeastOnce False))
  where
    topic :: Text
    topic = scoped version "will/t"

-- Sessions --------------------------------------------------------------------

-- | Connect with a persistent session, subscribe, disconnect, and 'reconnect'
-- the same client, which keeps its session state. The second CONNACK has
-- Session Present 1, which the client accepts because it holds the session,
-- and the subscription still delivers without a new SUBSCRIBE.
prop_persistentSession :: ProtocolVersion -> Property
prop_persistentSession version = property do
  spec "v3 MQTT-3.1.2-4, v3 MQTT-3.2.2-2, v5 MQTT-3.2.2-4"
  (firstAck, granted, secondAck, outcome, received) <- evalIO $ flip finally (cleanUp version "persist") do
    (first, firstAck) <- connectTo persistent
    granted <- andDisconnect first (subscribeTo first (plain topic AtLeastOnce :| []))
    (second, secondAck) <- connected (openTransport >>= guardedReconnect first . persistent)
    andDisconnect second do
      outcome <- publishTo second (message topic "resumed" AtLeastOnce False)
      (firstAck,granted,secondAck,outcome,) <$> receiveNext second
  connAckSessionPresent firstAck === False
  granted === Just (Right [ReasonGrantedQoS1])
  connAckSessionPresent secondAck === True
  outcome === Just (Right (Acknowledged ReasonSuccess))
  received === Just (Right (message topic "resumed" AtLeastOnce False))
  where
    topic :: Text
    topic = scoped version "persist/t"

    persistent :: Transport -> ConnectOptions
    persistent = persistentOf version "persist" 0xFFFFFFFF

-- | A fresh 'connect' has no session state, so it must not accept a session
-- the broker kept: after a persistent session subscribed and disconnected, a
-- fresh connect with the same identifier gets Session Present 1 and fails
-- with a Protocol Error.
prop_freshConnectRefusesSession :: ProtocolVersion -> Property
prop_freshConnectRefusesSession version = property do
  spec "v5 MQTT-3.2.2-4, v3 §3.2.2.2"
  (granted, (result, _)) <- evalIO $ flip finally (cleanUp version "fresh-session") do
    granted <- withClient persistent \client -> subscribeTo client (plain topic AtLeastOnce :| [])
    (granted,) <$> whileConnected (openTransport >>= guarded . persistent) (const (pure ()))
  granted === Just (Right [ReasonGrantedQoS1])
  result === Failed (ProtocolError ReasonProtocolError)
  where
    topic :: Text
    topic = scoped version "fresh-session/t"

    persistent :: Transport -> ConnectOptions
    persistent = persistentOf version "fresh-session" 0xFFFFFFFF

-- | The broker refuses a connect. On 3.1.1 a zero-byte client identifier with
-- CleanSession 0 gets 0x02, Identifier rejected; 'connect' itself refuses to
-- send that CONNECT, so the transport clears the CleanSession bit on its way.
-- 5.0 allows that CONNECT ('prop_assignedIdentifierPersistent'), so there the
-- refusal is for an Authentication Method the broker does not support: 0x8C,
-- Bad authentication method.
prop_refusedConnection :: ProtocolVersion -> Property
prop_refusedConnection version = property do
  spec "v3 MQTT-3.1.3-8, v5 §4.12, v5 §3.2.2.2"
  (result, _) <- evalIO (whileConnected (attempt version) (const (pure ())))
  annotate (show result)
  refusal result === Just (expected version)
  where
    attempt :: ProtocolVersion -> IO (Maybe (Either ConnectError (Client, ConnAck)))
    attempt MQTT311 = openTransport >>= guarded . anonymous MQTT311 . persistentOnTheWire
    attempt MQTT50 = openTransport >>= guarded . unsupportedMethod

    unsupportedMethod :: Transport -> ConnectOptions
    unsupportedMethod t = (clientOf MQTT50 "refused" t) {optionsProperties = def {Connect.propAuthentication = def {propAuthenticationMethod = "mqtt-haskell-unsupported"}}}

    expected :: ProtocolVersion -> ConnAckResult
    expected MQTT311 = ConnAckV311 ReturnIdentifierRejected
    expected MQTT50  = ConnAckV50 ReasonBadAuthenticationMethod

-- | With a Keep Alive of 1 second and 5 seconds without application traffic,
-- the client's PINGREQs keep the connection open, and a QoS 1 round trip
-- afterwards works. Mosquitto 2.0 allows @keepalive * 3 / 2@ in whole
-- seconds, which is one second here, so this is the strict case.
prop_keepAlive :: ProtocolVersion -> Property
prop_keepAlive version = property do
  spec "v3 MQTT-3.1.2-23, v3 §3.1.2.10, v5 MQTT-3.1.2-20"
  (granted, pings, outcome, received) <- evalIO do
    (transport, sent) <- openTransport >>= recordingTransport version
    (client, _) <- connected (guarded ((clientOf version "keepalive" transport) {optionsKeepAlive = KeepAlive 1}))
    andDisconnect client do
      granted <- subscribeTo client (plain topic AtLeastOnce :| [])
      threadDelay 5000000
      pings <- length . filter (== PingReqPacket) <$> atomically sent
      outcome <- publishTo client (message topic "alive" AtLeastOnce False)
      (granted,pings,outcome,) <$> receiveNext client
  granted === Just (Right [ReasonGrantedQoS1])
  diff pings (>=) 1
  outcome === Just (Right (Acknowledged ReasonSuccess))
  received === Just (Right (message topic "alive" AtLeastOnce False))
  where
    topic :: Text
    topic = scoped version "keepalive/t"

-- 5.0 features ----------------------------------------------------------------

-- | An empty client identifier with a clean session: the broker assigns one
-- and returns it as the Assigned Client Identifier, which the CONNACK
-- 'connect' returns carries.
prop_assignedIdentifier :: Property
prop_assignedIdentifier = property do
  spec "MQTT-3.1.3-7, v5 §3.2.2.3.7"
  connAck <- evalIO (connAckOf (anonymous MQTT50))
  connAckResult connAck === ConnAckV50 ReasonSuccess
  diff (ConnAck.propAssignedClientIdentifier (connAckProperties connAck)) (/=) ""

-- | Unlike 3.1.1, 5.0 lets a client send an empty client identifier with
-- Clean Start 0: the broker accepts it and assigns an identifier. The CONNECT
-- goes out with Clean Start 0 through 'persistentOnTheWire'; the session is
-- new, so Session Present is 0.
prop_assignedIdentifierPersistent :: Property
prop_assignedIdentifierPersistent = property do
  spec "MQTT-3.1.3-6, MQTT-3.1.3-7"
  connAck <- evalIO (connAckOf (anonymous MQTT50 . persistentOnTheWire))
  connAckResult connAck === ConnAckV50 ReasonSuccess
  connAckSessionPresent connAck === False
  diff (ConnAck.propAssignedClientIdentifier (connAckProperties connAck)) (/=) ""

-- | The CONNACK properties Mosquitto sends reach the caller: Receive Maximum
-- from @max_inflight_messages@ and Topic Alias Maximum from
-- @max_topic_alias@.
prop_connAckProperties :: Property
prop_connAckProperties = property do
  spec "v5 §3.2.2.3.3, v5 §3.2.2.3.8"
  connAck <- evalIO (connAckOf (clientOf MQTT50 "connack"))
  connAckResult connAck === ConnAckV50 ReasonSuccess
  ConnAck.propReceiveMaximum (connAckProperties connAck) === ReceiveMaximum (fromIntegral brokerInflight)
  getTopicAliasMaximum (ConnAck.propTopicAliasMaximum (connAckProperties connAck)) === fromIntegral brokerTopicAliasMaximum

-- | A session with Session Expiry Interval 2 survives an immediate
-- 'reconnect' of the same client: Session Present 1, and the subscription
-- still delivers. Four seconds after a disconnect it has expired, and a fresh
-- connect gets Session Present 0.
prop_sessionExpiry :: Property
prop_sessionExpiry = property do
  spec "v5 §3.1.2.11.2, v5 MQTT-3.2.2-4, v5 MQTT-3.1.2-23"
  (firstAck, granted, secondAck, outcome, received, thirdAck) <- evalIO do
    (first, firstAck) <- connectTo expiring
    granted <- andDisconnect first (subscribeTo first (plain topic AtLeastOnce :| []))
    (second, secondAck) <- connected (openTransport >>= guardedReconnect first . expiring)
    (outcome, received) <- andDisconnect second do
      (,) <$> publishTo second (message topic "resumed" AtLeastOnce False) <*> receiveNext second
    threadDelay 4000000
    (firstAck,granted,secondAck,outcome,received,) <$> connAckOf expiring
  connAckSessionPresent firstAck === False
  granted === Just (Right [ReasonGrantedQoS1])
  connAckSessionPresent secondAck === True
  outcome === Just (Right (Acknowledged ReasonSuccess))
  received === Just (Right (message topic "resumed" AtLeastOnce False))
  connAckSessionPresent thirdAck === False
  where
    topic :: Text
    topic = scoped MQTT50 "expiry/t"

    expiring :: Transport -> ConnectOptions
    expiring = persistentOf MQTT50 "expiry" 2

-- | A Will with Will Delay Interval 3: after an abrupt close the broker holds
-- it back, so nothing arrives within 1.5 s, and then publishes it. The dying
-- client's session lasts 60 s, since the Will is sent when the session ends
-- if that comes first.
prop_willDelay :: Property
prop_willDelay = property do
  spec "v5 §3.1.3.2.2"
  (granted, early, late) <- evalIO $
    withClient (clientOf MQTT50 "willdelay-sub") \subscriber -> do
      granted <- subscribeTo subscriber (plain topic AtLeastOnce :| [])
      (dying, _) <- connectTo dyingOptions
      transportClose (clientTransport dying)
      early <- timeout 1500000 (receive subscriber)
      late <- receiveNext subscriber
      _ <- within (disconnect dying)
      (granted, early, late) <$ cleanUp MQTT50 "willdelay-pub"
  granted === Just (Right [ReasonGrantedQoS1])
  early === Nothing
  late === Just (Right (message topic "gone" AtLeastOnce False))
  where
    topic :: Text
    topic = scoped MQTT50 "willdelay/t"

    dyingOptions :: Transport -> ConnectOptions
    dyingOptions t =
      (persistentOf MQTT50 "willdelay-pub" 60 t)
        { optionsWill = Just (messageWith def {Connect.propWillDelayInterval = WillDelayInterval 3} topic "gone" AtLeastOnce False)
        }

-- | Two members of @$share/g/...@ and six QoS 1 messages: each message is
-- delivered to exactly one member, so together they receive each once, on
-- the topic it was published to.
prop_sharedDeliversOnce :: Property
prop_sharedDeliversOnce = property do
  spec "v5 §4.8.2"
  (granted, outcomes, received) <- evalIO $
    withClient (clientOf MQTT50 "share-a") \a ->
      withClient (clientOf MQTT50 "share-b") \b ->
        withClient (clientOf MQTT50 "share-pub") \publisher -> do
          granted <- forM [a, b] \member -> subscribeTo member (shared :| [])
          outcomes <- forM payloads \p -> publishTo publisher (message topic p AtLeastOnce False)
          (granted,outcomes,) <$> ((<>) <$> drain a <*> drain b)
  granted === replicate 2 (Just (Right [ReasonGrantedQoS1]))
  outcomes === map (const (Just (Right (Acknowledged ReasonSuccess)))) payloads
  map messageTopic received === map (const (topicOf topic)) received
  sort (map (getPayload . messagePayload) received) === payloads
  where
    topic :: Text
    topic = scoped MQTT50 "share/t"

    shared :: Subscription
    shared = subscription (SharedSubscription (SharedFilter "g" (filterOf topic))) (SubscribeOptions AtLeastOnce False False SendRetainedOnSubscribe)

    payloads :: [ByteString]
    payloads = map ByteString.singleton [0x61 .. 0x66]

    drain :: Client -> IO [Message Topic PublishProperties]
    drain client = timeout 500000 (receive client) >>= maybe (pure []) \m -> (m :) <$> drain client

-- | No Local: the client's own PUBLISH is not delivered to its own
-- subscription, another client's is. The own one is published first and
-- acknowledged, so if it were delivered it would arrive first. Whether a
-- subscriber skipped for No Local counts as a match for 0x10 is not
-- specified, so its PUBACK may carry either code.
prop_noLocal :: Property
prop_noLocal = property do
  spec "MQTT-3.8.3-3"
  (granted, own, other, received) <- evalIO $
    withClient (clientOf MQTT50 "nolocal") \client ->
      withClient (clientOf MQTT50 "nolocal-other") \publisher -> do
        granted <- subscribeTo client (optioned topic (SubscribeOptions AtLeastOnce True False SendRetainedOnSubscribe) :| [])
        own <- publishTo client (message topic "own" AtLeastOnce False)
        other <- publishTo publisher (message topic "other" AtLeastOnce False)
        (granted,own,other,) <$> receiveNext client
  granted === Just (Right [ReasonGrantedQoS1])
  diff own elem [Just (Right (Acknowledged ReasonSuccess)), Just (Right (Acknowledged ReasonNoMatchingSubscribers))]
  other === Just (Right (Acknowledged ReasonSuccess))
  received === Just (Right (message topic "other" AtLeastOnce False))
  where
    topic :: Text
    topic = scoped MQTT50 "nolocal/t"

-- | Retain As Published: a retained PUBLISH forwarded live keeps RETAIN 1 for
-- a subscription with the option set, and has RETAIN 0 for one without it.
prop_retainAsPublished :: Property
prop_retainAsPublished = property do
  spec "v5 §3.8.3.1, MQTT-3.3.1-12, MQTT-3.3.1-13"
  (granted, outcome, fromKept, fromCleared) <- evalIO $
    withClient (clientOf MQTT50 "rap-kept") \kept ->
      withClient (clientOf MQTT50 "rap-cleared") \cleared ->
        withClient (clientOf MQTT50 "rap-pub") \publisher -> flip finally (clearRetained publisher topic) do
          granted <-
            sequence
              [ subscribeTo kept (optioned topic (SubscribeOptions AtLeastOnce False True SendRetainedOnSubscribe) :| []),
                subscribeTo cleared (plain topic AtLeastOnce :| [])
              ]
          outcome <- publishTo publisher (message topic "live" AtLeastOnce True)
          (granted,outcome,,) <$> receiveNext kept <*> receiveNext cleared
  granted === replicate 2 (Just (Right [ReasonGrantedQoS1]))
  outcome === Just (Right (Acknowledged ReasonSuccess))
  fromKept === Just (Right (message topic "live" AtLeastOnce True))
  fromCleared === Just (Right (message topic "live" AtLeastOnce False))
  where
    topic :: Text
    topic = scoped MQTT50 "rap/t"

-- | Retain Handling, with a retained message on the topic: 2 sends nothing at
-- subscribe; 1 sends nothing for a subscription that already exists; 0
-- sends it again; 1 sends it for a new subscription. A marker published
-- after each SUBACK shows that nothing came before it.
prop_retainHandling :: Property
prop_retainHandling = property do
  spec "v5 §3.8.3.1, MQTT-3.3.1-9, MQTT-3.3.1-10, MQTT-3.3.1-11"
  (kept, granted, first) <- evalIO $
    withClient (clientOf MQTT50 "rh-pub") \publisher ->
      withClient (clientOf MQTT50 "rh-sub") \client -> flip finally (clearRetained publisher topic) do
        kept <- publishTo publisher (message topic "kept" AtLeastOnce True)
        steps <- forM rows \(name, subscriber, subscriptions, marked) ->
          withSubscriber subscriber client \c -> do
            granted <- subscribeTo c subscriptions
            when marked (void (publishTo publisher (message marker "marker" AtLeastOnce False)))
            (granted,) . (name,) <$> receiveNext c
        pure (kept, map fst steps, map snd steps)
  kept === Just (Right (unmatched MQTT50))
  granted === map (\(_, _, subscriptions, _) -> Just (Right (replicate (length subscriptions) ReasonGrantedQoS1))) rows
  first === map (\(name, _, _, marked) -> (name, Just (Right (if marked then message marker "marker" AtLeastOnce False else message topic "kept" AtLeastOnce True)))) rows
  where
    topic, marker :: Text
    topic = scoped MQTT50 "rh/t"
    marker = scoped MQTT50 "rh/marker"

    handling :: RetainHandling -> Subscription
    handling h = optioned topic (SubscribeOptions AtLeastOnce False False h)

    -- The step, the client that subscribes (the shared one, or a new one with
    -- this name), what it subscribes to, and whether the first message after
    -- the SUBACK is the marker rather than the retained message.
    rows :: [(String, Maybe Text, NonEmpty Subscription, Bool)]
    rows =
      [ ("doNotSend", Nothing, handling DoNotSendRetained :| [plain marker AtLeastOnce], True),
        ("ifNewExisting", Nothing, handling SendRetainedIfNew :| [], True),
        ("onSubscribe", Nothing, handling SendRetainedOnSubscribe :| [], False),
        ("ifNewNew", Just "rh-new", handling SendRetainedIfNew :| [], False)
      ]

    withSubscriber :: Maybe Text -> Client -> (Client -> IO a) -> IO a
    withSubscriber Nothing client action = action client
    withSubscriber (Just name) _ action = withClient (clientOf MQTT50 name) action

-- | A SUBSCRIBE with Subscription Identifier 42: messages matching it carry
-- 42; a subscription made without one gives messages with none.
prop_subscriptionIdentifierDelivered :: Property
prop_subscriptionIdentifierDelivered = property do
  spec "MQTT-3.3.4-3"
  (granted, first, second) <- evalIO $
    withClient (clientOf MQTT50 "subid") \client -> do
      granted <-
        sequence
          [ within (subscribe client (plain tagged AtLeastOnce :| []) def {Subscribe.propSubscriptionIdentifier = identifier}),
            subscribeTo client (plain untagged AtLeastOnce :| [])
          ]
      first <- publishTo client (message tagged "tagged" AtLeastOnce False) >> receiveNext client
      second <- publishTo client (message untagged "plain" AtLeastOnce False) >> receiveNext client
      pure (granted, first, second)
  granted === replicate 2 (Just (Right [ReasonGrantedQoS1]))
  first === Just (Right (messageWith def {Publish.propSubscriptionIdentifiers = [identifier]} tagged "tagged" AtLeastOnce False))
  second === Just (Right (message untagged "plain" AtLeastOnce False))
  where
    identifier :: SubscriptionIdentifier
    identifier = SubscriptionIdentifier 42

    tagged, untagged :: Text
    tagged = scoped MQTT50 "subid/tagged"
    untagged = scoped MQTT50 "subid/plain"

-- | Two retained messages, with Message Expiry 1 and 60. After 2.5 s a new
-- subscription gets only the second, with the interval lowered by the time
-- it waited, and then a marker.
prop_retainedExpiry :: Property
prop_retainedExpiry = property do
  spec "MQTT-3.3.2-5, MQTT-3.3.2-6"
  (outcomes, granted, first, second) <- evalIO $
    withClient (clientOf MQTT50 "expire-pub") \publisher -> flip finally (mapM_ (clearRetained publisher) [short, long]) do
      outcomes <- forM [(short, 1), (long, 60)] (publishTo publisher . uncurry expiring)
      threadDelay 2500000
      withClient (clientOf MQTT50 "expire-sub") \client -> do
        granted <- subscribeTo client (plain (under prefix "+") AtLeastOnce :| [])
        _ <- publishTo publisher (message marker "marker" AtLeastOnce False)
        (outcomes,granted,,) <$> receiveNext client <*> receiveNext client
  outcomes === replicate 2 (Just (Right (unmatched MQTT50)))
  granted === Just (Right [ReasonGrantedQoS1])
  fmap (fmap withoutExpiry) first === Just (Right (message long "60" AtLeastOnce True))
  annotate (show (fmap (fmap expiryOf) first))
  fmap (fmap (maybe False (\n -> n >= 1 && n <= 58) . expiryOf)) first === Just (Right True)
  second === Just (Right (message marker "marker" AtLeastOnce False))
  where
    prefix, short, long, marker :: Text
    prefix = scoped MQTT50 "expire"
    short = under prefix "short"
    long = under prefix "long"
    marker = under prefix "marker"

    expiring :: Text -> Word32 -> Message Topic PublishProperties
    expiring topic seconds =
      messageWith def {Publish.propMessageExpiryInterval = MessageExpiryInterval seconds} topic (fromString (show seconds)) AtLeastOnce True

    expiryOf :: Message Topic PublishProperties -> Maybe Word32
    expiryOf = getMessageExpiryInterval . Publish.propMessageExpiryInterval . messageProperties

    withoutExpiry :: Message Topic PublishProperties -> Message Topic PublishProperties
    withoutExpiry m = m {messageProperties = (messageProperties m) {Publish.propMessageExpiryInterval = def}}

-- | The broker's Topic Alias Maximum lets the publisher alias its topic: the
-- first PUBLISH carries the topic and alias 1, the second only the alias.
-- The subscriber, which also offers aliases, sees the full topic both times
-- and no Topic Alias.
prop_topicAliasRoundTrip :: Property
prop_topicAliasRoundTrip = property do
  spec "v5 §3.3.2.3.4"
  (granted, outcomes, onWire, received) <- evalIO $
    withClient subscriberOptions \subscriber -> do
      granted <- subscribeTo subscriber (plain topic AtLeastOnce :| [])
      (transport, sent) <- openTransport >>= recordingTransport MQTT50
      (publisher, _) <- connected (guarded (clientOf MQTT50 "alias-pub" transport))
      outcomes <- andDisconnect publisher (forM payloads \p -> publishTo publisher (message topic p AtLeastOnce False))
      onWire <- atomically (aliasForms sent)
      (granted,outcomes,onWire,) <$> forM payloads (const (receiveNext subscriber))
  granted === Just (Right [ReasonGrantedQoS1])
  outcomes === map (const (Just (Right (Acknowledged ReasonSuccess)))) payloads
  onWire === [Publish.NamedWithAlias (topicOf topic) (TopicAlias 1), Publish.AliasOnly (TopicAlias 1)]
  received === map (\p -> Just (Right (message topic p AtLeastOnce False))) payloads
  where
    topic :: Text
    topic = scoped MQTT50 "alias/a-long-topic-name-worth-aliasing"

    payloads :: [ByteString]
    payloads = ["one", "two"]

    subscriberOptions :: Transport -> ConnectOptions
    subscriberOptions t = (clientOf MQTT50 "alias-sub" t) {optionsProperties = def {Connect.propTopicAliasMaximum = TopicAliasMaximum 4}}

    aliasForms :: STM [Packet] -> STM [Publish.PublishTopic]
    aliasForms sent = do
      packets <- sent
      pure [messageTopic (publishMessage p) | PublishPacket p <- packets]

-- | Payload Format Indicator, Content Type, Response Topic, Correlation Data
-- and User Properties, in order and with a repeated name, reach the
-- subscriber unchanged.
prop_propertiesRoundTrip :: Property
prop_propertiesRoundTrip = property do
  spec "MQTT-3.3.2-4, MQTT-3.3.2-15, MQTT-3.3.2-16, MQTT-3.3.2-17, MQTT-3.3.2-18, MQTT-3.3.2-20"
  (granted, outcome, received) <- evalIO $
    withClient (clientOf MQTT50 "props") \client -> do
      granted <- subscribeTo client (plain topic AtLeastOnce :| [])
      outcome <- publishTo client sent
      (granted,outcome,) <$> receiveNext client
  granted === Just (Right [ReasonGrantedQoS1])
  outcome === Just (Right (Acknowledged ReasonSuccess))
  received === Just (Right sent)
  where
    topic :: Text
    topic = scoped MQTT50 "props/t"

    sent :: Message Topic PublishProperties
    sent = messageWith properties topic "{}" AtLeastOnce False

    properties :: PublishProperties
    properties =
      def
        { Publish.propPayloadFormatIndicator = True,
          Publish.propContentType = Just "application/json",
          Publish.propResponseTopic = Just (topicOf (scoped MQTT50 "props/reply")),
          Publish.propCorrelationData = Just "\0\1\2corr",
          Publish.propUserProperties = [("k", "1"), ("other", "x"), ("k", "2")]
        }

-- | The CONNACK's Receive Maximum, from the broker's @max_inflight_messages@,
-- bounds the unacknowledged QoS 1 PUBLISHes. Once connected, the transport
-- holds back everything the broker sends, PUBACKs included, until released.
-- Of six publishes requested, exactly Receive Maximum go out and the rest
-- wait; after the release all six are acknowledged.
prop_receiveMaximumRespected :: Property
prop_receiveMaximumRespected = property do
  spec "MQTT-4.9.0-2"
  (limit, whileHeld, outcomes, total) <- evalIO do
    (recorded, sent) <- openTransport >>= recordingTransport MQTT50
    holding <- newIORef False
    gate <- newEmptyMVar
    (client, connAck) <- connected (guarded (clientOf MQTT50 "inflight" (heldBy holding gate recorded)))
    andDisconnect client $ flip finally (tryPutMVar gate ()) do
      writeIORef holding True
      results <- forM payloads \p -> forkPublish client (message topic p AtLeastOnce False)
      _ <- waitPending client (length payloads)
      _ <- waitUntil ((>= brokerInflight) . publishCount <$> sent)
      threadDelay 300000
      whileHeld <- publishCount <$> atomically sent
      _ <- tryPutMVar gate ()
      outcomes <- forM results (within . readMVar)
      (ConnAck.propReceiveMaximum (connAckProperties connAck),whileHeld,outcomes,) . publishCount <$> atomically sent
  limit === ReceiveMaximum (fromIntegral brokerInflight)
  whileHeld === brokerInflight
  outcomes === map (const (Just (Right (unmatched MQTT50)))) payloads
  total === length payloads
  where
    topic :: Text
    topic = scoped MQTT50 "inflight/t"

    payloads :: [ByteString]
    payloads = map ByteString.singleton [0x61 .. 0x66]

    publishCount :: [Packet] -> Int
    publishCount packets = length [() | PublishPacket _ <- packets]

    heldBy :: IORef Bool -> MVar () -> Transport -> Transport
    heldBy holding gate transport = transport {transportRecv = recv}
      where
        recv :: Int -> IO ByteString
        recv n = do
          bytes <- transportRecv transport n
          hold <- readIORef holding
          bytes <$ when hold (readMVar gate)
