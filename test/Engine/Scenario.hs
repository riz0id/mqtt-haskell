{-# LANGUAGE OverloadedStrings #-}

-- | Random event sequences for the engine model tests (WP-11).
--
-- A 'Scenario' is a protocol version and a list of 'Input's that the
-- application and the server could produce. The generator threads an engine
-- through 'step' while it builds the list, so it can pick packet identifiers
-- the engine actually uses: acknowledgements for in-flight messages, SUBACK
-- for pending SUBSCRIBEs, 'Enqueued' for delivered messages. The engine's
-- state is used only to steer generation; the invariants are checked on the
-- outputs.
--
-- Shrinking only removes inputs. A shorter list is still a valid scenario:
-- 'Tick' times stay in order, and an acknowledgement whose message was
-- removed becomes an unmatched one, which the server may also send.
module Engine.Scenario
  ( -- * Scenario
    Scenario (..),
    genScenario,
    shrinkScenario,
    showScenario,
    -- * Trace
    Trace (..),
    runScenario,
    testConfig,
    -- * Default properties
    fromEntries,
    noConnectProperties,
    noWillProperties,
    noConnAckProperties,
    noPublishProperties,
    noSubscribeProperties,
    noUnsubscribeProperties,
    noDisconnectProperties,
    noAuthProperties,
    noAckProperties
  )
where

import Data.Foldable (toList)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (fromMaybe, isJust)
import Data.Text (Text)
import Data.Word (Word32, Word64, Word8)
import Test.QuickCheck

import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Codec (DecodeError (..), ErrorClass (..))
import Network.MQTT.Codec.Property
  ( ackFromEntries,
    authFromEntries,
    connAckFromEntries,
    connectFromEntries,
    disconnectFromEntries,
    publishFromEntries,
    subscribeFromEntries,
    unsubscribeFromEntries,
    willFromEntries
  )
import Network.MQTT.Engine
  ( AuthExchange (..),
    AuthTurn (..),
    ConnState (..),
    Engine (..),
    InFlight (..),
    Negotiated (..),
    PendingAck (..),
    SessionState (sessionCleanStart, sessionExists),
    Stage (..),
    defaultEngine,
    step
  )
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.Output (Output)
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (Ack, AckProperties, SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..), AuthProperties)
import Network.MQTT.Packet.Auth qualified as A
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckProperties, ConnAckResult (..), ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as CA
import Network.MQTT.Packet.Connect (Connect (..), ConnectProperties, WillProperties)
import Network.MQTT.Packet.Connect qualified as C
import Network.MQTT.Packet.Disconnect (Disconnect (..), DisconnectProperties)
import Network.MQTT.Packet.Disconnect qualified as D
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties)
import Network.MQTT.Packet.Publish qualified as P
import Network.MQTT.Packet.Subscribe (SubscribeProperties)
import Network.MQTT.Packet.Subscribe qualified as S
import Network.MQTT.Packet.Unsubscribe (UnsubscribeProperties)
import Network.MQTT.PacketId (PacketId (..))
import Network.MQTT.Property
  ( KeepAlive (..),
    MessageExpiryInterval (..),
    PacketSize (..),
    ReceiveMaximum (..),
    SessionExpiryInterval (..),
    TopicAlias (..),
    integralToSubscriptionIdentifier
  )
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription
  ( RetainHandling (..),
    SubscribeOptions (..),
    Subscription (..)
  )
import Network.MQTT.SubscriptionFilter (SharedFilter (..), SubscriptionFilter (..), TopicFilter (..))
import Network.MQTT.TopicName (TopicName (..))

-- Scenario --------------------------------------------------------------------

-- | One test case: the connection's protocol version and the inputs, in order.
data Scenario = Scenario
  { scenarioVersion :: ProtocolVersion
    -- ^ protocol version the engine is created with
  , scenarioInputs :: [Input]
    -- ^ events from the application and the server, in order
  }
  deriving stock (Eq, Show)

-- | The configuration every scenario runs with. The ping timeout is three
-- seconds, so that the usual 'Tick' steps of up to 1.5 seconds can reach it.
-- The ping lead is 250 ms, one tick of the runtime, which is also the
-- largest step of a dense scenario (see 'genScenario').
testConfig :: Config
testConfig =
  Config
    { configPingTimeout = 3 * nanosPerSecond
    , configPingLead = 250 * nanosPerMilli
    , configCheckPayloadFormat = False
    }

-- Default properties ----------------------------------------------------------

-- | The decoded value, or an error naming the decode failure.
fromEntries :: Show e => Either e a -> a
fromEntries = either (error . show) id

-- | Each packet type's properties with every property absent, as the codec
-- decodes them.
noConnectProperties :: ConnectProperties
noConnectProperties = fromEntries (connectFromEntries [])

noWillProperties :: WillProperties
noWillProperties = fromEntries (willFromEntries [])

noConnAckProperties :: ConnAckProperties
noConnAckProperties = fromEntries (connAckFromEntries [])

noPublishProperties :: PublishProperties
noPublishProperties = fromEntries (publishFromEntries [])

noSubscribeProperties :: SubscribeProperties
noSubscribeProperties = fromEntries (subscribeFromEntries [])

noUnsubscribeProperties :: UnsubscribeProperties
noUnsubscribeProperties = fromEntries (unsubscribeFromEntries [])

noDisconnectProperties :: DisconnectProperties
noDisconnectProperties = fromEntries (disconnectFromEntries [])

noAuthProperties :: AuthProperties
noAuthProperties = fromEntries (authFromEntries [])

noAckProperties :: AckProperties
noAckProperties = fromEntries (ackFromEntries [])

-- | Up to 80 inputs, scaled by the QuickCheck size. One scenario in three is
-- dense: every 'Tick' moves time forward by at most 'configPingLead' of
-- 'testConfig', as the runtime's ticks do, so that the keep-alive gap
-- invariant applies to it. The others move time in larger steps.
genScenario :: Gen Scenario
genScenario = do
  version <- elements [MQTT311, MQTT50]
  dense <- frequency [(2, pure False), (1, pure True)]
  len <- sized (\size -> choose (0, min 80 (size + 5)))
  inputs <- go len dense version defaultEngine {engineVersion = version} 0 1
  pure (Scenario version inputs)
  where
    go :: Int -> Bool -> ProtocolVersion -> Engine -> Word64 -> Word64 -> Gen [Input]
    go 0 _ _ _ _ _ = pure []
    go n dense version engine now requestId = do
      input <- genInput dense version engine now (RequestId requestId)
      let now' = case input of
            Tick (MonoTime t) -> t
            _ -> now
          (engine', _) = step testConfig input engine
      rest <- go (n - 1) dense version engine' now' (requestId + 1)
      pure (input : rest)

-- | Remove inputs. Elements are not shrunk, so 'Tick' times stay monotone.
shrinkScenario :: Scenario -> [Scenario]
shrinkScenario (Scenario version inputs) =
  [Scenario version inputs' | inputs' <- shrinkList (const []) inputs]

-- | One numbered input per line, in a compact form.
showScenario :: Scenario -> String
showScenario (Scenario version inputs) =
  unlines (show version : zipWith line [0 :: Int ..] inputs)
  where
    line i input = "  " ++ show i ++ ": " ++ renderInput input

-- | A compact rendering of an input, for counterexamples.
renderInput :: Input -> String
renderInput input =
  case input of
    Command (CmdConnect r c) ->
      "connect " ++ req r ++ " clean=" ++ show (connectCleanStart c)
        ++ " keepAlive=" ++ show (connectKeepAlive c)
        ++ " receiveMax=" ++ show (C.propReceiveMaximum (connectProperties c))
        ++ " maxPacket=" ++ show (C.propMaximumPacketSize (connectProperties c))
        ++ " aliasMax=" ++ show (C.propTopicAliasMaximum (connectProperties c))
        ++ " method=" ++ show (C.propAuthenticationMethod (connectProperties c))
    Command (CmdPublish r m) -> "publish " ++ req r ++ " " ++ renderMessage m
    Command (CmdSubscribe r subs props) ->
      "subscribe " ++ req r ++ " " ++ show (map renderSubscription (toList subs))
        ++ " id=" ++ show (S.propSubscriptionIdentifier props)
    Command (CmdUnsubscribe r filters _) -> "unsubscribe " ++ req r ++ " " ++ show (length filters) ++ " filters"
    Command (CmdDisconnect r _) -> "disconnect " ++ req r
    Command (CmdReauthenticate r a) -> "reauthenticate " ++ req r ++ " " ++ renderAuth a
    Received packet -> "recv " ++ renderPacket packet
    Malformed err -> "malformed " ++ show (decodeErrorClass err)
    Tick (MonoTime t) -> "tick " ++ show t ++ "ns"
    TransportFailed _ -> "transport failed"
    Enqueued p -> "enqueued " ++ pidText p
    AuthAnswer a -> "auth answer " ++ renderAuth a
    AuthFailed _ -> "auth failed"
    Oversized -> "oversized"
    ReadPaused -> "read paused"
    ReadResumed -> "read resumed"
  where
    req (RequestId r) = "r" ++ show r

-- | A compact rendering of a packet.
renderPacket :: Packet -> String
renderPacket packet =
  case packet of
    ConnAckPacket ca ->
      "CONNACK sp=" ++ show (connAckSessionPresent ca) ++ " " ++ show (connAckResult ca)
        ++ " receiveMax=" ++ show (CA.propReceiveMaximum (connAckProperties ca))
        ++ " maxQoS=" ++ show (CA.propMaximumQoS (connAckProperties ca))
        ++ " retain=" ++ show (CA.propRetainAvailable (connAckProperties ca))
        ++ " maxPacket=" ++ show (CA.propMaximumPacketSize (connAckProperties ca))
        ++ " aliasMax=" ++ show (CA.propTopicAliasMaximum (connAckProperties ca))
        ++ " wildcard=" ++ show (CA.propWildcardSubscriptionAvailable (connAckProperties ca))
        ++ " subId=" ++ show (CA.propSubscriptionIdentifierAvailable (connAckProperties ca))
        ++ " shared=" ++ show (CA.propSharedSubscriptionAvailable (connAckProperties ca))
        ++ " method=" ++ show (CA.propAuthenticationMethod (connAckProperties ca))
    PublishPacket p ->
      "PUBLISH dup=" ++ show (publishDup p) ++ " id=" ++ maybe "-" pidText (publishPacketId p)
        ++ " " ++ renderMessage (publishMessage p)
    PubAckPacket a -> "PUBACK " ++ ack a
    PubRecPacket a -> "PUBREC " ++ ack a
    PubRelPacket a -> "PUBREL " ++ ack a
    PubCompPacket a -> "PUBCOMP " ++ ack a
    SubAckPacket s -> "SUBACK " ++ pidText (ackPacketId s) ++ " " ++ show (map getReasonCode (toList (ackReason s)))
    UnsubAckPacket u -> "UNSUBACK " ++ pidText (ackPacketId u) ++ " " ++ show (map getReasonCode (toList (ackReason u)))
    PingRespPacket -> "PINGRESP"
    DisconnectPacket d -> "DISCONNECT " ++ show (getReasonCode (disconnectReason d))
    AuthPacket a -> "AUTH " ++ renderAuth a
    other -> show other
  where
    ack a = pidText (ackPacketId a) ++ " rc=" ++ show (getReasonCode (ackReason a))

-- | A filter and its options, as filter:QoS plus nl, rap and rh<n> flags.
renderSubscription :: Subscription -> String
renderSubscription (Subscription filt o) =
  name ++ ":" ++ show (fromEnum (subOptMaxQoS o))
    ++ (if subOptNoLocal o then " nl" else "")
    ++ (if subOptRetainAsPublished o then " rap" else "")
    ++ " rh" ++ show (fromEnum (subOptRetainHandling o))
  where
    name = case filt of
      PlainFilter (TopicFilter f) -> show f
      SharedSubscription (SharedFilter g (TopicFilter f)) -> show ("$share/" <> g <> "/" <> f)

-- | An AUTH's reason code and Authentication Method.
renderAuth :: Auth -> String
renderAuth a =
  "rc=" ++ show (getReasonCode (authReason a))
    ++ " method=" ++ show (A.propAuthenticationMethod (authProperties a))

renderMessage :: Message PublishProperties -> String
renderMessage m =
  show (getTopicName (messageTopic m)) ++ " " ++ show (messageQoS m)
    ++ (if messageRetain m then " retain" else "")
    ++ (case P.propTopicAlias (messageProperties m) of NoTopicAlias -> ""; TopicAlias a -> " alias=" ++ show a)
    ++ maybe "" ((" expiry=" ++) . show) (getMessageExpiryInterval (P.propMessageExpiryInterval (messageProperties m)))

pidText :: PacketId -> String
pidText (PacketId p) = show p

-- Trace -----------------------------------------------------------------------

-- | One input and what the engine did with it.
data Trace = Trace
  { traceInput :: Input
    -- ^ the input fed to 'step'
  , traceOutputs :: [Output]
    -- ^ the outputs 'step' returned, in order
  , traceEngine :: Engine
    -- ^ the engine after the step
  }

-- | Thread a fresh engine through 'step' and collect every output.
runScenario :: Scenario -> [Trace]
runScenario (Scenario version inputs) = go defaultEngine {engineVersion = version} inputs
  where
    go _ [] = []
    go engine (input : rest) =
      let (engine', outputs) = step testConfig input engine
       in Trace input outputs engine' : go engine' rest

-- | The next input, weighted by the engine's connection state. A connected
-- engine is sometimes told that the runtime stopped reading, and then that
-- it reads again. In a dense
-- scenario, 'Tick' steps are at most 'configPingLead' (see 'genTick'), and
-- a connected engine gets many more of them, so that silences long enough
-- for a PINGREQ occur.
genInput :: Bool -> ProtocolVersion -> Engine -> Word64 -> RequestId -> Gen Input
genInput dense version engine now requestId =
  case engineConnState engine of
    Connected ->
      frequency
        [ (8, Command <$> genPublish requestId)
        , (2, Command <$> genSubscribe version requestId)
        , (2, Command <$> genUnsubscribe version requestId)
        , (1, Command . CmdDisconnect requestId <$> genDisconnect)
        , (1, Command <$> genConnect version requestId)
        , (6, Received <$> genInboundPublish engine)
        , (4, Received . PubAckPacket <$> genAck awaitingPuback)
        , (4, Received . PubRecPacket <$> genPubRec)
        , (4, Received . PubCompPacket <$> genAck awaitingPubcomp)
        , (3, Received . PubRelPacket <$> genAck (toList (engineInboundQoS2 engine)))
        , (2, Received <$> genSubAck)
        , (2, Received <$> genUnsubAck)
        , (1, pure (Received PingRespPacket))
        , (1, Received <$> genConnAck version engine)
        , (if version == MQTT50 then 1 else 0, Received <$> genServerDisconnect)
        , (if dense then 60 else 4, genTick dense now)
        , (6, Enqueued <$> pickId awaitingEnqueue)
        , (1, pure (TransportFailed (userError "transport")))
        , (1, Malformed <$> genDecodeError)
        , (1, pure Oversized)
        , (if paused then 4 else 1, pure (if paused then ReadResumed else ReadPaused))
        , (if hasMethod && not running then 4 else 1, Command <$> genReauth requestId)
        , (auth50 (if running && not pending then 10 else 1), Received <$> genServerAuth engine)
        , (if pending then 10 else 1, genAuthAnswer engine)
        , (1, pure (AuthFailed "handler failed"))
        ]
    Connecting ->
      frequency
        [ (10, Received <$> genConnAck version engine)
        , (auth50 (if running && not pending then 10 else 1), Received <$> genServerAuth engine)
        , (if pending then 10 else 1, genAuthAnswer engine)
        , (1, pure (AuthFailed "handler failed"))
        , (1, Command <$> genReauth requestId)
        , (1, Received <$> genInboundPublish engine)
        , (1, Received . PubAckPacket <$> genAck awaitingPuback)
        , (2, Command <$> genPublish requestId)
        , (1, Command <$> genSubscribe version requestId)
        , (1, pure (Command (CmdDisconnect requestId disconnect)))
        , (1, Command <$> genConnect version requestId)
        , (2, genTick dense now)
        , (1, pure (TransportFailed (userError "transport")))
        , (1, Malformed <$> genDecodeError)
        , (1, pure Oversized)
        ]
    _ ->
      frequency
        [ (10, Command <$> genConnect version requestId)
        , (2, Command <$> genPublish requestId)
        , (1, Command <$> genSubscribe version requestId)
        , (1, pure (Command (CmdDisconnect requestId disconnect)))
        , (1, Received <$> genConnAck version engine)
        , (1, Received <$> genInboundPublish engine)
        , (2, genTick dense now)
        , (1, Enqueued <$> pickId awaitingEnqueue)
        , (1, pure (TransportFailed (userError "transport")))
        , (1, genAuthAnswer engine)
        , (1, Command <$> genReauth requestId)
        ]
  where
    -- AUTH from the server exists only on 5.0; the codec rejects it on 3.1.1.
    auth50 n = if version == MQTT50 then n else 0
    -- Steer towards complete exchanges: the server's AUTH while one runs,
    -- the handler's answer while a challenge is pending.
    hasMethod = isJust (negotiatedAuthMethod (engineNegotiated engine))
    running = engineAuthExchange engine /= NoExchange
    -- A pause of the runtime's reader mostly ends soon.
    paused = engineReadPaused engine
    pending = case engineAuthExchange engine of
      Exchange _ HandlerTurn -> True
      _ -> False

    inFlight :: [InFlight]
    inFlight = toList (engineInFlight engine)

    awaitingPuback, awaitingPubrec, awaitingPubcomp :: [PacketId]
    awaitingPuback = [flightPacketId f | f <- inFlight, AwaitingPuback {} <- [flightStage f]]
    awaitingPubrec = [flightPacketId f | f <- inFlight, AwaitingPubrec {} <- [flightStage f]]
    awaitingPubcomp = [flightPacketId f | f <- inFlight, AwaitingPubcomp <- [flightStage f]]

    awaitingSuback, awaitingUnsuback :: [(PacketId, Int)]
    awaitingSuback =
      [ (flightPacketId f, count)
      | f <- inFlight
      , AwaitingSuback count <- [flightStage f]
      ]
    awaitingUnsuback =
      [ (flightPacketId f, count)
      | f <- inFlight
      , AwaitingUnsuback count <- [flightStage f]
      ]
    awaitingEnqueue =
      [pendingPacketId a | a <- toList (engineAckQueue engine), pendingAwaiting a]

    disconnect = Disconnect {disconnectReason = ReasonCode 0, disconnectProperties = noDisconnectProperties}

    -- On 5.0 our DISCONNECT sometimes sets a Session Expiry Interval, which
    -- the engine refuses after a CONNECT with 0 (v5 §3.14.2.2.2).
    genDisconnect :: Gen Disconnect
    genDisconnect
      | version == MQTT50 = do
          interval <- elements [Nothing, Just SessionEndsOnClose, Just (SessionExpiryInterval 600)]
          pure disconnect {disconnectProperties = noDisconnectProperties {D.propSessionExpiryInterval = interval}}
      | otherwise = pure disconnect

    genPubRec = do
      a <- genAck awaitingPubrec
      -- On 5.0 a PUBREC with a reason of 0x80 or more ends the message (v5
      -- §4.3.3). A 3.1.1 PUBREC has no reason code.
      code <-
        if version == MQTT50
          then frequency [(5, pure 0x00), (1, pure 0x80)]
          else pure 0x00
      pure a {ackReason = ReasonCode code}

    -- One reason code per filter most of the time, sometimes one too few or
    -- one too many, which is a Protocol Error (plan §5.3). A SUBACK has at
    -- least one (v5 [MQTT-3.9.3-1]). The codes mix grants and failures, 0x8F,
    -- 0x9E, 0xA1 and 0xA2 included (v5 §3.9.3).
    genSubAck = do
      (p, n) <- pickRequest awaitingSuback
      reasons <- genReasons n [0x00, 0x01, 0x02, 0x80, 0x87, 0x8F, 0x9E, 0xA1, 0xA2]
      pure (SubAckPacket SomeAck {ackPacketId = p, ackReason = reasons, ackProperties = noAckProperties})

    -- A 3.1.1 UNSUBACK has no reason codes (v3 §3.11.3), so it carries the
    -- single 0x00 the codec decodes it with; a 5.0 one has one per filter,
    -- with the same off-by-one mistakes as SUBACK (v5 §3.11.3).
    genUnsubAck = do
      (p, n) <- pickRequest awaitingUnsuback
      reasons <- case version of
        MQTT311 -> pure (ReasonCode 0 :| [])
        MQTT50 -> genReasons n [0x00, 0x11, 0x80, 0x87, 0x8F]
      pure (UnsubAckPacket SomeAck {ackPacketId = p, ackReason = reasons, ackProperties = noAckProperties})

    genReasons n codes = do
      count <- frequency [(6, pure n), (1, pure (max 1 (n - 1))), (1, pure (n + 1))]
      (:|) <$> code <*> vectorOf (count - 1) code
      where
        code = ReasonCode <$> elements codes

-- | A pending request's packet identifier and filter count most of the time,
-- otherwise any small identifier with one to three filters.
pickRequest :: [(PacketId, Int)] -> Gen (PacketId, Int)
pickRequest [] = (,) <$> anyId <*> choose (1, 3)
pickRequest candidates = frequency [(4, elements candidates), (1, (,) <$> anyId <*> choose (1, 3))]

-- | A packet identifier from the candidates most of the time, otherwise any
-- small one, so unmatched and colliding identifiers also occur.
pickId :: [PacketId] -> Gen PacketId
pickId [] = anyId
pickId candidates = frequency [(4, elements candidates), (1, anyId)]

anyId :: Gen PacketId
anyId = PacketId <$> choose (1, 4)

genAck :: [PacketId] -> Gen Ack
genAck candidates = do
  p <- pickId candidates
  pure SomeAck {ackPacketId = p, ackReason = ReasonCode 0, ackProperties = noAckProperties}

-- | Time moves forward, mostly by 0 to 1.5 seconds, sometimes by up to 6
-- seconds, so that Message Expiry Intervals of a few seconds run out while a
-- publish waits or before it is resent (v5 §3.3.2.3.3). When dense, time
-- moves by 0 to 250 ms, at most 'configPingLead', as the runtime's ticks do.
genTick :: Bool -> Word64 -> Gen Input
genTick dense now = do
  delta <-
    if dense
      then choose (0, 250)
      else frequency [(6, choose (0, 1500)), (1, choose (1500, 6000))]
  pure (Tick (MonoTime (now + delta * nanosPerMilli)))

-- | CONNECT, clean or not. A 5.0 CONNECT sometimes carries our own Receive
-- Maximum (1 to 4, never 0, v5 §3.1.2.11.3), Maximum Packet Size (v5
-- §3.1.2.11.4), Topic Alias Maximum (0 to 3, v5 §3.1.2.11.5), and the
-- Authentication Method "M" (v5 §3.1.2.11.9), which starts the AUTH exchange
-- (v5 §4.12).
genConnect :: ProtocolVersion -> RequestId -> Gen Command
genConnect version requestId = do
  clean <- arbitrary
  keepAlive <- KeepAlive <$> elements [0, 1, 2]
  properties <-
    case version of
      MQTT311 -> pure noConnectProperties
      MQTT50 -> do
        receiveMaximum <- frequency [(2, pure (C.propReceiveMaximum noConnectProperties)), (1, ReceiveMaximum <$> choose (1, 4))]
        maximumPacketSize <- frequency [(2, pure PacketSizeUnspecified), (1, PacketSize <$> choose (16, 4096))]
        topicAliasMaximum <- frequency [(1, pure 0), (2, choose (0, 3))]
        method <- elements ["", "M"]
        -- Mostly a session that outlives the connection, so resumes are common;
        -- sometimes none, so the session ends with the connection.
        sessionExpiry <- frequency [(2, pure SessionEndsOnClose), (3, SessionExpiryInterval <$> choose (1, 600))]
        pure
          noConnectProperties
            { C.propReceiveMaximum = receiveMaximum
            , C.propMaximumPacketSize = maximumPacketSize
            , C.propTopicAliasMaximum = topicAliasMaximum
            , C.propAuthenticationMethod = method
            , C.propSessionExpiryInterval = sessionExpiry
            }
  pure
    ( CmdConnect
        requestId
        Connect
          { connectVersion = version
          , connectCleanStart = clean
          , connectKeepAlive = keepAlive
          , connectClientId = ClientId "c"
          , connectWill = Nothing
          , connectUserName = Nothing
          , connectPassword = Nothing
          , connectProperties = properties
          }
    )

-- | A publish request. Now and then the message carries its own Topic
-- Alias, which the engine refuses. About a third carry a Message Expiry
-- Interval of 0 to 5 seconds (v5 §3.3.2.3.3), short enough for 'genTick' to
-- run it out.
genPublish :: RequestId -> Gen Command
genPublish requestId = do
  message <- genMessage
  callerAlias <- frequency [(15, pure False), (1, pure True)]
  expiry <- frequency [(2, pure Nothing), (1, Just <$> choose (0, 5))]
  let properties = (messageProperties message) {P.propMessageExpiryInterval = MessageExpiryInterval expiry}
  pure
    ( CmdPublish
        requestId
        message
          { messageProperties =
              if callerAlias then properties {P.propTopicAlias = TopicAlias 1} else properties
          }
    )

-- | A message on one of three topics, so that a small Topic Alias Maximum
-- runs out of aliases.
genMessage :: Gen (Message PublishProperties)
genMessage = do
  qos <- elements [AtMostOnce, AtLeastOnce, ExactlyOnce]
  topic <- elements ["a", "b/c", "d/e/f"]
  retain <- frequency [(5, pure False), (1, pure True)]
  pure
    Message
      { messageTopic = TopicName topic
      , messagePayload = Payload ""
      , messageQoS = qos
      , messageRetain = retain
      , messageProperties = noPublishProperties
      }

-- | A subscribe request with one to three filters. On 5.0 the options are
-- random (v5 §3.8.3.1), a filter is sometimes shared, and the properties
-- sometimes carry a Subscription Identifier from 1 to 268,435,455 (v5
-- §3.8.2.1.2). A shared filter with No Local is refused (v5
-- [MQTT-3.8.3-4]). On 3.1.1 No Local is rarely set, and refused.
genSubscribe :: ProtocolVersion -> RequestId -> Gen Command
genSubscribe version requestId = do
  n <- choose (0, 2)
  subscriptions <- (:|) <$> genSubscription <*> vectorOf n genSubscription
  properties <- case version of
    MQTT311 -> pure noSubscribeProperties
    MQTT50 ->
      (\subId -> noSubscribeProperties {S.propSubscriptionIdentifier = subId})
        <$> frequency
          [ (6, pure Nothing)
          , (4, integralToSubscriptionIdentifier <$> choose (1, 268435455 :: Word32))
          ]
  pure (CmdSubscribe requestId subscriptions properties)
  where
    genSubscription = do
      filt <- case version of
        MQTT311 -> elements plainFilters
        MQTT50 -> frequency [(3, elements plainFilters), (1, pure sharedA)]
      qos <- elements [AtMostOnce, AtLeastOnce, ExactlyOnce]
      options <- case version of
        MQTT311 -> do
          noLocal <- frequency [(15, pure False), (1, pure True)]
          pure (SubscribeOptions qos noLocal False SendRetainedOnSubscribe)
        MQTT50 -> do
          noLocal <- frequency [(3, pure False), (1, pure True)]
          SubscribeOptions qos noLocal <$> arbitrary <*> elements [minBound .. maxBound]
      pure (Subscription filt options)

-- | An unsubscribe request with one to three filters.
genUnsubscribe :: ProtocolVersion -> RequestId -> Gen Command
genUnsubscribe version requestId = do
  n <- choose (0, 2)
  let pool = case version of
        MQTT311 -> plainFilters
        MQTT50 -> sharedA : plainFilters
  filters <- (:|) <$> elements pool <*> vectorOf n (elements pool)
  pure (CmdUnsubscribe requestId filters noUnsubscribeProperties)

-- | Plain filters, with and without wildcards.
plainFilters :: [SubscriptionFilter]
plainFilters = [PlainFilter (TopicFilter "a/#"), PlainFilter (TopicFilter "a/b"), PlainFilter (TopicFilter "+")]

-- | A shared subscription (v5 §4.8.2).
sharedA :: SubscriptionFilter
sharedA = SharedSubscription (SharedFilter "g" (TopicFilter "a/#"))

-- | CONNACK, usually accepting; a 5.0 one that does not accept is sometimes
-- a reason code from 0x01 to 0x7F. Session Present is mostly 1 after a
-- CONNECT with Clean Start 0 from an engine that holds session state, and
-- mostly 0 otherwise, but not always, so the close on a mismatch (after a
-- clean start, or with no session state, v5 [MQTT-3.2.2-4]) is exercised
-- while most scenarios still get a connection open. A 5.0
-- CONNACK sometimes carries the server's limits (v5 §3.2.2.3), always with
-- values the specification allows: Receive Maximum is never 0 and Maximum QoS
-- is 0 or 1, since anything else is a Protocol Error. After a CONNECT with an
-- Authentication Method, the CONNACK mostly carries the same method and
-- sometimes none, which is a Protocol Error on success (v5 [MQTT-4.12.0-5]).
genConnAck :: ProtocolVersion -> Engine -> Gen Packet
genConnAck version engine = do
  limits <-
    case version of
      MQTT311 -> pure noConnAckProperties
      MQTT50 -> frequency [(1, pure noConnAckProperties), (3, genServerLimits)]
  method <-
    case negotiatedAuthMethod (engineNegotiated engine) of
      Nothing -> pure ""
      Just m -> frequency [(6, pure m), (1, pure "")]
  let properties = limits {CA.propAuthenticationMethod = method}
  ok <- frequency [(8, pure True), (1, pure False)]
  present <-
    if sessionCleanStart (engineSession engine) || not (sessionExists (engineSession engine))
      then frequency [(9, pure False), (1, pure True)]
      else frequency [(3, pure True), (1, pure False)]
  -- A refused 5.0 CONNACK is sometimes 0x01 to 0x7F, which is not a Connect
  -- Reason Code and closes as a Protocol Error ([MQTT-3.2.2-8]).
  refusal <- frequency [(2, pure 0x88), (1, choose (0x01, 0x7F))]
  let result = case (version, ok) of
        (MQTT311, True) -> ConnAckV311 ReturnAccepted
        (MQTT311, False) -> ConnAckV311 ReturnServerUnavailable
        (MQTT50, True) -> ConnAckV50 (ReasonCode 0x00)
        (MQTT50, False) -> ConnAckV50 (ReasonCode refusal)
  pure
    ( ConnAckPacket
        ConnAck
          { connAckSessionPresent = ok && present
          , connAckResult = result
          , connAckProperties = properties
          }
    )

-- | CONNACK properties with each limit present about half the time. Receive
-- Maximum is small, so the send quota runs out; Maximum Packet Size is
-- sometimes small enough to refuse some of the generated PUBLISH and
-- SUBSCRIBE packets (8 bytes and up), but never below the 6 bytes of the
-- largest acknowledgement or DISCONNECT the engine sends. Maximum QoS is 0
-- or 1 when present (v5 §3.2.2.3.4). A Session Expiry Interval, when present,
-- is 0 or 600 and replaces the CONNECT's (v5 §3.2.2.3.2), and a Server Keep
-- Alive may be 0. The wildcard, Subscription Identifier
-- and shared subscription availability flags are 0 or 1 when present (v5
-- §3.2.2.3.11 to §3.2.2.3.13); the engine refuses a SUBSCRIBE that uses what
-- is turned off.
genServerLimits :: Gen ConnAckProperties
genServerLimits = do
  receiveMaximum <- frequency [(1, pure (CA.propReceiveMaximum noConnAckProperties)), (3, ReceiveMaximum <$> choose (1, 3))]
  maximumQoS <- orAbsent ExactlyOnce (elements [AtMostOnce, AtLeastOnce])
  retainAvailable <- orAbsent True arbitrary
  keepAlive <- orAbsent Nothing (Just . KeepAlive <$> elements [0, 1, 2])
  sessionExpiry <- frequency [(3, pure Nothing), (1, Just <$> elements [SessionEndsOnClose, SessionExpiryInterval 600])]
  topicAliasMaximum <- orAbsent 0 (choose (1, 4))
  maximumPacketSize <- orAbsent PacketSizeUnspecified (PacketSize <$> oneof [choose (8, 12), choose (64, 4096)])
  wildcardAvailable <- orAbsent True arbitrary
  subIdAvailable <- orAbsent True arbitrary
  sharedAvailable <- orAbsent True arbitrary
  pure
    noConnAckProperties
      { CA.propReceiveMaximum = receiveMaximum
      , CA.propMaximumQoS = maximumQoS
      , CA.propRetainAvailable = retainAvailable
      , CA.propServerKeepAlive = keepAlive
      , CA.propSessionExpiryInterval = sessionExpiry
      , CA.propTopicAliasMaximum = topicAliasMaximum
      , CA.propMaximumPacketSize = maximumPacketSize
      , CA.propWildcardSubscriptionAvailable = wildcardAvailable
      , CA.propSubscriptionIdentifierAvailable = subIdAvailable
      , CA.propSharedSubscriptionAvailable = sharedAvailable
      }
  where
    -- The property's default, which the codec decodes an absent one to, or
    -- a value from the generator.
    orAbsent :: a -> Gen a -> Gen a
    orAbsent absent gen = frequency [(1, pure absent), (1, gen)]

-- | A PUBLISH from the server at any QoS. QoS 2 identifiers repeat pending
-- ones often, to exercise the duplicate rule. DUP is random: the engine must
-- not copy it.
--
-- On 5.0 about half carry a Topic Alias (v5 §3.3.2.3.4): mostly within our
-- Topic Alias Maximum, sometimes one above it. An aliased PUBLISH has an
-- empty topic half the time, so it uses a mapping the server may or may not
-- have defined.
genInboundPublish :: Engine -> Gen Packet
genInboundPublish engine = do
  plain <- genMessage
  alias <-
    if engineVersion engine == MQTT50
      then
        frequency
          [ (4, pure Nothing)
          , (4, Just <$> choose (1, max 1 ourMax))
          , (1, pure (Just (ourMax + 1)))
          ]
      else pure Nothing
  emptyTopic <- arbitrary
  let message = case alias of
        Nothing -> plain
        Just a ->
          plain
            { messageTopic = if emptyTopic then TopicName "" else messageTopic plain
            , messageProperties = noPublishProperties {P.propTopicAlias = TopicAlias a}
            }
  dup <- arbitrary
  packetId <- case messageQoS message of
    AtMostOnce -> pure Nothing
    _ -> Just <$> pickId (toList (engineInboundQoS2 engine))
  pure
    ( PublishPacket
        Publish
          { publishDup = dup && isJust packetId
          , publishPacketId = packetId
          , publishMessage = message
          }
    )
  where
    ourMax = negotiatedReceiveAliasMax (engineNegotiated engine)

-- | A DISCONNECT from the server: normal, Session taken over, or a redirection,
-- 0x9C or 0x9D, sometimes with a Server Reference (v5 §4.11).
genServerDisconnect :: Gen Packet
genServerDisconnect = do
  code <- elements [0x00, 0x8E, 0x9C, 0x9D :: Word8]
  reference <- elements ["", "other:1883"]
  let properties
        | code >= 0x9C = noDisconnectProperties {D.propServerReference = reference}
        | otherwise = noDisconnectProperties
  pure (DisconnectPacket Disconnect {disconnectReason = ReasonCode code, disconnectProperties = properties})

-- | A re-authentication request. Its method is any, since the engine puts
-- the CONNECT's in its place (v5 [MQTT-4.12.1-1]).
genReauth :: RequestId -> Gen Command
genReauth requestId = do
  method <- elements [Nothing, Just "M", Just "N"]
  pure (CmdReauthenticate requestId (authWith 0x19 method))

-- | An AUTH from the server: mostly with the CONNECT's method ("M" when it
-- had none), sometimes with another or none; mostly Continue authentication,
-- sometimes Success, rarely Re-authenticate, which only a client sends (v5
-- §3.15.2.1).
genServerAuth :: Engine -> Gen Packet
genServerAuth engine = do
  method <- frequency [(5, pure (Just own)), (1, pure (Just "N")), (1, pure Nothing)]
  code <- frequency [(4, pure 0x18), (2, pure 0x00), (1, pure 0x19)]
  pure (AuthPacket (authWith code method))
  where
    own = fromMaybe "M" (negotiatedAuthMethod (engineNegotiated engine))

-- | The authentication handler's answer, mostly with the CONNECT's method,
-- sometimes with another or none.
genAuthAnswer :: Engine -> Gen Input
genAuthAnswer engine = do
  method <- frequency [(5, pure (negotiatedAuthMethod (engineNegotiated engine))), (1, pure (Just "N")), (1, pure Nothing)]
  pure (AuthAnswer (authWith 0x18 method))

-- | An AUTH with this reason code and Authentication Method, and some
-- Authentication Data.
authWith :: Word8 -> Maybe Text -> Auth
authWith code method =
  Auth
    { authReason = ReasonCode code
    , authProperties = noAuthProperties {A.propAuthenticationMethod = fromMaybe "" method, A.propAuthenticationData = "d"}
    }

genDecodeError :: Gen DecodeError
genDecodeError = do
  cls <- elements [MalformedPacket, ProtocolError]
  pure DecodeError {decodeErrorClass = cls, decodeErrorDetail = "generated"}

-- | Nanoseconds in a second.
nanosPerSecond :: Word64
nanosPerSecond = 1000000000

-- | Nanoseconds in a millisecond.
nanosPerMilli :: Word64
nanosPerMilli = 1000000
