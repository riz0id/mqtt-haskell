{-# LANGUAGE OverloadedStrings #-}

-- | The engine harness: inputs run through 'step' at their times, what each
-- step did, the handshake that opens a connection, and the renderings and
-- assertions engine failures are reported with.
module Test.Engine
  ( -- * Running
    testConfig,
    Timed (..),
    at,
    tickAt,
    fresh,
    Trace (..),
    run,
    runFrom,
    runWith,
    finalEngine,
    -- * Handshake
    connectFor,
    connAckFor,
    acceptFor,
    opening,
    connected,
    connectedBy,
    -- * Builders
    persistent,
    accepting,
    ackOf,
    outbound,
    inbound,
    -- * Observers
    sent,
    completed,
    closed,
    delivered,
    challenged,
    closeCode,
    -- * Assertions
    sendsNothing,
    failsLocally,
    refuses,
    disconnectsThenCloses,
    -- * Rendering
    renderTraces,
    renderTrace,
    renderInput,
    renderOutput,
    renderPacket,
  )
where

import Control.DeepSeq (NFData)
import Control.Monad (guard)
import Data.Default (def)
import Data.Foldable (toList)
import Data.List (mapAccumL)
import Data.Maybe (mapMaybe)
import Data.Word (Word16, Word64, Word8)
import GHC.Generics (Generic)
import GHC.Stack (HasCallStack, withFrozenCallStack)
import Hedgehog (MonadTest, (===))
import Nanotime (MonoTime (..), timeDeltaFromNanos)
import Numeric (showHex)
import Test.Vectors (named)

import Network.MQTT.Codec (decodeErrorReason)
import Network.MQTT.Core (ClientId (..), PacketId (..), ProtocolVersion (..),
                          QoS (..))
import Network.MQTT.Diagnostics (protocolErrorReason, protocolErrorText)
import Network.MQTT.Engine (Engine (..), defaultEngine, step)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Outcome (LocalError, Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Engine.State (disconnectWith)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckProperties,
                                    ConnAckResult (..), ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties,
                                    PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.Packet.Subscribe qualified as Subscribe
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..))
import Network.MQTT.Property (Authentication (..), KeepAlive (..),
                              MessageExpiryInterval (..),
                              SessionExpiryInterval (..),
                              SubscriptionIdentifier (NoSubscriptionIdentifier),
                              TopicAlias (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (SharedFilter (..), SubscribeOptions (..),
                                  Subscription (..), SubscriptionFilter (..))
import Network.MQTT.Topic (Topic, renderTopicFilter, renderTopicName)
import Test.Gen.Packet (message)

-- Running ---------------------------------------------------------------------

-- | The configuration every engine test runs with. The ping timeout is three
-- seconds, so steps of up to 1.5 seconds can reach it. The ping lead is
-- 250 ms, one tick of the runtime.
testConfig :: Config
testConfig =
  Config
    { configPingTimeout = timeDeltaFromNanos (3 * nanosPerSecond),
      configPingLead = timeDeltaFromNanos (250 * nanosPerMilli),
      configCheckPayloadFormat = False
    }

-- | An input and the time it is stepped at.
data Timed = Timed
  { timedAt    :: MonoTime,
    timedInput :: Input
  }
  deriving stock (Eq, Generic, Show)
  deriving anyclass (NFData)

-- | These inputs, in order, all at this many milliseconds.
at :: Word64 -> [Input] -> [Timed]
at ms = map (Timed (MonoTime (ms * nanosPerMilli)))

-- | A 'Tick' at this many milliseconds.
tickAt :: Word64 -> Timed
tickAt ms = Timed (MonoTime (ms * nanosPerMilli)) Tick

-- | A new engine for the version.
fresh :: ProtocolVersion -> Engine
fresh version = defaultEngine {engineVersion = version}

-- | One step: the engine before it, the input at its time, the outputs in
-- order, and the engine after it.
data Trace = Trace
  { traceTime    :: MonoTime,
    traceInput   :: Input,
    traceBefore  :: Engine,
    traceOutputs :: [Output],
    traceEngine  :: Engine
  }
  deriving stock (Generic)
  deriving anyclass (NFData)

-- | Run the inputs through a fresh engine for the version.
run :: ProtocolVersion -> [Timed] -> [Trace]
run version = runFrom (fresh version)

-- | Run the inputs through this engine.
runFrom :: Engine -> [Timed] -> [Trace]
runFrom = runWith testConfig

-- | Run the inputs through this engine with this configuration.
runWith :: Config -> Engine -> [Timed] -> [Trace]
runWith config engine = snd . mapAccumL stepped engine
  where
    stepped :: Engine -> Timed -> (Engine, Trace)
    stepped before (Timed now input) = (engine', Trace now input before outputs engine')
      where
        (engine', outputs) = step config now input before

-- | The engine after the steps, or this one when there are none.
finalEngine :: Engine -> [Trace] -> Engine
finalEngine = foldl' (\_ t -> traceEngine t)

-- Handshake -------------------------------------------------------------------

-- | A clean CONNECT with Keep Alive 0, ClientId @c@ and no properties.
connectFor :: ProtocolVersion -> Connect
connectFor version =
  Connect
    { connectVersion = version,
      connectCleanStart = True,
      connectKeepAlive = KeepAliveDisabled,
      connectClientId = ClientId "c",
      connectWill = Nothing,
      connectUserName = Nothing,
      connectPassword = Nothing,
      connectProperties = def
    }

-- | A CONNACK that accepts, with Session Present 0 and no properties.
connAckFor :: ProtocolVersion -> ConnAck
connAckFor version = acceptFor (connectFor version)

-- | The CONNACK that accepts this CONNECT, with Session Present 0 and, on
-- 5.0, the CONNECT's Authentication Method (v5 [MQTT-4.12.0-5]).
acceptFor :: Connect -> ConnAck
acceptFor connect =
  ConnAck
    { connAckSessionPresent = False,
      connAckResult = case connectVersion connect of
        MQTT311 -> ConnAckV311 ReturnAccepted
        MQTT50  -> ConnAckV50 (ReasonCode 0x00),
      connAckProperties =
        def {ConnAck.propAuthentication = def {propAuthenticationMethod = propAuthenticationMethod (Connect.propAuthentication (connectProperties connect))}}
    }

-- | The CONNECT command, as request 0, and the CONNACK, both at time 0.
opening :: Connect -> ConnAck -> [Timed]
opening connect connAck = at 0 [Command (CmdConnect (RequestId 0) connect), Received (ConnAckPacket connAck)]

-- | A fresh engine connected by 'connectFor' and 'connAckFor' at time 0.
connected :: ProtocolVersion -> Engine
connected version = connectedBy (connectFor version) (connAckFor version)

-- | A fresh engine after this CONNECT and CONNACK at time 0.
connectedBy :: Connect -> ConnAck -> Engine
connectedBy connect connAck = finalEngine (fresh version) (run version (opening connect connAck))
  where
    version :: ProtocolVersion
    version = connectVersion connect

-- Builders --------------------------------------------------------------------

-- | 'connectFor' with Clean Start 0 and, on 5.0, a Session Expiry Interval
-- of 600 seconds, so its session outlives the connection.
persistent :: ProtocolVersion -> Connect
persistent version =
  (connectFor version)
    { connectCleanStart = False,
      connectProperties = case version of
        MQTT311 -> def
        MQTT50 -> def {Connect.propSessionExpiryInterval = SessionExpiryInterval 600}
    }

-- | A CONNACK that accepts on this version, with this Session Present and
-- these properties.
accepting :: ProtocolVersion -> Bool -> ConnAckProperties -> ConnAck
accepting version present properties =
  (connAckFor version) {connAckSessionPresent = present, connAckProperties = properties}

-- | An acknowledgement with this packet identifier and reason code, and no
-- properties.
ackOf :: Word16 -> Word8 -> SomeAck ReasonCode
ackOf p rc = SomeAck {ackPacketId = PacketId p, ackReason = ReasonCode rc, ackProperties = def}

-- | A message on topic @t@ with payload @x@ at this QoS.
outbound :: QoS -> Message Topic PublishProperties
outbound qos = message "t" "x" qos False

-- | A PUBLISH from the server of 'outbound' with this packet identifier,
-- which QoS 0 drops.
inbound :: QoS -> Word16 -> Packet
inbound qos p = PublishPacket (Publish False (PacketId p <$ guard (qos /= AtMostOnce)) (named (outbound qos)))

-- Observers -------------------------------------------------------------------

sent :: [Output] -> [Packet]
sent outputs = [p | Send p <- outputs]

completed :: [Output] -> [(RequestId, Outcome)]
completed outputs = [(r, o) | Complete r o <- outputs]

closed :: [Output] -> [CloseReason]
closed outputs = [c | Close c <- outputs]

delivered :: [Output] -> [(Maybe PacketId, Message Topic PublishProperties)]
delivered outputs = [(p, m) | Deliver p m <- outputs]

challenged :: [Output] -> [Auth]
challenged outputs = [a | AuthChallenge a <- outputs]

-- | The reason code of a close for a protocol error.
closeCode :: CloseReason -> Maybe ReasonCode
closeCode (ClosedMalformedPacket _) = Just ReasonMalformedPacket
closeCode (ClosedProtocolError err) = Just (protocolErrorReason err)
closeCode _                         = Nothing

-- Assertions ------------------------------------------------------------------

-- | The step writes no packet.
sendsNothing :: (MonadTest m, HasCallStack) => [Output] -> m ()
sendsNothing outputs = withFrozenCallStack (sent outputs === [])

-- | The step only fails the request with this error, and leaves the engine as
-- it was but for its clock.
failsLocally :: (MonadTest m, HasCallStack) => RequestId -> LocalError -> Trace -> m ()
failsLocally requestId err t = withFrozenCallStack do
  traceOutputs t === [Complete requestId (LocalFailure err)]
  traceEngine t === (traceBefore t) {engineClock = traceTime t}

-- | The step only fails the request, with an error this accepts, and leaves
-- the engine as it was but for its clock. For a request that breaks several
-- rules, where the specification does not say which one it fails for.
refuses :: (MonadTest m, HasCallStack) => (LocalError -> Bool) -> RequestId -> Trace -> m ()
refuses allowed requestId t = withFrozenCallStack do
  [(r, allowed err) | Complete r (LocalFailure err) <- traceOutputs t] === [(requestId, True)]
  length (traceOutputs t) === 1
  traceEngine t === (traceBefore t) {engineClock = traceTime t}

-- | The step writes DISCONNECT with this reason code and no properties, its
-- only packet, and then closes for a protocol error with the same code (v5
-- §4.13.1).
disconnectsThenCloses :: (MonadTest m, HasCallStack) => ReasonCode -> [Output] -> m ()
disconnectsThenCloses rc outputs =
  withFrozenCallStack (mapMaybe event outputs === [Left (DisconnectPacket (disconnectWith rc)), Right (Just rc)])
  where
    event :: Output -> Maybe (Either Packet (Maybe ReasonCode))
    event (Send p)  = Just (Left p)
    event (Close c) = Just (Right (closeCode c))
    event _         = Nothing

-- Rendering -------------------------------------------------------------------

-- | Numbered steps, each with its time, its input and its outputs.
renderTraces :: [Trace] -> String
renderTraces = unlines . zipWith renderTrace [0 ..]

renderTrace :: Int -> Trace -> String
renderTrace i t =
  unlines (header : map (("      -> " <>) . renderOutput) (traceOutputs t))
  where
    header :: String
    header = show i <> " @" <> show (unMonoTime (traceTime t) `div` nanosPerMilli) <> "ms: " <> renderInput (traceInput t)

renderInput :: Input -> String
renderInput input =
  case input of
    Command (CmdConnect r c) ->
      "connect " <> req r <> " clean=" <> show (connectCleanStart c)
        <> " keepAlive=" <> show (getKeepAlive (connectKeepAlive c))
        <> " receiveMax=" <> show (Connect.propReceiveMaximum props)
        <> " maxPacket=" <> show (Connect.propMaximumPacketSize props)
        <> " aliasMax=" <> show (Connect.propTopicAliasMaximum props)
        <> " expiry=" <> show (Connect.propSessionExpiryInterval props)
        <> " method=" <> show (propAuthenticationMethod (Connect.propAuthentication props))
      where
        props = connectProperties c
    Command (CmdPublish r m) -> "publish " <> req r <> " " <> renderMessage m
    Command (CmdSubscribe r subs props) ->
      "subscribe " <> req r <> " " <> unwords (map renderSubscription (toList subs))
        <> (if Subscribe.propSubscriptionIdentifier props == NoSubscriptionIdentifier then "" else " id=" <> show (Subscribe.propSubscriptionIdentifier props))
    Command (CmdUnsubscribe r filters _) -> "unsubscribe " <> req r <> " " <> unwords (map renderFilter (toList filters))
    Command (CmdDisconnect r d) -> "disconnect " <> req r <> " " <> renderDisconnect d
    Command (CmdReauthenticate r a) -> "reauthenticate " <> req r <> " " <> renderAuth a
    Received packet -> "recv " <> renderPacket packet
    Malformed err -> "malformed " <> renderCode (decodeErrorReason err)
    Tick -> "tick"
    TransportFailed _ -> "transport failed"
    EncodeFailed _ -> "encode failed"
    Enqueued p -> "enqueued " <> pidText p
    AuthAnswer a -> "auth answer " <> renderAuth a
    AuthFailed _ -> "auth failed"
    Oversized -> "oversized"
    ReadPaused -> "read paused"
    ReadResumed -> "read resumed"
  where
    req :: RequestId -> String
    req (RequestId r) = "r" <> show r

renderOutput :: Output -> String
renderOutput output =
  case output of
    Send packet -> "send " <> renderPacket packet
    Deliver p m -> "deliver " <> maybe "-" pidText p <> " " <> renderMessage m
    Complete (RequestId r) outcome -> "complete r" <> show r <> " " <> renderOutcome outcome
    Close reason -> "close " <> renderClose reason
    AuthChallenge a -> "challenge " <> renderAuth a

renderOutcome :: Outcome -> String
renderOutcome outcome =
  case outcome of
    ConnectResult ca       -> "connected sp=" <> show (connAckSessionPresent ca)
    PublishAcknowledged rc -> "acknowledged " <> renderCode rc
    PublishRejected rc     -> "rejected " <> renderCode rc
    SubscribeResult rcs    -> "subscribed " <> unwords (map renderCode rcs)
    UnsubscribeResult rcs  -> "unsubscribed " <> unwords (map renderCode rcs)
    Reauthenticated a      -> "reauthenticated " <> renderAuth a
    other                  -> show other

renderClose :: CloseReason -> String
renderClose reason =
  case reason of
    ClosedByServer d -> "by server " <> renderDisconnect d
    ClosedRefused ca -> "refused " <> show (connAckResult ca)
    ClosedMalformedPacket detail -> "malformed packet " <> show detail
    ClosedProtocolError err -> "protocol error " <> renderCode (protocolErrorReason err) <> " " <> show (protocolErrorText err)
    ClosedTransport _ -> "transport"
    other -> show other

renderPacket :: Packet -> String
renderPacket packet =
  case packet of
    ConnectPacket c -> "CONNECT clean=" <> show (connectCleanStart c)
    ConnAckPacket ca ->
      "CONNACK sp=" <> show (connAckSessionPresent ca) <> " " <> show (connAckResult ca)
        <> " receiveMax=" <> show (ConnAck.propReceiveMaximum props)
        <> " maxQoS=" <> show (fromEnum (ConnAck.propMaximumQoS props))
        <> " retain=" <> show (ConnAck.propRetainAvailable props)
        <> " keepAlive=" <> show (ConnAck.propServerKeepAlive props)
        <> " expiry=" <> show (ConnAck.propSessionExpiryInterval props)
        <> " maxPacket=" <> show (ConnAck.propMaximumPacketSize props)
        <> " aliasMax=" <> show (ConnAck.propTopicAliasMaximum props)
        <> " wildcard=" <> show (ConnAck.propWildcardSubscriptionAvailable props)
        <> " subId=" <> show (ConnAck.propSubscriptionIdentifierAvailable props)
        <> " shared=" <> show (ConnAck.propSharedSubscriptionAvailable props)
        <> " method=" <> show (propAuthenticationMethod (ConnAck.propAuthentication props))
      where
        props = connAckProperties ca
    PublishPacket p ->
      "PUBLISH" <> (if publishDup p then " dup" else "") <> " " <> maybe "-" pidText (publishPacketId p)
        <> " " <> renderWire (publishMessage p)
    PubAckPacket a -> "PUBACK " <> ack a
    PubRecPacket a -> "PUBREC " <> ack a
    PubRelPacket a -> "PUBREL " <> ack a
    PubCompPacket a -> "PUBCOMP " <> ack a
    SubscribePacket s ->
      "SUBSCRIBE " <> pidText (subscribePacketId s) <> " "
        <> unwords (map renderSubscription (toList (subscribeSubscriptions s)))
    SubAckPacket s -> "SUBACK " <> pidText (ackPacketId s) <> " " <> unwords (map renderCode (toList (ackReason s)))
    UnsubscribePacket u ->
      "UNSUBSCRIBE " <> pidText (unsubscribePacketId u) <> " " <> unwords (map renderFilter (toList (unsubscribeFilters u)))
    UnsubAckPacket u -> "UNSUBACK " <> pidText (ackPacketId u) <> " " <> unwords (map renderCode (toList (ackReason u)))
    PingReqPacket -> "PINGREQ"
    PingRespPacket -> "PINGRESP"
    DisconnectPacket d -> "DISCONNECT " <> renderDisconnect d
    AuthPacket a -> "AUTH " <> renderAuth a
  where
    ack :: SomeAck ReasonCode -> String
    ack a = pidText (ackPacketId a) <> " " <> renderCode (ackReason a)

renderMessage :: Message Topic PublishProperties -> String
renderMessage m = renderMessageWith (show (renderTopicName (messageTopic m))) "" m

-- | A PUBLISH's message as it goes on the wire, with its Topic Alias.
renderWire :: Message PublishTopic PublishProperties -> String
renderWire m = case messageTopic m of
  Named name -> renderMessageWith (show (renderTopicName name)) "" m
  NamedWithAlias name alias -> renderMessageWith (show (renderTopicName name)) (aliasText alias) m
  AliasOnly alias -> renderMessageWith "\"\"" (aliasText alias) m
  where
    aliasText :: TopicAlias -> String
    aliasText alias = " alias=" <> show (getTopicAlias alias)

-- | The message with its topic already rendered, and any alias after the
-- retain flag.
renderMessageWith :: String -> String -> Message topic PublishProperties -> String
renderMessageWith topic alias m =
  topic <> " qos" <> show (fromEnum (messageQoS m))
    <> (if messageRetain m then " retain" else "")
    <> alias
    <> maybe "" ((" expiry=" <>) . show) (getMessageExpiryInterval (Publish.propMessageExpiryInterval props))
  where
    props :: PublishProperties
    props = messageProperties m

renderSubscription :: Subscription -> String
renderSubscription (Subscription f o) =
  renderFilter f <> ":" <> show (fromEnum (subOptMaxQoS o))
    <> (if subOptNoLocal o then ",nl" else "")
    <> (if subOptRetainAsPublished o then ",rap" else "")
    <> ",rh" <> show (fromEnum (subOptRetainHandling o))

renderFilter :: SubscriptionFilter -> String
renderFilter (PlainFilter f) = show (renderTopicFilter f)
renderFilter (SharedSubscription (SharedFilter g f)) = show ("$share/" <> g <> "/" <> renderTopicFilter f)

renderDisconnect :: Disconnect -> String
renderDisconnect d = renderCode (disconnectReason d) <> " " <> show (disconnectProperties d)

renderAuth :: Auth -> String
renderAuth a = renderCode (authReason a) <> " method=" <> show (propAuthenticationMethod (Auth.propAuthentication (authProperties a)))

renderCode :: ReasonCode -> String
renderCode (ReasonCode c) = "0x" <> (if c < 16 then "0" else "") <> showHex c ""

pidText :: PacketId -> String
pidText (PacketId p) = "#" <> show p

nanosPerSecond :: Word64
nanosPerSecond = 1000000000

nanosPerMilli :: Word64
nanosPerMilli = 1000000
