-- | Engine model tests (WP-11): the five invariants of implementation plan §6
-- Phase 4, checked over random event sequences driven through 'step'.
--
-- A small reference model follows the conversation from the outside: the
-- packets the engine sends and the packets the server sends. It knows which
-- outbound packet identifiers are in use, which outbound QoS 2 messages have
-- had PUBREL sent, and which acknowledgements are owed, in order. Each output
-- is checked against the model, and each violation is tagged with the
-- invariant it breaks. A property fails on the first violation of its own
-- invariant.
--
-- Choices in the model where the specification leaves the client free, so
-- that the model never demands more than the engine's documented policy:
--
-- * A SUBSCRIBE or UNSUBSCRIBE identifier is free once its connection closes:
--   neither is session state (v3 §3.1.2.4) nor resent (v3 [MQTT-4.4.0-1]).
-- * A refused CONNACK keeps the outbound session state. An accepted CONNACK
--   with Session Present 0 discards it (v5 [MQTT-3.2.2-5]; plan §5.1).
-- * A QoS 1 or 2 PUBLISH counts against the server's Receive Maximum from
--   its send on the current connection, a resend included, until PUBACK,
--   PUBCOMP, or PUBREC with a reason of 0x80 or more ends it (v5
--   [MQTT-3.3.4-7]). A flow whose PUBLISH went out on an earlier connection
--   and whose PUBREL was resent does not count.
-- * The engine's outbound topic aliases are first come, first served and
--   never evicted, so an alias is never redefined to another topic on the
--   same connection. The specification allows redefinition (v5
--   §3.3.2.3.4); the model holds the engine to its documented policy.
--
-- * The keep-alive gap is held to the Keep Alive only where the engine can
--   keep it: across 'Tick' steps of at most 'configPingLead'. A PINGREQ
--   outstanding does not excuse it, since the engine sends another on the
--   same schedule while PINGRESP is pending. Two scenarios in three step
--   time by
--   up to 6 seconds, which no engine can answer in time; there the gap is
--   not checked. The gap starts at the last packet sent, the CONNECT
--   included; CONNACK is received and does not restart it. A CONNACK that
--   comes once the silence since the CONNECT has reached the PINGREQ point
--   excuses that silence, since nothing but CONNECT goes out before it.
--
-- Every outbound PUBLISH is resolved against the model's own alias table
-- before the other invariants look at it, so they see the topic the server
-- would see.
module Engine.Invariants
  ( -- * Tests
    tests
  )
where

import qualified Data.ByteString as ByteString
import Data.List (mapAccumL, nub)
import Data.Foldable (toList)
import Data.Maybe (fromMaybe, isJust)
import Data.Text (Text)
import qualified Data.Text as Text
import Data.Word (Word16, Word32, Word64)
import Test.QuickCheck
  ( Property,
    counterexample,
    forAllShrinkShow,
    property
  )
import Test.Tasty (TestTree, localOption, testGroup)
import Test.Tasty.QuickCheck (QuickCheckTests (..), testProperty)

import Engine.Scenario
  ( Trace (..),
    genScenario,
    runScenario,
    shrinkScenario,
    showScenario,
    noDisconnectProperties,
    testConfig
  )
import Network.MQTT.Engine (Engine (..), FlightTotals, InFlight (..), Negotiated (..), flightTotals)
import Network.MQTT.Engine qualified as Engine (Stage (..))
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Codec (encodePacket)
import Network.MQTT.Engine.Outcome (Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Auth qualified as A
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckResult (..), ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as CA
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as C
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Disconnect qualified as D
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties)
import Network.MQTT.Packet.Publish qualified as P
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.Packet.Subscribe qualified as S
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..))
import Network.MQTT.PacketId (PacketId (..))
import Network.MQTT.Property
  ( MessageExpiryInterval (..),
    SessionExpiryInterval (..),
    TopicAlias (..),
    packetSizeToWord32
  )
import Network.MQTT.Property qualified as Property
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))
import Network.MQTT.ReasonCode (ReasonCode (..), reasonProtocolError)
import Network.MQTT.Subscription (Subscription (..))
import Network.MQTT.SubscriptionFilter (SharedFilter (..), SubscriptionFilter (..), TopicFilter (..))
import Network.MQTT.TopicName (TopicName (..))

-- | One property per invariant, 500 random sequences each. The first five
-- are those of plan §6 Phase 4; the sixth is the error-handling rule of plan
-- §5.5; the next two are the 5.0 flow-control and packet-size limits (v5
-- §4.9, §3.2.2.3.6); then the outbound topic alias rules (v5 §3.3.2.3.4);
-- the SUBACK and UNSUBACK reason count (plan §5.3); the outbound Message
-- Expiry Interval (v5 §3.3.2.3.3); the AUTH rules (v5 §4.12); and the last
-- is the keep-alive gap (v3 [MQTT-3.1.2-23]).
tests :: TestTree
tests =
  localOption (QuickCheckTests 500) $
    testGroup
      "Model"
      [ testProperty "packet identifiers are unique among in-flight messages" (holds UniquePacketIds)
      , testProperty "no PUBLISH is resent after PUBREL" (holds NoPublishAfterPubrel)
      , testProperty "acknowledgements go out in receive order" (holds AckOrder)
      , testProperty "DUP is 1 exactly on redelivery" (holds DupRules)
      , testProperty "nothing but CONNECT, and AUTH and DISCONNECT with a method, is sent before CONNACK" (holds NothingBeforeConnAck)
      , testProperty "5.0: a protocol error close is preceded by DISCONNECT with its code" (holds DisconnectOnError)
      , testProperty "5.0: no DISCONNECT sets a non-zero Session Expiry Interval after a CONNECT with 0" (holds DisconnectExpiry)
      , testProperty "unacknowledged QoS > 0 PUBLISHes never exceed the server's Receive Maximum" (holds ReceiveMaximum)
      , testProperty "no packet exceeds the server's Maximum Packet Size" (holds MaximumPacketSize)
      , testProperty "outbound topic aliases are in range and defined before use" (holds TopicAliases)
      , testProperty "SUBACK and UNSUBACK answer with one reason per filter, or close" (holds ReasonCounts)
      , testProperty "5.0: a PUBLISH's Message Expiry Interval is above 0 and at most the requested one" (holds MessageExpiry)
      , testProperty "AUTH is sent only on 5.0, with the CONNECT's method and reason 0x18 or 0x19" (holds AuthRules)
      , testProperty "with ticks at most the ping lead apart, the gap between packets sent never exceeds the Keep Alive ([MQTT-3.1.2-23])" (holds KeepAliveGap)
      , testProperty "5.0: no SUBSCRIBE uses what the CONNACK said the server does not support" (holds SubscribeAvailability)
      , testProperty "the engine's totals over its in-flight messages are those of the messages" (holds FlightTotalsAgree)
      ]

-- | The property for one invariant: no step of any scenario violates it.
holds :: Invariant -> Property
holds invariant =
  forAllShrinkShow genScenario shrinkScenario showScenario check
  where
    check scenario =
      case firstViolation invariant (runScenario scenario) of
        Nothing -> property True
        Just report -> counterexample report False

-- | The first step that violates the invariant, described with its input and
-- outputs.
firstViolation :: Invariant -> [Trace] -> Maybe String
firstViolation invariant = go 0 initialModel
  where
    go :: Int -> Model -> [Trace] -> Maybe String
    go _ _ [] = Nothing
    go i model (trace : rest) =
      let (model', violations) = observe model trace
       in case [msg | (inv, msg) <- violations, inv == invariant] of
            msg : _ ->
              Just
                ( "step "
                    ++ show i
                    ++ ": "
                    ++ msg
                    ++ "\n  input: "
                    ++ show (traceInput trace)
                    ++ "\n  outputs:\n"
                    ++ unlines (map (("    " ++) . show) (traceOutputs trace))
                )
            [] -> go (i + 1) model' rest

-- Invariant -------------------------------------------------------------------

-- | The five invariants of implementation plan §6 Phase 4, and the 5.0
-- error-handling rule of plan §5.5.
data Invariant
  = UniquePacketIds
    -- ^ a new PUBLISH, SUBSCRIBE or UNSUBSCRIBE never takes an identifier in
    -- use (v3 [MQTT-2.3.1-2]; v5 [MQTT-2.2.1-3])
  | NoPublishAfterPubrel
    -- ^ once PUBREL is sent, the PUBLISH is never sent again (v3 §4.3.3
    -- [MQTT-4.3.3-1]; v5 [MQTT-4.3.3-5]; plan §5.2)
  | AckOrder
    -- ^ PUBACK and PUBREC in the order the PUBLISHes were received, PUBREL in
    -- the order the PUBRECs were received (v3 [MQTT-4.6.0-2], [MQTT-4.6.0-3],
    -- [MQTT-4.6.0-4]; plan §5.2)
  | DupRules
    -- ^ DUP is 0 on QoS 0 and on a first send, 1 on a redelivery, and a
    -- redelivery happens only on session resume (v3 [MQTT-3.3.1-1],
    -- [MQTT-3.3.1-2], [MQTT-3.3.1-3], [MQTT-4.4.0-1])
  | NothingBeforeConnAck
    -- ^ CONNECT is the first packet, and nothing else is sent until CONNACK
    -- accepts the connection, except AUTH and DISCONNECT on 5.0 when the
    -- CONNECT carried an Authentication Method (plan §5.1; v3
    -- [MQTT-3.1.0-1], [MQTT-3.1.0-2], [MQTT-3.14.4-1]; v5 [MQTT-3.1.2-30])
  | DisconnectOnError
    -- ^ on 5.0, a close with 'ClosedProtocolError' on an open connection is
    -- preceded in the same step by DISCONNECT with the same reason code and
    -- no properties; before CONNACK, on 3.1.1, and for every other close but
    -- the user's, no DISCONNECT is sent (v5 §4.13.1; plan §5.1, §5.5)
  | DisconnectExpiry
    -- ^ on 5.0, no DISCONNECT sent after a CONNECT with a Session Expiry
    -- Interval of 0 sets a non-zero one (v5 §3.14.2.2.2)
  | ReceiveMaximum
    -- ^ the QoS 1 and 2 PUBLISHes sent on this connection and not yet
    -- acknowledged, resends included, never exceed the Receive Maximum of the
    -- CONNACK that opened it (v5 [MQTT-3.3.4-7], [MQTT-4.9.0-1],
    -- [MQTT-4.9.0-2])
  | MaximumPacketSize
    -- ^ no packet sent on an open connection is larger than the Maximum
    -- Packet Size of the CONNACK that opened it (v5 [MQTT-3.2.2-15])
  | TopicAliases
    -- ^ every outbound Topic Alias is from 1 to the Topic Alias Maximum of
    -- the CONNACK that opened the connection, so none at all when that is
    -- absent or 0 (v5 [MQTT-3.3.2-8], [MQTT-3.3.2-9], [MQTT-3.2.2-17],
    -- [MQTT-3.2.2-18]); an alias sent with an empty topic was defined
    -- earlier on the same connection, and one sent with a topic carries the
    -- topic it was defined with (v5 §3.3.2.3.4, [MQTT-3.3.2-7]); an empty
    -- topic always comes with an alias (v5 §3.3.2.1)
  | ReasonCounts
    -- ^ a SUBSCRIBE or UNSUBSCRIBE request completes only from the SUBACK or
    -- UNSUBACK that answers it, with that packet's reason codes, and only
    -- when it carries exactly one per Topic Filter of the request (none for
    -- a 3.1.1 UNSUBACK); any other count closes the connection as a
    -- Protocol Error, 0x82 (v3 [MQTT-3.8.4-5], [MQTT-3.9.3-1]; v5
    -- [MQTT-3.9.3-1], [MQTT-3.11.3-1]; plan §5.3)
  | MessageExpiry
    -- ^ an outbound PUBLISH carries a Message Expiry Interval exactly when
    -- its request did, and then one greater than 0 and at most the requested
    -- interval: an expired message is never sent, and the interval only
    -- goes down while the message waits (v5 §3.3.2.3.3, [MQTT-3.3.2-6] by
    -- analogy)
  | AuthRules
    -- ^ AUTH is sent only on 5.0, only when the CONNECT carried an
    -- Authentication Method, and then with that method (v5 [MQTT-4.12.0-5],
    -- [MQTT-4.12.0-7], [MQTT-4.12.1-1]) and with reason 0x18 or 0x19, the
    -- Authenticate Reason Codes a client sends (v5 [MQTT-3.15.2-1], Table
    -- 3-11)
  | KeepAliveGap
    -- ^ on an open connection with a Keep Alive above 0, the time since the
    -- last packet sent, the CONNECT included, never exceeds the Keep Alive
    -- at a 'Tick', provided every 'Tick' since then came at most
    -- 'configPingLead' after the one before, whether or not a PINGREQ is
    -- outstanding (v3 [MQTT-3.1.2-23]; v5 §3.1.2.10)
  | FlightTotalsAgree
    -- ^ the totals the engine keeps beside its in-flight messages (the
    -- identifiers in use, the units of quota held, the publishes awaiting a
    -- resend) are the totals of those messages after every step
  | SubscribeAvailability
    -- ^ no SUBSCRIBE sent on an open connection has a wildcard, a shared
    -- subscription or a Subscription Identifier that the CONNACK that opened
    -- it said the server does not support (v5 §3.2.2.3.11 to §3.2.2.3.13)
  deriving stock (Eq, Show)

-- Model -----------------------------------------------------------------------

-- | What the model knows about the conversation so far.
data Model = Model
  { modelConn :: Conn
    -- ^ the connection, as seen on the wire
  , modelOut :: [(PacketId, Stage)]
    -- ^ outbound packet identifiers in use
  , modelAcksOwed :: [(QoS, PacketId)]
    -- ^ inbound QoS 1 and 2 PUBLISHes on this connection whose PUBACK or
    -- PUBREC has not gone out, in receive order
  , modelPubrelOrder :: [PacketId]
    -- ^ QoS 2 messages whose PUBREC has arrived and whose PUBCOMP is still
    -- owed, in PUBREC arrival order. Kept across a close, since a resume resends
    -- their PUBRELs in this order (v5 [MQTT-4.6.0-4])
  , modelPubrelSent :: [PacketId]
    -- ^ PUBRELs sent on this connection, in send order
  , modelReceiveMax :: Int
    -- ^ the server's Receive Maximum from the CONNACK of this connection
  , modelMaxPacket :: Maybe Integer
    -- ^ the server's Maximum Packet Size from the CONNACK of this connection
  , modelWildcardAvailable :: Bool
  , modelSharedAvailable :: Bool
  , modelSubIdAvailable :: Bool
    -- ^ the three availability flags from the CONNACK of this connection;
    -- True when absent or with no connection
  , modelQuotaHeld :: [PacketId]
    -- ^ QoS 1 and 2 PUBLISHes sent on this connection and not yet
    -- acknowledged
  , modelResendable :: [PacketId]
    -- ^ messages of a resumed session whose PUBLISH may still be resent on
    -- this connection, with DUP=1
  , modelAliasMax :: Int
    -- ^ the server's Topic Alias Maximum from the CONNACK of this
    -- connection; 0 when absent or with no connection
  , modelAliases :: [(Word16, TopicName)]
    -- ^ outbound topic aliases defined on this connection
  , modelRequested :: [(RequestId, Maybe Word32)]
    -- ^ the Message Expiry Interval of every publish request so far
  , modelAuthMethod :: Maybe Text
    -- ^ the Authentication Method of the last CONNECT sent
  , modelSessionOutlives :: Bool
    -- ^ whether the session of this connection outlives it: a positive
    -- Session Expiry Interval on 5.0, the CONNACK's if it has one (v5
    -- §3.2.2.3.2), and CleanSession 0 on 3.1.1 (see 'connectOutlives')
  , modelConnectExpiryZero :: Bool
    -- ^ whether the last CONNECT sent was on 5.0 with a Session Expiry
    -- Interval of 0
  , modelHasSession :: Bool
    -- ^ whether a CONNACK has accepted a connection since the last CONNECT
    -- with Clean Start 1, so that the client holds session state; without it
    -- Session Present 1 is a Protocol Error (v5 [MQTT-3.2.2-4])
  , modelSilence :: Silence
    -- ^ what the 'KeepAliveGap' rule knows about time and the last send
  }
  deriving stock (Show)

initialModel :: Model
initialModel =
  Model
    { modelConn = Closed
    , modelOut = []
    , modelAcksOwed = []
    , modelPubrelOrder = []
    , modelPubrelSent = []
    , modelReceiveMax = 65535
    , modelMaxPacket = Nothing
    , modelWildcardAvailable = True
    , modelSharedAvailable = True
    , modelSubIdAvailable = True
    , modelQuotaHeld = []
    , modelResendable = []
    , modelAliasMax = 0
    , modelAliases = []
    , modelRequested = []
    , modelAuthMethod = Nothing
    , modelSessionOutlives = False
    , modelConnectExpiryZero = False
    , modelHasSession = False
    , modelSilence = Silence Nothing Nothing True
    }

-- Silence ---------------------------------------------------------------------

-- | Time as the 'KeepAliveGap' rule sees it, in nanoseconds of 'Tick' time.
-- A packet sent between two ticks is stamped with the earlier one, as the
-- engine stamps it.
data Silence = Silence
  { silenceClock :: Maybe Word64
    -- ^ the time of the latest 'Tick', if any
  , silenceSince :: Maybe Word64
    -- ^ the time of the last packet sent, the CONNECT included; Nothing
    -- when it was sent before the first 'Tick', until the next one
  , silenceDense :: Bool
    -- ^ every 'Tick' since 'silenceSince' came at most 'configPingLead'
    -- after the one before (see 'keepAliveGap')
  }
  deriving stock (Show)

-- Conn ------------------------------------------------------------------------

-- | The connection, as seen on the wire.
data Conn
  = Closed
    -- ^ no connection, or DISCONNECT has been sent
  | AwaitingConnAck Bool
    -- ^ CONNECT sent with this clean flag, CONNACK pending
  | Open
    -- ^ CONNACK accepted the connection
  deriving stock (Eq, Show)

-- Stage -----------------------------------------------------------------------

-- | Why an outbound packet identifier is in use.
data Stage
  = AwaitPuback (Message PublishProperties)
    -- ^ QoS 1 PUBLISH sent
  | AwaitPubrec (Message PublishProperties)
    -- ^ QoS 2 PUBLISH sent, PUBREL not yet sent
  | AwaitPubcomp
    -- ^ QoS 2 PUBREL sent
  | AwaitSuback Int
    -- ^ SUBSCRIBE sent, with this many Topic Filters
  | AwaitUnsuback Int
    -- ^ UNSUBSCRIBE sent, with this many Topic Filters
  deriving stock (Eq, Show)

-- | Whether the stage belongs to a SUBSCRIBE or UNSUBSCRIBE.
isSubStage :: Stage -> Bool
isSubStage (AwaitSuback _) = True
isSubStage (AwaitUnsuback _) = True
isSubStage _ = False

-- | Feed one step to the model: the input first, then each output in order.
observe :: Model -> Trace -> (Model, [(Invariant, String)])
observe model trace =
  let resume = isConnAck (traceInput trace)
      version = engineVersion (traceEngine trace)
      requested = request (traceInput trace) model
      (model', found) = mapAccumL (output resume version) (input (traceInput trace) requested) (traceOutputs trace)
      (silence, gaps) = keepAliveGap model trace
   in ( model' {modelSilence = silence}
      , concat found
          ++ gaps
          ++ messageExpiry requested trace
          ++ engineState (traceEngine trace)
          ++ disconnectOnError (modelConn model) resume (traceEngine trace) (traceOutputs trace)
          ++ reasonCounts model version trace
      )

-- | Record the Message Expiry Interval of a publish request.
request :: Input -> Model -> Model
request (Command (CmdPublish r m)) model =
  model {modelRequested = (r, getMessageExpiryInterval (P.propMessageExpiryInterval (messageProperties m))) : modelRequested model}
request _ model = model

isConnAck :: Input -> Bool
isConnAck (Received (ConnAckPacket _)) = True
isConnAck _ = False

-- | What a received packet changes. The engine acts on packets only on an
-- open connection, and on CONNACK only while waiting for it.
input :: Input -> Model -> Model
input (Received packet) model =
  case (modelConn model, packet) of
    -- A successful CONNACK without the CONNECT's Authentication Method
    -- closes as a Protocol Error (v5 [MQTT-4.12.0-5]), like Session Present
    -- 1 after a clean start or with no session state (v5 [MQTT-3.2.2-4]),
    -- and the session state is kept.
    (AwaitingConnAck clean, ConnAckPacket ca)
      | accepted (connAckResult ca)
          && not (connAckSessionPresent ca && (clean || not (modelHasSession model)))
          && textToMaybe (CA.propAuthenticationMethod (connAckProperties ca)) == modelAuthMethod model ->
          let props = connAckProperties ca
              opened =
                model
                  { modelConn = Open
                  , modelReceiveMax = fromIntegral (Property.getReceiveMaximum (CA.propReceiveMaximum props))
                  , modelMaxPacket = toInteger <$> packetSizeToWord32 (CA.propMaximumPacketSize props)
                  , modelWildcardAvailable = CA.propWildcardSubscriptionAvailable props
                  , modelSharedAvailable = CA.propSharedSubscriptionAvailable props
                  , modelSubIdAvailable = CA.propSubscriptionIdentifierAvailable props
                  , modelQuotaHeld = []
                  , modelAliasMax = fromIntegral (CA.propTopicAliasMaximum props)
                  , modelAliases = []
                  , modelHasSession = True
                  , modelSessionOutlives =
                      maybe (modelSessionOutlives model) (> SessionEndsOnClose) (CA.propSessionExpiryInterval props)
                  }
           in if connAckSessionPresent ca
                then opened {modelResendable = [pid | (pid, stage) <- modelOut model, publishStage stage]}
                else opened {modelOut = filter (isSubStage . snd) (modelOut model), modelResendable = [], modelPubrelOrder = []}
      | otherwise -> model
    (Open, PublishPacket p) ->
      case (messageQoS (publishMessage p), publishPacketId p) of
        (AtMostOnce, _) -> model
        (_, Nothing) -> model
        (qos, Just pid) -> model {modelAcksOwed = modelAcksOwed model ++ [(qos, pid)]}
    (Open, PubAckPacket a) -> release (ackPacketId a) isPuback model
    (Open, PubRecPacket a)
      | Just (AwaitPubrec _) <- lookup (ackPacketId a) (modelOut model) ->
          if getReasonCode (ackReason a) >= 0x80
            then release (ackPacketId a) (const True) model
            else model {modelPubrelOrder = modelPubrelOrder model ++ [ackPacketId a]}
    (Open, PubCompPacket a) ->
      (release (ackPacketId a) (== AwaitPubcomp) model)
        { modelPubrelOrder = filter (/= ackPacketId a) (modelPubrelOrder model)
        , modelPubrelSent = filter (/= ackPacketId a) (modelPubrelSent model)
        }
    (Open, SubAckPacket s) -> release (ackPacketId s) isSuback model
    (Open, UnsubAckPacket u) -> release (ackPacketId u) isUnsuback model
    _ -> model
  where
    isPuback (AwaitPuback _) = True
    isPuback _ = False
    isSuback (AwaitSuback _) = True
    isSuback _ = False
    isUnsuback (AwaitUnsuback _) = True
    isUnsuback _ = False
input _ model = model

-- | Free an identifier if its stage is the one the acknowledgement ends. Its
-- unit of the send quota, if any, is given back.
release :: PacketId -> (Stage -> Bool) -> Model -> Model
release pid ends model =
  case lookup pid (modelOut model) of
    Just stage
      | ends stage ->
          model
            { modelOut = filter ((/= pid) . fst) (modelOut model)
            , modelQuotaHeld = filter (/= pid) (modelQuotaHeld model)
            , modelResendable = filter (/= pid) (modelResendable model)
            }
    _ -> model

-- | Whether the stage is one whose PUBLISH may be resent.
publishStage :: Stage -> Bool
publishStage (AwaitPuback _) = True
publishStage (AwaitPubrec _) = True
publishStage _ = False

-- | Check one output against the model, then apply it.
output :: Bool -> ProtocolVersion -> Model -> Output -> (Model, [(Invariant, String)])
output resume version model out =
  case out of
    Send packet ->
      let (aliased, aliasViolations, resolved) = resolveAliases model packet
          model' = sent resolved aliased
       in ( model'
          , aliasViolations
              ++ checkSend resume version aliased resolved
              ++ checkAuth version aliased packet
              ++ checkLimits version model model' packet
              ++ checkDisconnect model packet
          )
    Close _ -> (closed model, [])
    _ -> (model, [])

-- | A connection ended: SUBSCRIBE and UNSUBSCRIBE identifiers are free, and
-- the acknowledgements owed on it are gone.
closed :: Model -> Model
closed model =
  model
    { modelConn = Closed
    , modelOut = filter (\entry -> not (isSubStage (snd entry)) && not ends) (modelOut model)
    , modelAcksOwed = []
    , modelPubrelSent = []
    , modelPubrelOrder = if ends then [] else modelPubrelOrder model
    , modelHasSession = modelHasSession model && not ends
    , modelQuotaHeld = []
    , modelResendable = []
    , modelMaxPacket = Nothing
    , modelAliasMax = 0
    , modelAliases = []
    }
  where
    -- An accepted connection whose session does not outlive it ends the
    -- session (see 'endSession' in the engine): nothing is left to resume.
    ends = modelConn model == Open && not (modelSessionOutlives model)

-- | Whether a CONNECT's session outlives its connection: a positive Session
-- Expiry Interval on 5.0 (v5 §3.1.2.11.2), CleanSession 0 on 3.1.1 (v3
-- §3.1.2.4).
connectOutlives :: Connect -> Bool
connectOutlives c
  | connectVersion c == MQTT50 = C.propSessionExpiryInterval (connectProperties c) > SessionEndsOnClose
  | otherwise = not (connectCleanStart c)

-- | Resolve the topic alias of a sent PUBLISH against the model's alias
-- table: the model with any new definition recorded, the 'TopicAliases'
-- violations, and the packet with the topic the alias stands for and no
-- alias property. Every other packet passes through.
resolveAliases :: Model -> Packet -> (Model, [(Invariant, String)], Packet)
resolveAliases model packet =
  case packet of
    PublishPacket p ->
      let msg = publishMessage p
          props = messageProperties msg
          topic = messageTopic msg
          empty = Text.null (getTopicName topic)
          resolve t = PublishPacket p {publishMessage = msg {messageTopic = t, messageProperties = props {P.propTopicAlias = NoTopicAlias}}}
       in case P.propTopicAlias props of
            NoTopicAlias ->
              (model, [(TopicAliases, "empty Topic Name with no Topic Alias (v5 §3.3.2.1)") | empty], packet)
            TopicAlias alias ->
              let range =
                    [ ( TopicAliases
                      , "Topic Alias "
                          ++ show alias
                          ++ " outside 1 to the server's Topic Alias Maximum "
                          ++ show (modelAliasMax model)
                          ++ " [MQTT-3.3.2-8], [MQTT-3.3.2-9], [MQTT-3.2.2-17], [MQTT-3.2.2-18]"
                      )
                    | alias == 0 || fromIntegral alias > modelAliasMax model
                    ]
               in case lookup alias (modelAliases model) of
                    Nothing
                      | empty ->
                          ( model
                          , range ++ [(TopicAliases, "Topic Alias " ++ show alias ++ " used before it was defined on this connection [MQTT-3.3.2-7]")]
                          , packet
                          )
                      | otherwise ->
                          (model {modelAliases = (alias, topic) : modelAliases model}, range, resolve topic)
                    Just defined
                      | empty || defined == topic -> (model, range, resolve defined)
                      | otherwise ->
                          ( model {modelAliases = (alias, topic) : filter ((/= alias) . fst) (modelAliases model)}
                          , range
                              ++ [ ( TopicAliases
                                   , "Topic Alias "
                                       ++ show alias
                                       ++ " defined as "
                                       ++ show defined
                                       ++ " sent with "
                                       ++ show topic
                                   )
                                 ]
                          , resolve topic
                          )
    _ -> (model, [], packet)

-- | Apply a sent packet to the model. A CONNECT with Clean Start 1 discards
-- the session state when it is sent (v5 [MQTT-3.1.2-4]): the outbound
-- publishes leave 'modelOut' and the client holds no session state.
sent :: Packet -> Model -> Model
sent packet model =
  case packet of
    ConnectPacket c ->
      (if connectCleanStart c then discarded else model)
        { modelConn = AwaitingConnAck (connectCleanStart c)
        , modelSessionOutlives = connectOutlives c
        , modelConnectExpiryZero =
            connectVersion c == MQTT50 && C.propSessionExpiryInterval (connectProperties c) == SessionEndsOnClose
        , modelAcksOwed = []
        , modelPubrelSent = []
        , modelQuotaHeld = []
        , modelResendable = []
        , modelMaxPacket = Nothing
        , modelAliasMax = 0
        , modelAliases = []
        , modelAuthMethod = textToMaybe (C.propAuthenticationMethod (connectProperties c))
        }
    -- A Session Expiry Interval in our DISCONNECT replaces the session's (v5
    -- §3.14.2.2.2), as 'expiring' in the engine does.
    DisconnectPacket d ->
      closed
        model
          { modelSessionOutlives =
              maybe (modelSessionOutlives model) (> SessionEndsOnClose) (D.propSessionExpiryInterval (disconnectProperties d))
          }
    PublishPacket p
      | Just pid <- publishPacketId p ->
          let msg = publishMessage p
              stage = if messageQoS msg == ExactlyOnce then AwaitPubrec msg else AwaitPuback msg
              counted =
                model
                  { modelQuotaHeld = modelQuotaHeld model ++ [pid | pid `notElem` modelQuotaHeld model]
                  , modelResendable = filter (/= pid) (modelResendable model)
                  }
           in case lookup pid (modelOut model) of
                Nothing -> counted {modelOut = modelOut model ++ [(pid, stage)]}
                Just _ -> counted
    SubscribePacket s -> claim (subscribePacketId s) (AwaitSuback (length (subscribeSubscriptions s)))
    UnsubscribePacket u -> claim (unsubscribePacketId u) (AwaitUnsuback (length (unsubscribeFilters u)))
    PubRelPacket a ->
      let pid = ackPacketId a
       in model
            { modelOut = [(k, if k == pid && isPubrec v then AwaitPubcomp else v) | (k, v) <- modelOut model]
            , modelPubrelSent = modelPubrelSent model ++ [pid]
            }
    PubAckPacket a -> model {modelAcksOwed = dropHead (AtLeastOnce, ackPacketId a) (modelAcksOwed model)}
    PubRecPacket a -> model {modelAcksOwed = dropHead (ExactlyOnce, ackPacketId a) (modelAcksOwed model)}
    _ -> model
  where
    claim pid stage
      | Nothing <- lookup pid (modelOut model) = model {modelOut = modelOut model ++ [(pid, stage)]}
      | otherwise = model
    isPubrec (AwaitPubrec _) = True
    isPubrec _ = False
    discarded =
      model
        { modelOut = filter (isSubStage . snd) (modelOut model)
        , modelHasSession = False
        , modelPubrelOrder = []
        }

dropHead :: Eq a => a -> [a] -> [a]
dropHead x (y : ys) | x == y = ys
dropHead _ ys = ys

-- | Every violation a sent packet commits.
checkSend :: Bool -> ProtocolVersion -> Model -> Packet -> [(Invariant, String)]
checkSend resume version model packet =
  connection ++ identifiers ++ order
  where
    -- NothingBeforeConnAck.
    connection =
      case (modelConn model, packet) of
        (Open, ConnectPacket _) -> [(NothingBeforeConnAck, "CONNECT on an open connection [MQTT-3.1.0-2]")]
        (Open, _) -> []
        (Closed, ConnectPacket _) -> []
        (Closed, _) -> [(NothingBeforeConnAck, "packet sent with no connection open [MQTT-3.1.0-1], [MQTT-3.14.4-1]")]
        -- A DISCONNECT in the step that handles a CONNACK answers a Protocol
        -- Error in that CONNACK. The CONNACK has arrived, so it is allowed
        -- (v5 §4.13.1).
        (AwaitingConnAck _, DisconnectPacket _) | resume -> []
        -- With an Authentication Method in the CONNECT, AUTH and DISCONNECT
        -- may go before CONNACK on 5.0 (v5 [MQTT-3.1.2-30]).
        (AwaitingConnAck _, AuthPacket _) | withMethod -> []
        (AwaitingConnAck _, DisconnectPacket _) | withMethod -> []
        -- Without an Authentication Method, a PINGREQ may go before CONNACK, so
        -- the interval between packets still holds (v3 [MQTT-3.1.2-23]).
        (AwaitingConnAck _, PingReqPacket) | not withMethod -> []
        (AwaitingConnAck _, _) -> [(NothingBeforeConnAck, "packet sent before CONNACK (plan §5.1; [MQTT-3.1.2-30])")]

    withMethod = version == MQTT50 && isJust (modelAuthMethod model)

    -- UniquePacketIds, NoPublishAfterPubrel and DupRules.
    identifiers =
      case packet of
        PublishPacket p -> publish p
        SubscribePacket s -> fresh (subscribePacketId s)
        UnsubscribePacket u -> fresh (unsubscribePacketId u)
        _ -> []

    fresh pid =
      case lookup pid (modelOut model) of
        Nothing -> []
        Just stage -> [(UniquePacketIds, "identifier " ++ pidText pid ++ " already in use: " ++ show stage)]

    publish p =
      let msg = publishMessage p
          dup = publishDup p
       in case publishPacketId p of
            Nothing
              | dup -> [(DupRules, "QoS 0 PUBLISH with DUP=1 [MQTT-3.3.1-2]")]
              | otherwise -> []
            Just pid ->
              case lookup pid (modelOut model) of
                Nothing
                  | dup -> [(DupRules, "first send of " ++ pidText pid ++ " has DUP=1 [MQTT-3.3.1-1]")]
                  | otherwise -> []
                Just AwaitPubcomp ->
                  (NoPublishAfterPubrel, "PUBLISH " ++ pidText pid ++ " sent after its PUBREL [MQTT-4.3.3-1]")
                    : [(UniquePacketIds, "identifier " ++ pidText pid ++ " already in use") | not dup]
                Just (AwaitPuback original) -> redelivery pid original msg dup
                Just (AwaitPubrec original) -> redelivery pid original msg dup
                Just stage -> [(UniquePacketIds, "identifier " ++ pidText pid ++ " already in use: " ++ show stage)]

    -- A PUBLISH under an identifier still held by an unfinished message is
    -- a redelivery when it is the same message with DUP=1. With DUP=0 it is
    -- a new send under an identifier in use; while resuming it may also be a
    -- redelivery that forgot DUP, so both are reported.
    --
    -- A resend of a resumed session may wait for the send quota (v5 §4.9),
    -- so it is allowed in any step until the message has been resent once
    -- on the connection ('modelResendable').
    redelivery pid original msg dup
      | dup && withoutExpiry original /= withoutExpiry msg =
          [(UniquePacketIds, "identifier " ++ pidText pid ++ " reused for a different message")]
      | dup && not resendable =
          [(DupRules, "redelivery of " ++ pidText pid ++ " outside session resume [MQTT-4.4.0-1]")]
      | dup = []
      | otherwise =
          (UniquePacketIds, "identifier " ++ pidText pid ++ " already in use")
            : [ (DupRules, "redelivery of " ++ pidText pid ++ " has DUP=0 [MQTT-3.3.1-1]")
              | resendable && original == msg
              ]
      where
        resendable = pid `elem` modelResendable model

    -- A redelivery carries the seconds left of the interval, so it may
    -- differ from the first send there (see 'MessageExpiry').
    withoutExpiry m = m {messageProperties = (messageProperties m) {P.propMessageExpiryInterval = NoMessageExpiryInterval}}

    -- AckOrder. PUBRELs follow PUBREC arrival order, whether they are first
    -- sends or resends on a resumed session (v5 [MQTT-4.6.0-4]): the first
    -- owed one not yet sent on this connection must be the one sent.
    order =
      case packet of
        PubAckPacket a -> owed (AtLeastOnce, ackPacketId a)
        PubRecPacket a -> owed (ExactlyOnce, ackPacketId a)
        PubRelPacket a ->
          case [p | p <- modelPubrelOrder model, p `notElem` modelPubrelSent model] of
            next : _ | next == ackPacketId a -> []
            pending ->
              [ ( AckOrder
                , "PUBREL "
                    ++ pidText (ackPacketId a)
                    ++ " out of order; PUBRECs owed: "
                    ++ show (map pidText pending)
                    ++ " [MQTT-4.6.0-4]"
                )
              ]
        _ -> []

    owed ack =
      case modelAcksOwed model of
        next : _ | next == ack -> []
        pending ->
          [ ( AckOrder
            , "acknowledgement "
                ++ show ack
                ++ " out of receive order; owed: "
                ++ show pending
                ++ " [MQTT-4.6.0-2], [MQTT-4.6.0-3]"
            )
          ]

-- | The 'AuthRules' invariant, checked on a sent packet with the model before
-- the send.
checkAuth :: ProtocolVersion -> Model -> Packet -> [(Invariant, String)]
checkAuth version model packet =
  case packet of
    AuthPacket a ->
      [(AuthRules, "AUTH sent on MQTT 3.1.1") | version /= MQTT50]
        ++ [ (AuthRules, "AUTH sent without an Authentication Method in CONNECT [MQTT-4.12.0-7]")
           | Nothing <- [modelAuthMethod model]
           ]
        ++ [ ( AuthRules
             , "AUTH method " ++ show sentMethod ++ " differs from the CONNECT's "
                 ++ show (modelAuthMethod model) ++ " [MQTT-4.12.0-5], [MQTT-4.12.1-1]"
             )
           | isJust (modelAuthMethod model)
           , sentMethod /= modelAuthMethod model
           ]
        ++ [ (AuthRules, "AUTH with reason " ++ show (authReason a) ++ " from a client [MQTT-3.15.2-1]")
           | getReasonCode (authReason a) `notElem` [0x18, 0x19]
           ]
      where
        sentMethod = textToMaybe (A.propAuthenticationMethod (authProperties a))
    _ -> []

-- | The 'DisconnectExpiry' rule, checked on a packet sent: the model before
-- the send.
checkDisconnect :: Model -> Packet -> [(Invariant, String)]
checkDisconnect model packet =
  [ ( DisconnectExpiry
    , "DISCONNECT with " ++ show interval ++ " after a CONNECT with Session Expiry Interval 0 (v5 §3.14.2.2.2)"
    )
  | DisconnectPacket d <- [packet]
  , modelConnectExpiryZero model
  , Just interval <- [D.propSessionExpiryInterval (disconnectProperties d)]
  , interval > SessionEndsOnClose
  ]

-- | The flow-control and packet-size limits of the connection, checked on a
-- packet sent while it is open: the model before the send and after it.
checkLimits :: ProtocolVersion -> Model -> Model -> Packet -> [(Invariant, String)]
checkLimits version before after packet
  | modelConn before /= Open = []
  | otherwise = quota ++ size ++ availability
  where
    availability =
      [ (SubscribeAvailability, "SUBSCRIBE with " ++ what ++ ", which the CONNACK said is not supported")
      | SubscribePacket s <- [packet]
      , let filters = map subscriptionFilter (toList (subscribeSubscriptions s))
      , (used, what) <-
          [ (any wildcard filters && not (modelWildcardAvailable before), "a wildcard (v5 §3.2.2.3.11)")
          , (any shared filters && not (modelSharedAvailable before), "a shared subscription (v5 §3.2.2.3.13)")
          ,
            ( isJust (S.propSubscriptionIdentifier (subscribeProperties s)) && not (modelSubIdAvailable before)
            , "a Subscription Identifier (v5 §3.2.2.3.12)"
            )
          ]
      , used
      ]
    wildcard filt = Text.any (\c -> c == '+' || c == '#') (filterText filt)
    filterText (PlainFilter (TopicFilter text)) = text
    filterText (SharedSubscription (SharedFilter _ (TopicFilter text))) = text
    shared (SharedSubscription _) = True
    shared (PlainFilter _) = False
    quota =
      [ ( ReceiveMaximum
        , show (length (modelQuotaHeld after))
            ++ " QoS > 0 PUBLISHes unacknowledged, Receive Maximum "
            ++ show (modelReceiveMax before)
            ++ " [MQTT-3.3.4-7], [MQTT-4.9.0-2]"
        )
      | length (modelQuotaHeld after) > modelReceiveMax before
      , PublishPacket _ <- [packet]
      ]
    size =
      case (modelMaxPacket before, encodePacket version packet) of
        (Just limit, Right bytes)
          | toInteger (ByteString.length bytes) > limit ->
              [ ( MaximumPacketSize
                , show (ByteString.length bytes)
                    ++ "-byte packet sent, Maximum Packet Size "
                    ++ show limit
                    ++ " [MQTT-3.2.2-15]"
                )
              ]
        _ -> []

-- | The DISCONNECT-before-close rule, checked over one step's outputs. The
-- connection was open at the start of the step when the model says 'Open'. A
-- step that handles a CONNACK, which the flag 'connAckStep' marks, may also
-- start awaiting it, because a Protocol Error in that CONNACK is answered with
-- DISCONNECT too (v5 §4.13.1).
disconnectOnError :: Conn -> Bool -> Engine -> [Output] -> [(Invariant, String)]
disconnectOnError conn connAckStep engine outputs =
  concat (zipWith check [0 :: Int ..] outputs)
  where
    awaiting = case conn of
      AwaitingConnAck _ -> True
      _ -> False
    open50 =
      engineVersion engine == MQTT50 && (conn == Open || (connAckStep && awaiting))
    disconnects = [(i, d) | (i, Send (DisconnectPacket d)) <- zip [0 :: Int ..] outputs]
    check i (Close reason) =
      case reason of
        ClosedByUser -> []
        -- A failed authentication on an open 5.0 connection may be preceded
        -- by DISCONNECT 0x80, Unspecified error (v5 [MQTT-4.12.1-2]); none
        -- otherwise.
        ClosedAuthFailed _
          | open50 ->
              [ (DisconnectOnError, "close for a failed authentication preceded by " ++ show [disconnectReason d | (_, d) <- disconnects])
              | any (\(j, d) -> j < i && not (matches (ReasonCode 0x80) d)) disconnects
              ]
        ClosedProtocolError code _
          | open50 ->
              [ ( DisconnectOnError
                , "close with " ++ show code ++ " not preceded by DISCONNECT with that code (v5 §4.13.1)"
                )
              | [matches code d | (j, d) <- disconnects, j < i] /= [True]
              ]
        -- Before CONNACK, on 3.1.1, and for every other close but the
        -- user's, the close goes without DISCONNECT.
        _ ->
          [ (DisconnectOnError, "DISCONNECT sent before a close for " ++ show reason)
          | not (null disconnects)
          ]
    check _ _ = []
    matches code d = disconnectReason d == code && disconnectProperties d == noDisconnectProperties

-- | The 'ReasonCounts' rule, checked over one step: the model before the
-- step, and the step. Only a SUBACK or UNSUBACK that answers a request the
-- model saw sent on the open connection may complete a request, with its own
-- reason codes and only when their number is right; a wrong number closes
-- with a Protocol Error and completes nothing.
reasonCounts :: Model -> ProtocolVersion -> Trace -> [(Invariant, String)]
reasonCounts model version trace =
  case (modelConn model, traceInput trace) of
    (Open, Received (SubAckPacket s))
      | Just (AwaitSuback n) <- lookup (ackPacketId s) (modelOut model) ->
          answer "SUBACK" n (toList (ackReason s)) subResults (null unsubResults)
    (Open, Received (UnsubAckPacket u))
      | Just (AwaitUnsuback n) <- lookup (ackPacketId u) (modelOut model) ->
          case version of
            MQTT50 -> answer "UNSUBACK" n (toList (ackReason u)) unsubResults (null subResults)
            MQTT311 -> answer "UNSUBACK" 0 [] unsubResults (null subResults)
    _ ->
      [ (ReasonCounts, "request completed without the acknowledgement that answers it")
      | not (null subResults && null unsubResults)
      ]
  where
    outputs = traceOutputs trace
    subResults = [rs | Complete _ (SubscribeResult rs) <- outputs]
    unsubResults = [rs | Complete _ (UnsubscribeResult rs) <- outputs]
    protocolClose = not (null [() | Close (ClosedProtocolError code _) <- outputs, code == reasonProtocolError])
    answer name n reasons results noOther
      | not noOther = [(ReasonCounts, name ++ " completed a request of the other kind")]
      | length reasons == n =
          [ ( ReasonCounts
            , name ++ " with " ++ show n ++ " reason codes for " ++ show n
                ++ " filters completed with " ++ show results
            )
          | results /= [reasons] || protocolClose
          ]
      | otherwise =
          [ ( ReasonCounts
            , name ++ " with " ++ show (length reasons) ++ " reason codes for " ++ show n
                ++ " filters did not close as a Protocol Error (plan §5.3)"
            )
          | not (null results) || not protocolClose
          ]

-- | The 'MessageExpiry' rule, checked on every PUBLISH a step sends, with
-- the model after the step's input. The requested interval is found through
-- the request: a QoS 0 PUBLISH is sent in the step of its own request; a QoS
-- 1 or 2 one belongs to the in-flight message with its packet identifier
-- after the step.
messageExpiry :: Model -> Trace -> [(Invariant, String)]
messageExpiry model trace =
  concat [check p | Send (PublishPacket p) <- traceOutputs trace]
  where
    check p =
      let sentInterval = getMessageExpiryInterval (P.propMessageExpiryInterval (messageProperties (publishMessage p)))
       in case requestOf p of
            Nothing -> [(MessageExpiry, "PUBLISH " ++ show (publishPacketId p) ++ " with no request")]
            Just r ->
              case (lookup r (modelRequested model), sentInterval) of
                (Just Nothing, Nothing) -> []
                (Just (Just original), Just left)
                  | left > 0 && left <= original -> []
                (requested, _) ->
                  [ ( MessageExpiry
                    , "PUBLISH " ++ show (publishPacketId p) ++ " sent with interval "
                        ++ show sentInterval ++ " for a request with " ++ show requested
                    )
                  ]

    requestOf :: Publish -> Maybe RequestId
    requestOf p =
      case (publishPacketId p, traceInput trace) of
        (Nothing, Command (CmdPublish r _)) -> Just r
        (Nothing, _) -> Nothing
        (Just pid, _) ->
          case [r | inFlight <- toList (engineInFlight (traceEngine trace)), Just r <- [held pid inFlight]] of
            r : _ -> Just r
            [] -> Nothing

    held :: PacketId -> InFlight -> Maybe RequestId
    held pid flight
      | flightPacketId flight == pid
      , Engine.AwaitingPuback {} <- flightStage flight =
          flightRequestId flight
      | flightPacketId flight == pid
      , Engine.AwaitingPubrec {} <- flightStage flight =
          flightRequestId flight
      | otherwise = Nothing

-- | The engine's own record agrees: no identifier is held twice by the
-- in-flight messages and the pending SUBSCRIBEs and UNSUBSCRIBEs, and the
-- totals it keeps beside the flights are the totals of those flights.
engineState :: Engine -> [(Invariant, String)]
engineState engine =
  [ (UniquePacketIds, "engine holds an identifier twice: " ++ show held)
  | nub held /= held
  ]
    ++ [ ( FlightTotalsAgree
         , "engine's flight totals " ++ show (engineFlightTotals engine) ++ " are not those of its flights, " ++ show totals
         )
       | engineFlightTotals engine /= totals
       ]
  where
    totals :: FlightTotals
    totals = flightTotals (engineInFlight engine)

    held :: [PacketId]
    held = map flightPacketId (toList (engineInFlight engine))

-- | The 'KeepAliveGap' rule, checked over one step with the model before it.
-- At a 'Tick' on an open connection, when every 'Tick' since the last send
-- came at most 'configPingLead' after the one before, the time since that
-- send is at most the Keep Alive. Every packet sent restarts the gap, the
-- CONNECT included, at the latest 'Tick' as the engine stamps it. A packet
-- received does not, an accepting CONNACK included: the gap runs from the
-- CONNECT (v3 [MQTT-3.1.2-23]; v5 §3.1.2.10). Before CONNACK the engine may
-- send PINGREQ too; with an Authentication Method it closes instead, at the
-- point one would go out ('pingable').
-- A PINGREQ outstanding does not pause the rule:
-- while PINGRESP is pending the engine sends another PINGREQ on the same
-- schedule, until the ping timeout closes the connection.
keepAliveGap :: Model -> Trace -> (Silence, [(Invariant, String)])
keepAliveGap model trace =
  case traceInput trace of
    Tick (MonoTime now) ->
      let dense =
            case (silenceSince before, silenceClock before) of
              (Nothing, _) -> True
              (_, Nothing) -> True
              (_, Just previous) ->
                silenceDense before
                  && now >= previous
                  && now - previous <= configPingLead testConfig
          since = fromMaybe now (silenceSince before)
          gap = if now >= since then now - since else 0
          violations =
            [ ( KeepAliveGap
              , "silent for " ++ show gap ++ " ns with Keep Alive " ++ show keepAlive ++ " s"
              )
            | pingable
            , keepAlive > 0
            , dense
            , gap > keepAlive * 1000000000
            ]
       in (sends before {silenceClock = Just now, silenceSince = Just since, silenceDense = dense}, violations)
    -- The CONNECT is sent by a command and restarts the gap at the latest
    -- 'Tick', or Nothing before the first, as 'startConnect' stamps it.
    Command _
      | any isConnectSend (traceOutputs trace) -> (restart before, [])
    -- An accepting CONNACK does not restart the gap: it is received, not
    -- sent.
    _ -> (sends before, [])
  where
    before = modelSilence model
    engine = traceEngine trace
    keepAlive :: Word64
    keepAlive = fromIntegral (negotiatedKeepAlive (engineNegotiated engine))

    -- Each packet the step sends restarts the gap at the step's time. A
    -- packet received, CONNACK included, does not.
    sends silence
      | any isSendOutput (traceOutputs trace) = restart silence
      | otherwise = silence

    restart silence = silence {silenceSince = silenceClock silence, silenceDense = True}

    -- Whether the connection is open or awaiting CONNACK. Before CONNACK, with
    -- an Authentication Method, the engine closes at the point a PINGREQ would
    -- have gone out (see 'tickKeepAlive'), so the gap is held either way.
    pingable =
      case modelConn model of
        Closed -> False
        _ -> True

    isSendOutput (Send _) = True
    isSendOutput _ = False

    isConnectSend (Send (ConnectPacket _)) = True
    isConnectSend _ = False

-- | Whether CONNACK accepts the connection (v3 §3.2.2.3; v5 §3.2.2.2): only
-- reason code 0x00 accepts on 5.0. A code from 0x01 to 0x7F is a Protocol
-- Error ([MQTT-3.2.2-8]) and 0x80 or more a refusal; both leave the session
-- state as it was.
accepted :: ConnAckResult -> Bool
accepted (ConnAckV311 code) = code == ReturnAccepted
accepted (ConnAckV50 code) = getReasonCode code == 0x00

pidText :: PacketId -> String
pidText (PacketId p) = show p

-- | A text property, with the empty text for an absent one.
textToMaybe :: Text -> Maybe Text
textToMaybe t
  | Text.null t = Nothing
  | otherwise = Just t
