-- | A reference model of the conversation, and the invariants every engine
-- step is checked against.
--
-- The model follows the conversation from the outside: the packets the
-- engine sends and the packets the server sends. It knows which outbound
-- packet identifiers are in use, which outbound QoS 2 messages have had
-- PUBREL sent, which acknowledgements are owed, in order, and what the
-- server has defined and used on our side of the connection. Each output is
-- checked against it, and each violation is tagged with the invariant it
-- breaks.
--
-- Choices where the specification leaves the client free, so that the model
-- never demands more than the engine's documented policy:
--
-- * A SUBSCRIBE or UNSUBSCRIBE identifier is free once its connection closes:
--   neither is session state (v3 §3.1.2.4) nor resent (v3 [MQTT-4.4.0-1]).
-- * A refused CONNACK keeps the outbound session state. An accepted CONNACK
--   with Session Present 0 discards it (v5 [MQTT-3.2.2-5]).
-- * A QoS 1 or 2 PUBLISH counts against the server's Receive Maximum from
--   its send on the current connection, a resend included, until PUBACK,
--   PUBCOMP, or PUBREC with a reason of 0x80 or more ends it (v5
--   [MQTT-3.3.4-7]). A flow whose PUBLISH went out on an earlier connection
--   and whose PUBREL was resent does not count.
-- * The engine's outbound topic aliases are first come, first served and
--   never evicted, so an alias is never redefined to another topic on the
--   same connection. The specification allows redefinition (v5
--   §3.3.2.3.4); the model holds the engine to its documented policy.
-- * The keep-alive gap is held to the Keep Alive only where the engine can
--   keep it: across 'Tick' steps at most 'configPingLead' apart. The gap
--   starts at the last packet sent, the CONNECT included; a CONNACK is
--   received and does not restart it.
-- * An inbound QoS 1 message holds a unit of our Receive Maximum until its
--   PUBACK is sent, a QoS 2 one until its PUBREL arrives (v5 §4.9).
--
-- Every outbound PUBLISH is resolved against the model's own alias table
-- before the other invariants look at it, so they see the topic the server
-- would see.
module Test.Engine.Model
  ( -- * Invariants
    Invariant (..),
    firstViolation,
    -- * Model
    Model,
    initialModel,
    observe,
  )
where

import Control.DeepSeq (NFData)
import Data.ByteString qualified as ByteString
import Data.Data (Data)
import Data.Foldable (toList)
import Data.List (mapAccumL, nub)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (fromMaybe, isJust, isNothing, listToMaybe)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16, Word32, Word64)
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Nanotime (MonoTime (..), tdMag)

import Network.MQTT.Codec (encodePacket)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Engine (Engine (..), FlightTotals, InFlight (..),
                            Negotiated (..), flightTotals, quotaLeft)
import Network.MQTT.Engine qualified as Engine (Stage (..))
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.State (disconnectWith)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Auth qualified as A
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckResult (..),
                                    ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as CA
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as C
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Disconnect qualified as D
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties,
                                    PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as P
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.Packet.Subscribe qualified as S
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..))
import Network.MQTT.Property (Authentication (..), MessageExpiryInterval (..),
                              SessionExpiryInterval (..),
                              SubscriptionIdentifier (NoSubscriptionIdentifier),
                              TopicAlias (..), TopicAliasMaximum (..),
                              getMessageExpiryInterval, packetSizeToWord32)
import Network.MQTT.Property qualified as Property
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (SharedFilter (..), Subscription (..),
                                  SubscriptionFilter (..))
import Network.MQTT.Topic (Topic (..), TopicLevel (..), renderTopicFilter,
                           renderTopicName)
import Test.Engine (Trace (..), closeCode, closed, completed, delivered,
                    renderOutput, sent, testConfig)

-- Invariant -------------------------------------------------------------------

data Invariant
  = UniquePacketIds
  -- ^ a new PUBLISH, SUBSCRIBE or UNSUBSCRIBE never takes an identifier in
  -- use, and the engine holds no identifier twice (v3 [MQTT-2.3.1-2]; v5
  -- [MQTT-2.2.1-3])
  | NoPublishAfterPubrel
  -- ^ once PUBREL is sent, the PUBLISH is never sent again (v3
  -- [MQTT-4.3.3-1]; v5 [MQTT-4.3.3-5])
  | AckOrder
  -- ^ PUBACK and PUBREC in the order the PUBLISHes were received, PUBREL in
  -- the order the PUBRECs were received (v3 [MQTT-4.6.0-2], [MQTT-4.6.0-3],
  -- [MQTT-4.6.0-4])
  | DupRules
  -- ^ DUP is 0 on QoS 0 and on a first send, 1 on a redelivery, and a
  -- redelivery happens only on session resume (v3 [MQTT-3.3.1-1],
  -- [MQTT-3.3.1-2], [MQTT-3.3.1-3], [MQTT-4.4.0-1])
  | NothingBeforeConnAck
  -- ^ CONNECT is the first packet, and nothing else is sent until CONNACK
  -- accepts the connection, except PINGREQ, and AUTH and DISCONNECT on 5.0
  -- when the CONNECT carried an Authentication Method (v3 [MQTT-3.1.0-1],
  -- [MQTT-3.1.0-2], [MQTT-3.14.4-1]; v5 [MQTT-3.1.2-30])
  | DisconnectOnError
  -- ^ on 5.0, a close with 'ClosedProtocolError' on an open connection is
  -- preceded in the same step by DISCONNECT with the same reason code and no
  -- properties; before CONNACK, on 3.1.1, and for every other close but the
  -- user's, no DISCONNECT is sent (v5 §4.13.1)
  | DisconnectExpiry
  -- ^ on 5.0, no DISCONNECT sent after a CONNECT with a Session Expiry
  -- Interval of 0 sets a non-zero one (v5 §3.14.2.2.2)
  | ReceiveMaximum
  -- ^ the QoS 1 and 2 PUBLISHes sent on this connection and not yet
  -- acknowledged never exceed the server's Receive Maximum (v5
  -- [MQTT-3.3.4-7], [MQTT-4.9.0-1], [MQTT-4.9.0-2])
  | MaximumPacketSize
  -- ^ every packet sent encodes, and none sent on an open connection is
  -- larger than the server's Maximum Packet Size (v5 [MQTT-3.2.2-15])
  | TopicAliases
  -- ^ every outbound Topic Alias is from 1 to the server's Topic Alias
  -- Maximum; one sent with an empty topic was defined earlier on the same
  -- connection, one sent with a topic carries the topic it was defined with,
  -- and an empty topic always comes with an alias (v5 [MQTT-3.3.2-7],
  -- [MQTT-3.3.2-8], [MQTT-3.3.2-9], [MQTT-3.2.2-17], [MQTT-3.2.2-18])
  | ReasonCounts
  -- ^ a SUBACK or UNSUBACK with one reason code per filter of the request it
  -- answers completes that request, and only that one, with its codes; any
  -- other count completes nothing, sends nothing but DISCONNECT 0x82 on 5.0,
  -- and closes as a Protocol Error (v3 [MQTT-3.9.3-1]; v5 [MQTT-3.9.3-1],
  -- [MQTT-3.11.3-1])
  | MessageExpiry
  -- ^ an outbound PUBLISH carries a Message Expiry Interval exactly when its
  -- request did, and then one above 0 and at most the requested one (v5
  -- §3.3.2.3.3)
  | AuthRules
  -- ^ AUTH is sent only on 5.0, only when the CONNECT carried an
  -- Authentication Method, and then with that method and reason 0x18 or
  -- 0x19 (v5 [MQTT-4.12.0-5], [MQTT-4.12.0-7], [MQTT-4.12.1-1],
  -- [MQTT-3.15.2-1])
  | KeepAliveGap
  -- ^ on an open connection with a Keep Alive above 0, the time since the
  -- last packet sent never exceeds the Keep Alive at a 'Tick', provided
  -- every 'Tick' since then came at most 'configPingLead' after the one
  -- before (v3 [MQTT-3.1.2-23]; v5 §3.1.2.10)
  | SubscribeAvailability
  -- ^ no SUBSCRIBE sent on an open connection uses a wildcard, a shared
  -- subscription or a Subscription Identifier the server said it does not
  -- support (v5 §3.2.2.3.11 to §3.2.2.3.13)
  | FlightTotalsAgree
  -- ^ the totals the engine keeps beside its in-flight messages are those of
  -- the messages after every step
  | RefusalIsInert
  -- ^ a command whose only output is a local failure leaves the engine as it
  -- was, but for its clock
  | CompletesOnce
  -- ^ a request completes at most once; a publish completes with the outcome
  -- of the acknowledgement that ended its flow (v5 §3.4.2.1, §3.5.2.1,
  -- §3.7.2.1), and QoS 0 publish as sent in the step of its request
  | Deliveries
  -- ^ a PUBLISH received on an open connection is delivered once in that
  -- step, unless the step closes for it; a QoS 2 message is delivered once
  -- until its PUBREL (v5 [MQTT-4.3.3-9]); nothing else is delivered
  | QuotaProgress
  -- ^ on an open connection, the send quota left is the server's Receive
  -- Maximum less the publishes held, no publish waits while quota is left,
  -- and no SUBSCRIBE or UNSUBSCRIBE waits (v5 §4.9)
  | InboundQuota
  -- ^ a new QoS 1 or 2 PUBLISH beyond our Receive Maximum closes with 0x93,
  -- and no other does (v5 [MQTT-3.3.4-9])
  | InboundAliases
  -- ^ an inbound Topic Alias above our Topic Alias Maximum closes with 0x94,
  -- an empty topic with no alias or an unknown one with 0x82, and nothing
  -- else does; a delivered message has the topic its alias stands for and no
  -- alias (v5 [MQTT-3.3.2-10], [MQTT-3.3.2-11], [MQTT-3.3.2-12], §3.3.4)
  | ExpiryCountdown
  -- ^ the first send of a publish carries the requested message, its Message
  -- Expiry Interval less the whole seconds it waited; a request fails with
  -- 'MessageExpired' only at or after its deadline (v5 §3.3.2.3.3)
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | The earliest step that violates an invariant: its index, the invariant
-- and what happened.
firstViolation :: [Trace] -> Maybe (Int, Invariant, String)
firstViolation = go 0 initialModel
  where
    go :: Int -> Model -> [Trace] -> Maybe (Int, Invariant, String)
    go _ _ [] = Nothing
    go i model (t : rest) =
      case observe model t of
        (_, (invariant, message) : _) -> Just (i, invariant, message)
        (model', [])                  -> go (i + 1) model' rest

-- Model -----------------------------------------------------------------------

-- | What the model knows about the conversation so far.
data Model = Model
  { modelConn :: Conn,
    modelOut :: [(PacketId, Stage)],
    -- ^ outbound packet identifiers in use
    modelOwner :: [(PacketId, RequestId)],
    -- ^ the request each outbound identifier answers, while it does
    modelAcksOwed :: [(QoS, PacketId)],
    -- ^ inbound QoS 1 and 2 PUBLISHes on this connection whose PUBACK or
    -- PUBREC has not gone out, in receive order
    modelPubrelOrder :: [PacketId],
    -- ^ QoS 2 messages whose PUBREC has arrived and whose PUBCOMP is still
    -- owed, in PUBREC arrival order; kept across a close, since a resume
    -- resends their PUBRELs in this order (v5 [MQTT-4.6.0-4])
    modelPubrelSent :: [PacketId],
    -- ^ PUBRELs sent on this connection, in send order
    modelReceiveMax :: Int,
    modelMaxPacket :: Maybe Integer,
    modelWildcardAvailable :: Bool,
    modelSharedAvailable :: Bool,
    modelSubIdAvailable :: Bool,
    -- ^ the server's limits from the CONNACK of this connection
    modelQuotaHeld :: [PacketId],
    -- ^ QoS 1 and 2 PUBLISHes sent on this connection and not yet
    -- acknowledged
    modelResendable :: [PacketId],
    -- ^ messages of a resumed session whose PUBLISH may still be resent on
    -- this connection, with DUP=1
    modelAliasMax :: Int,
    -- ^ the server's Topic Alias Maximum; 0 when absent or with no connection
    modelAliases :: [(Word16, Topic)],
    -- ^ outbound topic aliases defined on this connection
    modelRequested :: [(RequestId, (Word64, Message Topic PublishProperties))],
    -- ^ every publish request so far, with its time
    modelCompleted :: [RequestId],
    modelAuthMethod :: Maybe Text,
    -- ^ the Authentication Method of the last CONNECT sent
    modelSessionOutlives :: Bool,
    -- ^ whether the session of this connection outlives it: the Session
    -- Expiry Interval of the DISCONNECT over the CONNACK's over the
    -- CONNECT's on 5.0, CleanSession 0 on 3.1.1
    modelConnectExpiryZero :: Bool,
    -- ^ the last CONNECT sent was on 5.0 with a Session Expiry Interval of 0
    modelHasSession :: Bool,
    -- ^ a CONNACK has accepted a connection since the last CONNECT with
    -- Clean Start 1, so that the client holds session state
    modelOurReceiveMax :: Int,
    modelOurAliasMax :: Word16,
    -- ^ our Receive Maximum and Topic Alias Maximum from the last CONNECT
    modelInboundUnacked :: [PacketId],
    -- ^ inbound QoS 1 and 2 messages holding a unit of our Receive Maximum
    modelInboundAliases :: [(Word16, Topic)],
    -- ^ inbound topic aliases the server defined on this connection
    modelInboundQoS2 :: [PacketId],
    -- ^ inbound QoS 2 messages delivered and not yet released
    modelSilence :: Silence
  }
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

initialModel :: Model
initialModel =
  Model
    { modelConn = Closed,
      modelOut = [],
      modelOwner = [],
      modelAcksOwed = [],
      modelPubrelOrder = [],
      modelPubrelSent = [],
      modelReceiveMax = 65535,
      modelMaxPacket = Nothing,
      modelWildcardAvailable = True,
      modelSharedAvailable = True,
      modelSubIdAvailable = True,
      modelQuotaHeld = [],
      modelResendable = [],
      modelAliasMax = 0,
      modelAliases = [],
      modelRequested = [],
      modelCompleted = [],
      modelAuthMethod = Nothing,
      modelSessionOutlives = False,
      modelConnectExpiryZero = False,
      modelHasSession = False,
      modelOurReceiveMax = 65535,
      modelOurAliasMax = 0,
      modelInboundUnacked = [],
      modelInboundAliases = [],
      modelInboundQoS2 = [],
      modelSilence = Silence 0 Nothing True
    }

-- | Time as the 'KeepAliveGap' rule sees it, in nanoseconds.
data Silence = Silence
  { silenceClock :: Word64,
    -- ^ the time of the latest 'Tick', or 0 before the first
    silenceSince :: Maybe Word64,
    -- ^ the time of the last packet sent, if any
    silenceDense :: Bool
    -- ^ every 'Tick' since 'silenceSince' came at most 'configPingLead'
    -- after the one before
  }
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | The connection, as seen on the wire.
data Conn
  = Closed
  | AwaitingConnAck Bool
  -- ^ CONNECT sent with this clean flag
  | Open
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | Why an outbound packet identifier is in use.
data Stage
  = AwaitPuback (Message Topic PublishProperties)
  | AwaitPubrec (Message Topic PublishProperties)
  | AwaitPubcomp
  | AwaitSuback Int
  | AwaitUnsuback Int
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

isSubStage :: Stage -> Bool
isSubStage (AwaitSuback _)   = True
isSubStage (AwaitUnsuback _) = True
isSubStage _                 = False

publishStage :: Stage -> Bool
publishStage (AwaitPuback _) = True
publishStage (AwaitPubrec _) = True
publishStage _               = False

-- | What the engine must do with a PUBLISH it receives on an open connection.
data Verdict
  = Accept (Maybe PacketId) (Message Topic PublishProperties)
  | Duplicate
  | Refuse Invariant ReasonCode
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- Steps -----------------------------------------------------------------------

-- | Feed one step to the model: the input first, then each output in order.
observe :: Model -> Trace -> (Model, [(Invariant, String)])
observe model t =
  ( finished {modelSilence = silence},
    concat found
      ++ gaps
      ++ messageExpiry requested t
      ++ expiredOnTime requested t
      ++ engineState (traceEngine t)
      ++ disconnectOnError (modelConn model) (isConnAck (traceInput t)) t
      ++ reasonCounts model t
      ++ refusalIsInert t
      ++ completesOnce model t
      ++ deliveries model t
      ++ quotaProgress finished (traceEngine t)
  )
  where
    requested :: Model
    requested = request t model

    (outputsDone, found) = mapAccumL (output t) (input (traceInput t) requested) (traceOutputs t)

    finished :: Model
    finished = settle (traceOutputs t) outputsDone

    (silence, gaps) = keepAliveGap model t

-- | Record a publish request, with its time.
request :: Trace -> Model -> Model
request t model = case traceInput t of
  Command (CmdPublish r m) -> model {modelRequested = (r, (unMonoTime (traceTime t), m)) : modelRequested model}
  _ -> model

-- | The requests a step completes are done: an identifier whose request
-- failed answers nothing any more.
settle :: [Output] -> Model -> Model
settle outputs model =
  model
    { modelCompleted = map fst done ++ modelCompleted model,
      modelOwner = [(p, r) | (p, r) <- modelOwner model, r `notElem` failed]
    }
  where
    done :: [(RequestId, Outcome)]
    done = completed outputs

    failed :: [RequestId]
    failed = [r | (r, LocalFailure _) <- done]

isConnAck :: Input -> Bool
isConnAck (Received (ConnAckPacket _)) = True
isConnAck _                            = False

-- | What a received packet changes. The engine acts on packets only on an
-- open connection, and on CONNACK only while waiting for it.
input :: Input -> Model -> Model
input (Received packet) model =
  case (modelConn model, packet) of
    -- A CONNACK is judged by reason, then refusal, then method, then
    -- Session Present; any failure keeps the session state.
    (AwaitingConnAck clean, ConnAckPacket ca)
      | accepted (connAckResult ca)
          && not (connAckSessionPresent ca && (clean || not (modelHasSession model)))
          && textToMaybe (propAuthenticationMethod (CA.propAuthentication (connAckProperties ca))) == modelAuthMethod model ->
          if connAckSessionPresent ca
            then opened {modelResendable = [pid | (pid, stage) <- modelOut model, publishStage stage]}
            else
              opened
                { modelOut = filter (isSubStage . snd) (modelOut model),
                  modelResendable = [],
                  modelPubrelOrder = [],
                  modelInboundQoS2 = []
                }
      | otherwise -> model
      where
        props = connAckProperties ca
        opened =
          model
            { modelConn = Open,
              modelReceiveMax = fromIntegral (Property.getReceiveMaximum (CA.propReceiveMaximum props)),
              modelMaxPacket = toInteger <$> packetSizeToWord32 (CA.propMaximumPacketSize props),
              modelWildcardAvailable = CA.propWildcardSubscriptionAvailable props,
              modelSharedAvailable = CA.propSharedSubscriptionAvailable props,
              modelSubIdAvailable = CA.propSubscriptionIdentifierAvailable props,
              modelQuotaHeld = [],
              modelAliasMax = fromIntegral (getTopicAliasMaximum (CA.propTopicAliasMaximum props)),
              modelAliases = [],
              modelHasSession = True,
              modelSessionOutlives =
                maybe (modelSessionOutlives model) (> SessionEndsOnClose) (CA.propSessionExpiryInterval props)
            }
    (Open, PublishPacket p) ->
      case (messageQoS (publishMessage p), publishPacketId p) of
        (AtMostOnce, _) -> judged
        (_, Nothing) -> judged
        (qos, Just pid) -> judged {modelAcksOwed = modelAcksOwed model ++ [(qos, pid)]}
      where
        judged = fst (verdict model p)
    (Open, PubAckPacket a) -> release (ackPacketId a) isPuback model
    (Open, PubRecPacket a)
      | Just (AwaitPubrec _) <- lookup (ackPacketId a) (modelOut model) ->
          if getReasonCode (ackReason a) >= 0x80
            then release (ackPacketId a) (const True) model
            else model {modelPubrelOrder = modelPubrelOrder model ++ [ackPacketId a]}
    (Open, PubCompPacket a) ->
      (release (ackPacketId a) (== AwaitPubcomp) model)
        { modelPubrelOrder = filter (/= ackPacketId a) (modelPubrelOrder model),
          modelPubrelSent = filter (/= ackPacketId a) (modelPubrelSent model)
        }
    (Open, PubRelPacket a) ->
      model
        { modelInboundQoS2 = filter (/= ackPacketId a) (modelInboundQoS2 model),
          modelInboundUnacked = filter (/= ackPacketId a) (modelInboundUnacked model)
        }
    (Open, SubAckPacket s) -> release (ackPacketId s) isSuback model
    (Open, UnsubAckPacket u) -> release (ackPacketId u) isUnsuback model
    _ -> model
  where
    isPuback, isSuback, isUnsuback :: Stage -> Bool
    isPuback (AwaitPuback _) = True
    isPuback _               = False
    isSuback (AwaitSuback _) = True
    isSuback _               = False
    isUnsuback (AwaitUnsuback _) = True
    isUnsuback _                 = False
input _ model = model

-- | Free an identifier if its stage is the one the acknowledgement ends. Its
-- unit of the send quota, if any, is given back.
release :: PacketId -> (Stage -> Bool) -> Model -> Model
release pid ends model =
  case lookup pid (modelOut model) of
    Just stage
      | ends stage ->
          model
            { modelOut = filter ((/= pid) . fst) (modelOut model),
              modelOwner = filter ((/= pid) . fst) (modelOwner model),
              modelQuotaHeld = filter (/= pid) (modelQuotaHeld model),
              modelResendable = filter (/= pid) (modelResendable model)
            }
    _ -> model

-- | What the engine must do with a PUBLISH received on an open connection,
-- and the model once it has. The Topic Alias is judged first, then our
-- Receive Maximum, then whether a QoS 2 message is a duplicate.
verdict :: Model -> Publish -> (Model, Verdict)
verdict model p =
  case resolveInbound model (publishMessage p) of
    Left rc -> (model, Refuse InboundAliases rc)
    Right (aliases, resolved) ->
      let defined = model {modelInboundAliases = aliases}
          unacked = modelInboundUnacked model
       in case (messageQoS resolved, publishPacketId p) of
            (AtMostOnce, Nothing) -> (defined, Accept Nothing resolved)
            (_, Nothing) -> (defined, Refuse Deliveries (ReasonCode 0x82))
            (AtMostOnce, Just _) -> (defined, Refuse Deliveries (ReasonCode 0x82))
            (qos, Just pid)
              | pid `notElem` unacked && length unacked >= modelOurReceiveMax model ->
                  (defined, Refuse InboundQuota (ReasonCode 0x93))
              | qos == ExactlyOnce && pid `elem` modelInboundQoS2 model -> (counted, Duplicate)
              | qos == ExactlyOnce -> (counted {modelInboundQoS2 = pid : modelInboundQoS2 model}, Accept (Just pid) resolved)
              | otherwise -> (counted, Accept (Just pid) resolved)
              where
                counted = defined {modelInboundUnacked = if pid `elem` unacked then unacked else pid : unacked}

-- | The topic an inbound PUBLISH stands for, with the alias table once it is
-- read; or the reason code it closes with.
resolveInbound :: Model -> Message PublishTopic PublishProperties -> Either ReasonCode ([(Word16, Topic)], Message Topic PublishProperties)
resolveInbound model m =
  case messageTopic m of
    Named topic
      | Text.null (renderTopicName topic) -> Left (ReasonCode 0x82)
      | otherwise -> Right (table, m {messageTopic = topic})
    NamedWithAlias topic alias
      | badAlias alias -> Left (ReasonCode 0x94)
      | otherwise -> Right ((getTopicAlias alias, topic) : filter ((/= getTopicAlias alias) . fst) table, m {messageTopic = topic})
    AliasOnly alias
      | badAlias alias -> Left (ReasonCode 0x94)
      | otherwise -> maybe (Left (ReasonCode 0x82)) (\topic -> Right (table, m {messageTopic = topic})) (lookup (getTopicAlias alias) table)
  where
    table = modelInboundAliases model

    badAlias :: TopicAlias -> Bool
    badAlias alias = getTopicAlias alias == 0 || getTopicAlias alias > modelOurAliasMax model

-- | Check one output against the model, then apply it.
output :: Trace -> Model -> Output -> (Model, [(Invariant, String)])
output t model out =
  case out of
    Send packet ->
      let (aliased, aliasViolations, resolved) = resolveAliases model packet
          model' = sentPacket t resolved aliased
       in ( model',
            aliasViolations
              ++ checkSend resume version aliased resolved
              ++ checkAuth version aliased packet
              ++ checkLimits version model packet
              ++ checkDisconnect model packet
              ++ countdown t model resolved
          )
    Close _ -> (closedModel model, [])
    _ -> (model, [])
  where
    resume = isConnAck (traceInput t)
    version = engineVersion (traceEngine t)

-- | A connection ended: SUBSCRIBE and UNSUBSCRIBE identifiers are free, and
-- the acknowledgements owed on it are gone. An accepted connection whose
-- session does not outlive it ends the session.
closedModel :: Model -> Model
closedModel model =
  model
    { modelConn = Closed,
      modelOut = filter (\entry -> not (isSubStage (snd entry)) && not ends) (modelOut model),
      modelAcksOwed = [],
      modelPubrelSent = [],
      modelPubrelOrder = if ends then [] else modelPubrelOrder model,
      modelInboundQoS2 = if ends then [] else modelInboundQoS2 model,
      modelHasSession = modelHasSession model && not ends,
      modelQuotaHeld = [],
      modelResendable = [],
      modelMaxPacket = Nothing,
      modelAliasMax = 0,
      modelAliases = [],
      modelInboundUnacked = []
    }
  where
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
       in case messageTopic msg of
            Named topic ->
              (model, [(TopicAliases, "empty Topic Name with no Topic Alias (v5 §3.3.2.1)") | Text.null (renderTopicName topic)], packet)
            NamedWithAlias topic alias -> useAlias p alias (Just topic)
            AliasOnly alias -> useAlias p alias Nothing
    _ -> (model, [], packet)
  where
    useAlias :: Publish -> TopicAlias -> Maybe Topic -> (Model, [(Invariant, String)], Packet)
    useAlias p alias sentTopic =
      let number = getTopicAlias alias
          resolve topic' = PublishPacket p {publishMessage = (publishMessage p) {messageTopic = Named topic'}}
          range =
            [ ( TopicAliases,
                "Topic Alias " ++ show number ++ " outside 1 to the server's Topic Alias Maximum "
                  ++ show (modelAliasMax model)
              )
            | number == 0 || fromIntegral number > modelAliasMax model
            ]
       in case (lookup number (modelAliases model), sentTopic) of
            (Nothing, Nothing) ->
              (model, range ++ [(TopicAliases, "Topic Alias " ++ show number ++ " used before it was defined")], PublishPacket p)
            (Nothing, Just topic) ->
              (model {modelAliases = (number, topic) : modelAliases model}, range, resolve topic)
            (Just defined, Nothing) -> (model, range, resolve defined)
            (Just defined, Just topic)
              | defined == topic -> (model, range, resolve defined)
              | otherwise ->
                  ( model {modelAliases = (number, topic) : filter ((/= number) . fst) (modelAliases model)},
                    range ++ [(TopicAliases, "Topic Alias " ++ show number ++ " defined as " ++ show defined ++ " sent with " ++ show topic)],
                    resolve topic
                  )

-- | Apply a sent packet to the model. A CONNECT with Clean Start 1 discards
-- the session state when it is sent (v5 [MQTT-3.1.2-4]). The request an
-- identifier answers is the engine's record of it after the step.
sentPacket :: Trace -> Packet -> Model -> Model
sentPacket t packet model =
  case packet of
    ConnectPacket c ->
      (if connectCleanStart c then discarded else model)
        { modelConn = AwaitingConnAck (connectCleanStart c),
          modelSessionOutlives = connectOutlives c,
          modelConnectExpiryZero =
            connectVersion c == MQTT50 && C.propSessionExpiryInterval (connectProperties c) == SessionEndsOnClose,
          modelAcksOwed = [],
          modelPubrelSent = [],
          modelQuotaHeld = [],
          modelResendable = [],
          modelMaxPacket = Nothing,
          modelAliasMax = 0,
          modelAliases = [],
          modelAuthMethod = textToMaybe (propAuthenticationMethod (C.propAuthentication (connectProperties c))),
          modelOurReceiveMax = fromIntegral (Property.getReceiveMaximum (C.propReceiveMaximum (connectProperties c))),
          modelOurAliasMax = getTopicAliasMaximum (C.propTopicAliasMaximum (connectProperties c)),
          modelInboundUnacked = [],
          modelInboundAliases = []
        }
    -- A Session Expiry Interval in our DISCONNECT replaces the session's (v5
    -- §3.14.2.2.2).
    DisconnectPacket d ->
      closedModel
        model
          { modelSessionOutlives =
              maybe (modelSessionOutlives model) (> SessionEndsOnClose) (D.propSessionExpiryInterval (disconnectProperties d))
          }
    PublishPacket p
      | Just pid <- publishPacketId p ->
          let msg = plainMessage (publishMessage p)
              stage = if messageQoS msg == ExactlyOnce then AwaitPubrec msg else AwaitPuback msg
              counted =
                model
                  { modelQuotaHeld = modelQuotaHeld model ++ [pid | pid `notElem` modelQuotaHeld model],
                    modelResendable = filter (/= pid) (modelResendable model)
                  }
           in case lookup pid (modelOut model) of
                Nothing -> (owned pid counted) {modelOut = modelOut model ++ [(pid, stage)]}
                Just _ -> counted
    SubscribePacket s -> claim (subscribePacketId s) (AwaitSuback (length (subscribeSubscriptions s)))
    UnsubscribePacket u -> claim (unsubscribePacketId u) (AwaitUnsuback (length (unsubscribeFilters u)))
    PubRelPacket a ->
      let pid = ackPacketId a
       in model
            { modelOut = [(k, if k == pid && isPubrec v then AwaitPubcomp else v) | (k, v) <- modelOut model],
              modelPubrelSent = modelPubrelSent model ++ [pid]
            }
    PubAckPacket a ->
      model
        { modelAcksOwed = dropHead (AtLeastOnce, ackPacketId a) (modelAcksOwed model),
          modelInboundUnacked = filter (/= ackPacketId a) (modelInboundUnacked model)
        }
    PubRecPacket a -> model {modelAcksOwed = dropHead (ExactlyOnce, ackPacketId a) (modelAcksOwed model)}
    _ -> model
  where
    claim pid stage
      | Nothing <- lookup pid (modelOut model) = (owned pid model) {modelOut = modelOut model ++ [(pid, stage)]}
      | otherwise = model
    owned pid m =
      m {modelOwner = [(pid, r) | Just r <- [ownerOf (traceEngine t) pid]] ++ filter ((/= pid) . fst) (modelOwner m)}
    isPubrec (AwaitPubrec _) = True
    isPubrec _               = False
    discarded =
      model
        { modelOut = filter (isSubStage . snd) (modelOut model),
          modelHasSession = False,
          modelPubrelOrder = [],
          modelInboundQoS2 = []
        }

-- | The request of the engine's flight with this identifier.
ownerOf :: Engine -> PacketId -> Maybe RequestId
ownerOf engine pid = listToMaybe [r | f <- toList (engineInFlight engine), flightPacketId f == pid, Just r <- [flightRequestId f]]

dropHead :: Eq a => a -> [a] -> [a]
dropHead x (y : ys) | x == y = ys
dropHead _ ys = ys

-- Checks on a packet sent -----------------------------------------------------

-- | Every violation of the connection, identifier, DUP and order rules a
-- sent packet commits.
checkSend :: Bool -> ProtocolVersion -> Model -> Packet -> [(Invariant, String)]
checkSend resume version model packet =
  connection ++ identifiers ++ order
  where
    connection =
      case (modelConn model, packet) of
        (Open, ConnectPacket _) -> [(NothingBeforeConnAck, "CONNECT on an open connection [MQTT-3.1.0-2]")]
        (Open, _) -> []
        (Closed, ConnectPacket _) -> []
        (Closed, _) -> [(NothingBeforeConnAck, "packet sent with no connection open [MQTT-3.1.0-1], [MQTT-3.14.4-1]")]
        -- A DISCONNECT in the step that handles a CONNACK answers a Protocol
        -- Error in that CONNACK (v5 §4.13.1).
        (AwaitingConnAck _, DisconnectPacket _) | resume -> []
        (AwaitingConnAck _, AuthPacket _) | withMethod -> []
        (AwaitingConnAck _, DisconnectPacket _) | withMethod -> []
        (AwaitingConnAck _, PingReqPacket) | not withMethod -> []
        (AwaitingConnAck _, _) -> [(NothingBeforeConnAck, "packet sent before CONNACK [MQTT-3.1.2-30]")]

    withMethod = version == MQTT50 && isJust (modelAuthMethod model)

    identifiers =
      case packet of
        PublishPacket p     -> publish p
        SubscribePacket s   -> fresh (subscribePacketId s)
        UnsubscribePacket u -> fresh (unsubscribePacketId u)
        _                   -> []

    fresh pid =
      case lookup pid (modelOut model) of
        Nothing -> []
        Just stage -> [(UniquePacketIds, "identifier " ++ pidText pid ++ " already in use: " ++ show stage)]

    publish p =
      let msg = plainMessage (publishMessage p)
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

    -- A PUBLISH under an identifier still held by an unfinished message is a
    -- redelivery when it is the same message with DUP=1. A resend of a
    -- resumed session may wait for the send quota (v5 §4.9), so it is
    -- allowed in any step until it has been resent once on the connection.
    redelivery pid original msg dup
      | dup && withoutExpiry original /= withoutExpiry msg =
          [(UniquePacketIds, "identifier " ++ pidText pid ++ " reused for a different message")]
      | dup && not resendable =
          [(DupRules, "redelivery of " ++ pidText pid ++ " outside session resume [MQTT-4.4.0-1]")]
      | dup = []
      | otherwise =
          (UniquePacketIds, "identifier " ++ pidText pid ++ " already in use")
            : [(DupRules, "redelivery of " ++ pidText pid ++ " has DUP=0 [MQTT-3.3.1-1]") | resendable && original == msg]
      where
        resendable = pid `elem` modelResendable model

    withoutExpiry m = m {messageProperties = (messageProperties m) {P.propMessageExpiryInterval = NoMessageExpiryInterval}}

    -- PUBRELs follow PUBREC arrival order, first sends and resends alike (v5
    -- [MQTT-4.6.0-4]).
    order =
      case packet of
        PubAckPacket a -> owed (AtLeastOnce, ackPacketId a)
        PubRecPacket a -> owed (ExactlyOnce, ackPacketId a)
        PubRelPacket a ->
          case [p | p <- modelPubrelOrder model, p `notElem` modelPubrelSent model] of
            next : _ | next == ackPacketId a -> []
            pending ->
              [ ( AckOrder,
                  "PUBREL " ++ pidText (ackPacketId a) ++ " out of order; PUBRECs owed: " ++ show (map pidText pending) ++ " [MQTT-4.6.0-4]"
                )
              ]
        _ -> []

    owed acknowledgement =
      case modelAcksOwed model of
        next : _ | next == acknowledgement -> []
        pending ->
          [ ( AckOrder,
              "acknowledgement " ++ show acknowledgement ++ " out of receive order; owed: " ++ show pending ++ " [MQTT-4.6.0-2], [MQTT-4.6.0-3]"
            )
          ]

-- | The 'AuthRules' invariant, with the model before the send.
checkAuth :: ProtocolVersion -> Model -> Packet -> [(Invariant, String)]
checkAuth version model packet =
  case packet of
    AuthPacket a ->
      [(AuthRules, "AUTH sent on MQTT 3.1.1") | version /= MQTT50]
        ++ [(AuthRules, "AUTH sent without an Authentication Method in CONNECT [MQTT-4.12.0-7]") | Nothing <- [modelAuthMethod model]]
        ++ [ ( AuthRules,
               "AUTH method " ++ show sentMethod ++ " differs from the CONNECT's " ++ show (modelAuthMethod model) ++ " [MQTT-4.12.0-5]"
             )
           | isJust (modelAuthMethod model),
             sentMethod /= modelAuthMethod model
           ]
        ++ [(AuthRules, "AUTH with reason " ++ show (authReason a) ++ " from a client [MQTT-3.15.2-1]") | getReasonCode (authReason a) `notElem` [0x18, 0x19]]
      where
        sentMethod = textToMaybe (propAuthenticationMethod (A.propAuthentication (authProperties a)))
    _ -> []

-- | The 'DisconnectExpiry' rule, with the model before the send.
checkDisconnect :: Model -> Packet -> [(Invariant, String)]
checkDisconnect model packet =
  [ (DisconnectExpiry, "DISCONNECT with " ++ show interval ++ " after a CONNECT with Session Expiry Interval 0 (v5 §3.14.2.2.2)")
  | modelConnectExpiryZero model,
    DisconnectPacket d <- [packet],
    Just interval <- [D.propSessionExpiryInterval (disconnectProperties d)],
    interval > SessionEndsOnClose
  ]

-- | The packet encodes; on an open connection, the flow-control, packet-size
-- and availability limits, with the model before the send.
checkLimits :: ProtocolVersion -> Model -> Packet -> [(Invariant, String)]
checkLimits version before packet =
  case encodePacket version packet of
    Left err -> [(MaximumPacketSize, "packet sent that does not encode: " ++ show err)]
    Right bytes
      | modelConn before /= Open -> []
      | otherwise -> quota ++ size (toInteger (ByteString.length bytes)) ++ availability
  where
    availability =
      [ (SubscribeAvailability, "SUBSCRIBE with " ++ what ++ ", which the CONNACK said is not supported")
      | SubscribePacket s <- [packet],
        let filters = map subscriptionFilter (toList (subscribeSubscriptions s)),
        (used, what) <-
          [ (any wildcard filters && not (modelWildcardAvailable before), "a wildcard (v5 §3.2.2.3.11)"),
            (any shared filters && not (modelSharedAvailable before), "a shared subscription (v5 §3.2.2.3.13)"),
            (S.propSubscriptionIdentifier (subscribeProperties s) /= NoSubscriptionIdentifier && not (modelSubIdAvailable before), "a Subscription Identifier (v5 §3.2.2.3.12)")
          ],
        used
      ]
    wildcard f = Text.any (\c -> c == '+' || c == '#') (filterText f)
    filterText (PlainFilter filt) = renderTopicFilter filt
    filterText (SharedSubscription (SharedFilter _ filt)) = renderTopicFilter filt
    shared (SharedSubscription _) = True
    shared (PlainFilter _)        = False
    -- The model after the send holds the publish's unit of quota.
    held = length (modelQuotaHeld before) + fromEnum newUnit
    newUnit = case packet of
      PublishPacket p | Just pid <- publishPacketId p -> pid `notElem` modelQuotaHeld before
      _ -> False
    quota =
      [ ( ReceiveMaximum,
          show held ++ " QoS > 0 PUBLISHes unacknowledged, Receive Maximum " ++ show (modelReceiveMax before) ++ " [MQTT-3.3.4-7], [MQTT-4.9.0-2]"
        )
      | newUnit,
        held > modelReceiveMax before
      ]
    size len =
      [ (MaximumPacketSize, show len ++ "-byte packet sent, Maximum Packet Size " ++ show limit ++ " [MQTT-3.2.2-15]")
      | Just limit <- [modelMaxPacket before],
        len > limit
      ]

-- | The 'ExpiryCountdown' rule on a first send: the PUBLISH, its alias
-- resolved, is the requested message with the interval less the whole
-- seconds since the request.
countdown :: Trace -> Model -> Packet -> [(Invariant, String)]
countdown t model packet =
  case packet of
    PublishPacket p
      | not (publishDup p) ->
          case requestOf t p >>= (`lookup` modelRequested model) of
            Nothing -> [(ExpiryCountdown, "first send of PUBLISH " ++ show (publishPacketId p) ++ " with no publish request")]
            Just (requestedAt, m) ->
              case expected requestedAt m of
                Nothing -> [(ExpiryCountdown, "PUBLISH sent " ++ show (waited requestedAt) ++ " s after its request, past its Message Expiry Interval")]
                Just e
                  | e /= plainMessage (publishMessage p) -> [(ExpiryCountdown, "first send carries " ++ show (publishMessage p) ++ ", expected " ++ show e)]
                  | otherwise -> []
    _ -> []
  where
    now :: Word64
    now = unMonoTime (traceTime t)

    waited :: Word64 -> Word64
    waited requestedAt = (now - requestedAt) `div` 1000000000

    expected :: Word64 -> Message Topic PublishProperties -> Maybe (Message Topic PublishProperties)
    expected requestedAt m =
      case getMessageExpiryInterval (P.propMessageExpiryInterval (messageProperties m)) of
        Nothing -> Just m
        Just interval
          | toInteger interval > toInteger (waited requestedAt) ->
              Just m {messageProperties = (messageProperties m) {P.propMessageExpiryInterval = left}}
          | otherwise -> Nothing
          where
            left = MessageExpiryInterval (interval - fromIntegral (waited requestedAt))

-- | The request a PUBLISH sent in this step answers: a QoS 0 one is sent in
-- the step of its own request; a QoS 1 or 2 one belongs to the in-flight
-- message with its packet identifier after the step.
requestOf :: Trace -> Publish -> Maybe RequestId
requestOf t p =
  case (publishPacketId p, traceInput t) of
    (Nothing, Command (CmdPublish r _)) -> Just r
    (Nothing, _) -> Nothing
    (Just pid, _) ->
      listToMaybe
        [ r
        | f <- toList (engineInFlight (traceEngine t)),
          flightPacketId f == pid,
          Engine.Published {} <- [flightStage f],
          Just r <- [flightRequestId f]
        ]

-- Checks on a whole step ------------------------------------------------------

-- | The DISCONNECT-before-close rule over one step's outputs. The connection
-- was open at the start of the step when the model says 'Open'. A step that
-- handles a CONNACK may also be awaiting it, because a Protocol Error in that
-- CONNACK is answered with DISCONNECT too (v5 §4.13.1).
disconnectOnError :: Conn -> Bool -> Trace -> [(Invariant, String)]
disconnectOnError conn connAckStep t =
  concat (zipWith check [0 :: Int ..] outputs)
  where
    outputs = traceOutputs t
    awaiting = case conn of
      AwaitingConnAck _ -> True
      _                 -> False
    open50 = engineVersion (traceEngine t) == MQTT50 && (conn == Open || (connAckStep && awaiting))
    disconnects = [(i, d) | (i, Send (DisconnectPacket d)) <- zip [0 :: Int ..] outputs]
    check i (Close reason) =
      case reason of
        ClosedByUser -> []
        -- A failed authentication on an open 5.0 connection may be preceded
        -- by DISCONNECT 0x80, Unspecified error (v5 [MQTT-4.12.1-2]).
        ClosedAuthFailed _
          | open50 ->
              [ (DisconnectOnError, "close for a failed authentication preceded by " ++ show [disconnectReason d | (_, d) <- disconnects])
              | any (\(j, d) -> j < i && d /= disconnectWith (ReasonCode 0x80)) disconnects
              ]
        _
          | Just rc <- closeCode reason
          , open50 ->
              [ (DisconnectOnError, "close with " ++ show rc ++ " not preceded by DISCONNECT with that code (v5 §4.13.1)")
              | [d == disconnectWith rc | (j, d) <- disconnects, j < i] /= [True]
              ]
        _ -> [(DisconnectOnError, "DISCONNECT sent before a close for " ++ show reason) | not (null disconnects)]
    check _ _ = []

-- | The 'ReasonCounts' rule over one step, with the model before it.
reasonCounts :: Model -> Trace -> [(Invariant, String)]
reasonCounts model t =
  case (modelConn model, traceInput t) of
    (Open, Received (SubAckPacket s))
      | Just (AwaitSuback n) <- lookup (ackPacketId s) (modelOut model) ->
          answer "SUBACK" (ackPacketId s) n (toList (ackReason s)) SubscribeResult
    (Open, Received (UnsubAckPacket u))
      | Just (AwaitUnsuback n) <- lookup (ackPacketId u) (modelOut model) ->
          case engineVersion (traceEngine t) of
            MQTT50 -> answer "UNSUBACK" (ackPacketId u) n (toList (ackReason u)) UnsubscribeResult
            MQTT311 -> answer "UNSUBACK" (ackPacketId u) 0 [] UnsubscribeResult
    _ -> [(ReasonCounts, "request completed without the acknowledgement that answers it: " ++ show results) | not (null results)]
  where
    outputs = traceOutputs t
    results = [(r, o) | (r, o) <- completed outputs, isResult o]
    isResult (SubscribeResult _)   = True
    isResult (UnsubscribeResult _) = True
    isResult _                     = False
    answer name pid n reasons result
      | length reasons == n =
          [ (ReasonCounts, name ++ " with " ++ show n ++ " reason codes completed " ++ show results ++ ", expected " ++ show expected)
          | results /= expected || not (null (closed outputs))
          ]
      | otherwise =
          [ (ReasonCounts, name ++ " with " ++ show (length reasons) ++ " reason codes for " ++ show n ++ " filters completed " ++ show results)
          | not (null results)
          ]
            ++ [ (ReasonCounts, name ++ " with " ++ show (length reasons) ++ " reason codes for " ++ show n ++ " filters sent " ++ show (sent outputs))
               | sent outputs /= [DisconnectPacket (disconnectWith (ReasonCode 0x82)) | engineVersion (traceEngine t) == MQTT50]
               ]
            ++ [ (ReasonCounts, name ++ " with " ++ show (length reasons) ++ " reason codes for " ++ show n ++ " filters closed " ++ show (closed outputs))
               | map closeCode (closed outputs) /= [Just (ReasonCode 0x82)]
               ]
      where
        expected = [(r, result reasons) | Just r <- [lookup pid (modelOwner model)]]

-- | The 'MessageExpiry' rule on every PUBLISH a step sends.
messageExpiry :: Model -> Trace -> [(Invariant, String)]
messageExpiry model t =
  concat [check p | Send (PublishPacket p) <- traceOutputs t]
  where
    check p =
      let sentInterval = getMessageExpiryInterval (P.propMessageExpiryInterval (messageProperties (publishMessage p)))
          requested = expiryOf . snd <$> (requestOf t p >>= (`lookup` modelRequested model))
       in case (requested, sentInterval) of
            (Just Nothing, Nothing) -> []
            (Just (Just original), Just left) | left > 0 && left <= original -> []
            _ ->
              [ ( MessageExpiry,
                  "PUBLISH " ++ show (publishPacketId p) ++ " sent with interval " ++ show sentInterval ++ " for a request with " ++ show requested
                )
              ]

-- | The other half of 'ExpiryCountdown': 'MessageExpired' comes at or after
-- the deadline of a request with an interval.
expiredOnTime :: Model -> Trace -> [(Invariant, String)]
expiredOnTime model t =
  [ (ExpiryCountdown, "request " ++ show r ++ " expired at " ++ show now ++ " ns, requested as " ++ show (fmap (fmap expiryOf) requested))
  | (r, LocalFailure MessageExpired) <- completed (traceOutputs t),
    let requested = lookup r (modelRequested model),
    case requested of
      Just (requestedAt, m) | Just i <- expiryOf m -> now < requestedAt + toWord64 i * 1000000000
      _ -> True
  ]
  where
    now :: Word64
    now = unMonoTime (traceTime t)

    toWord64 :: Word32 -> Word64
    toWord64 = fromIntegral

expiryOf :: Message Topic PublishProperties -> Maybe Word32
expiryOf = getMessageExpiryInterval . P.propMessageExpiryInterval . messageProperties

-- | The engine's own record agrees: no identifier is held twice, and the
-- totals it keeps beside the flights are those of the flights.
engineState :: Engine -> [(Invariant, String)]
engineState engine =
  [(UniquePacketIds, "engine holds an identifier twice: " ++ show held) | nub held /= held]
    ++ [ (FlightTotalsAgree, "engine's flight totals " ++ show (engineFlightTotals engine) ++ " are not those of its flights, " ++ show totals)
       | engineFlightTotals engine /= totals
       ]
  where
    totals :: FlightTotals
    totals = flightTotals (engineInFlight engine)

    held :: [PacketId]
    held = map flightPacketId (toList (engineInFlight engine))

-- | A command refused locally changes nothing but the engine's clock.
refusalIsInert :: Trace -> [(Invariant, String)]
refusalIsInert t =
  case (traceInput t, traceOutputs t) of
    (Command _, [Complete _ (LocalFailure err)])
      | traceEngine t /= (traceBefore t) {engineClock = traceTime t} ->
          [(RefusalIsInert, "a command refused with " ++ show err ++ " changed the engine")]
    _ -> []

-- | The 'CompletesOnce' rule over one step, with the model before it.
completesOnce :: Model -> Trace -> [(Invariant, String)]
completesOnce model t =
  [(CompletesOnce, "request " ++ show r ++ " completed again with " ++ show o) | (r, o) <- done, r `elem` modelCompleted model]
    ++ [(CompletesOnce, "requests completed twice in one step: " ++ show (map fst done)) | nub (map fst done) /= map fst done]
    ++ [ (CompletesOnce, "publish outcomes " ++ show outcomes ++ ", expected " ++ show expected)
       | outcomes /= expected
       ]
    ++ [ (CompletesOnce, "request " ++ show r ++ " completed as sent, but it is not a QoS 0 publish of this step")
       | (r, PublishSent) <- done,
         not (qos0Request r)
       ]
  where
    done = completed (traceOutputs t)

    outcomes = [(r, o) | (r, o) <- done, acknowledged o]

    acknowledged (PublishAcknowledged _) = True
    acknowledged (PublishRejected _)     = True
    acknowledged _                       = False

    qos0Request r = case traceInput t of
      Command (CmdPublish r' m) -> r == r' && messageQoS m == AtMostOnce
      _                         -> False

    -- The acknowledgement that ends a flow completes its request, if the
    -- request still waits (v5 §3.4.2.1, §3.5.2.1, §3.7.2.1).
    expected = case (modelConn model, traceInput t) of
      (Open, Received (PubAckPacket a))
        | Just (AwaitPuback _) <- stage a -> owner a (if failure a then PublishRejected (ackReason a) else PublishAcknowledged (ackReason a))
      (Open, Received (PubRecPacket a))
        | Just (AwaitPubrec _) <- stage a, failure a -> owner a (PublishRejected (ackReason a))
      (Open, Received (PubCompPacket a))
        | Just AwaitPubcomp <- stage a -> owner a (PublishAcknowledged (ackReason a))
      _ -> []

    stage a = lookup (ackPacketId a) (modelOut model)
    failure a = getReasonCode (ackReason a) >= 0x80
    owner a o = [(r, o) | Just r <- [lookup (ackPacketId a) (modelOwner model)]]

-- | The 'Deliveries', 'InboundQuota' and 'InboundAliases' rules over one
-- step, with the model before it.
deliveries :: Model -> Trace -> [(Invariant, String)]
deliveries model t =
  case (modelConn model, traceInput t) of
    (Open, Received (PublishPacket p)) ->
      case snd (verdict model p) of
        Refuse invariant rc ->
          [(invariant, "PUBLISH should close with " ++ show rc ++ ", closed " ++ show closes) | closes /= [Just rc]]
            ++ [(Deliveries, "PUBLISH delivered although it closes the connection") | not (null ds)]
        Duplicate ->
          [(Deliveries, "QoS 2 PUBLISH delivered again before its PUBREL [MQTT-4.3.3-9]") | not (null ds)]
            ++ unexpectedClose
        Accept pid m ->
          unexpectedClose
            ++ case ds of
              [(pid', m')]
                | pid' /= pid -> [(Deliveries, "PUBLISH " ++ show pid ++ " delivered as " ++ show pid')]
                | m' /= m -> [(InboundAliases, "delivered " ++ show m' ++ ", expected " ++ show m)]
                | otherwise -> []
              _ -> [(Deliveries, "PUBLISH delivered " ++ show (length ds) ++ " times")]
    _ -> [(Deliveries, "delivered with no PUBLISH received on an open connection: " ++ show (map (renderOutput . uncurry Deliver) ds)) | not (null ds)]
  where
    ds = delivered (traceOutputs t)
    closes = map closeCode (closed (traceOutputs t))
    unexpectedClose =
      [ (if rc == Just (ReasonCode 0x93) then InboundQuota else InboundAliases, "PUBLISH closed with " ++ show rc)
      | rc <- closes
      ]

-- | The 'QuotaProgress' rule after a step, with the model after it.
quotaProgress :: Model -> Engine -> [(Invariant, String)]
quotaProgress model engine
  | modelConn model /= Open = []
  | otherwise =
      [ (QuotaProgress, "quota left " ++ show (quotaLeft engine) ++ ", expected " ++ show left)
      | fromIntegral (quotaLeft engine) /= left
      ]
        ++ [ (QuotaProgress, show (length (engineWaitingPublishes engine)) ++ " publishes wait with quota " ++ show left ++ " left")
           | not (null (engineWaitingPublishes engine)),
             left > 0
           ]
        ++ [ (QuotaProgress, show (length (engineWaitingRequests engine)) ++ " SUBSCRIBE or UNSUBSCRIBE requests wait")
           | not (null (engineWaitingRequests engine))
           ]
  where
    left :: Int
    left = max 0 (modelReceiveMax model - length (modelQuotaHeld model))

-- | The 'KeepAliveGap' rule over one step with the model before it. Every
-- packet sent restarts the gap at the step's time; a packet received,
-- CONNACK included, does not. Before CONNACK the engine may send PINGREQ
-- too; with an Authentication Method it closes instead.
keepAliveGap :: Model -> Trace -> (Silence, [(Invariant, String)])
keepAliveGap model t =
  case traceInput t of
    Tick ->
      let previous = silenceClock before
          dense =
            isNothing (silenceSince before)
              || (silenceDense before && now >= previous && now - previous <= tdMag (configPingLead testConfig))
          since = fromMaybe now (silenceSince before)
          gap = if now >= since then now - since else 0
          violations =
            [ (KeepAliveGap, "silent for " ++ show gap ++ " ns with Keep Alive " ++ show keepAlive ++ " s")
            | modelConn model /= Closed,
              keepAlive > 0,
              dense,
              gap > keepAlive * 1000000000
            ]
       in (sends before {silenceClock = now, silenceSince = Just since, silenceDense = dense}, violations)
    _ -> (sends before, [])
  where
    before = modelSilence model
    now = unMonoTime (traceTime t)
    keepAlive :: Word64
    keepAlive = fromIntegral (Property.getKeepAlive (negotiatedKeepAlive (engineNegotiated (traceEngine t))))
    sends silence
      | null (sent (traceOutputs t)) = silence
      | otherwise = silence {silenceSince = Just now, silenceDense = True}

-- | Whether CONNACK accepts the connection: only reason code 0x00 on 5.0.
accepted :: ConnAckResult -> Bool
accepted (ConnAckV311 rc) = rc == ReturnAccepted
accepted (ConnAckV50 rc)  = getReasonCode rc == 0x00

textToMaybe :: Text -> Maybe Text
textToMaybe t
  | Text.null t = Nothing
  | otherwise = Just t

pidText :: PacketId -> String
pidText (PacketId p) = show p

-- | A PUBLISH's message as the application names it: the topic it names, and
-- empty when an alias alone stands for it.
plainMessage :: Message PublishTopic p -> Message Topic p
plainMessage m = m {messageTopic = named (messageTopic m)}
  where
    named :: PublishTopic -> Topic
    named (Named name)            = name
    named (NamedWithAlias name _) = name
    named (AliasOnly _)           = Topic (TopicLevel Text.empty :| [])
