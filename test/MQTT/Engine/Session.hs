{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Engine.Session": which connection holds session
-- state, and what a resumed session sends again.
module MQTT.Engine.Session
  ( tests,
    -- * Properties
    prop_sessionPresentRule,
    prop_resumedLimitsRefused,
    prop_droppedQoS2Released,
    prop_resendQuota,
    prop_queuedFailAtClose,
    prop_outboundAliasReconnect,
    prop_reconnectResets,
    prop_expiryResendExpired,
    prop_droppedFreedByPubAck,
    prop_expiryQoS2Resend,
    prop_assignedClientId,
    prop_sessionKeptWhileOpen,
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data)
import Data.Default (def)
import Data.Foldable (toList)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (fromMaybe, isJust)
import Data.Word (Word16, Word32, Word64)
import GHC.Generics (Generic)
import Hedgehog (Gen, Property, annotate, cover, forAll, property, withTests,
                 (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Language.Haskell.TH.Syntax (Lift)
import Test.Tasty (TestTree, testGroup)
import Test.Vectors (named)

import Network.MQTT.Core (ClientId (..), PacketId (..), ProtocolVersion (..),
                          QoS (..))
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Engine (ConnState (..), Engine (..), Hold (Holding),
                            InFlight (..), PublishWait (..), SavedFlow (..),
                            SessionState (..), Stage (..), quotaLeft,
                            savedFlows)
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckProperties,
                                    ConnAckResult (..), ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Disconnect qualified as Disconnect
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties,
                                    PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe (SubscribeProperties)
import Network.MQTT.Property (MessageExpiryInterval (..), ReceiveMaximum (..),
                              SessionExpiryInterval (..), TopicAlias (..),
                              TopicAliasMaximum (..), getMessageExpiryInterval)
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (RetainHandling (..), SubscribeOptions (..),
                                  Subscription (..), SubscriptionFilter (..))
import Network.MQTT.Topic (Topic (..), TopicLevel (..))
import Test.Engine (Timed, Trace (..), accepting, ackOf, at, closed, completed,
                    connectFor, disconnectsThenCloses, inbound, outbound,
                    persistent, renderTraces, run, sendsNothing, sent)
import Test.Gen.Core (genVersion)
import Test.Tree (example, prop, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Session"
    [ prop "sessionPresentRule" prop_sessionPresentRule,
      example "resumedLimitsRefused" prop_resumedLimitsRefused,
      example "droppedQoS2Released" prop_droppedQoS2Released,
      example "resendQuota" prop_resendQuota,
      example "queuedFailAtClose" prop_queuedFailAtClose,
      example "outboundAliasReconnect" prop_outboundAliasReconnect,
      example "reconnectResets" prop_reconnectResets,
      example "expiryResendExpired" prop_expiryResendExpired,
      example "droppedFreedByPubAck" prop_droppedFreedByPubAck,
      example "expiryQoS2Resend" prop_expiryQoS2Resend,
      example "assignedClientId" prop_assignedClientId,
      example "sessionKeptWhileOpen" prop_sessionKeptWhileOpen
    ]

--------------------------------------------------------------------------------

-- | The first accepted connection, with a QoS 1 PUBLISH left in flight.
data First = First
  { firstClean        :: Bool,
    firstExpiry       :: SessionExpiryInterval,
    firstServerExpiry :: Maybe SessionExpiryInterval,
    firstEnding       :: Ending
  }
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | How the first connection ends.
data Ending
  = Dropped
  | UserDisconnect (Maybe SessionExpiryInterval)
  | ServerDisconnect
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | An accepted connection, perhaps; reconnects the server refuses, each
-- with its Clean Start; and a last reconnect, accepted with Session Present.
data History = History
  { historyFirst   :: Maybe First,
    historyRefused :: [Bool],
    historyClean   :: Bool,
    historyPresent :: Bool
  }
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | The client holds session state when the last accepted connection's
-- session outlives it, by the Session Expiry Interval of its DISCONNECT over
-- its CONNACK's over its CONNECT's on 5.0 and by CleanSession 0 on 3.1.1,
-- and no CONNECT with Clean Start 1 has been sent since, refused ones
-- included. Session Present 1 then resumes the session and resends its
-- PUBLISH with DUP 1; without session state it is a Protocol Error.
-- Session Present 0 discards the session.
prop_sessionPresentRule :: Property
prop_sessionPresentRule = withTests 1000 $ property do
  spec "MQTT-3.1.2-4, MQTT-3.1.2-6, MQTT-3.1.2-23, MQTT-3.2.2-2, MQTT-3.2.2-4, MQTT-4.4.0-1, v5 §3.2.2.3.2, v5 §3.14.2.2.2"
  version <- forAll genVersion
  history <- forAll (genHistory version)
  let traces = run version (at 0 (inputs version history))
      holds = maybe False (outlives version) (historyFirst history) && not (or (historyRefused history)) && not (historyClean history)
      connAck = accepting version (historyPresent history) def
      final = last traces
      outputs = traceOutputs final
  cover 5 "resumed" (historyPresent history && holds)
  cover 20 "Session Present 1 with no session state" (historyPresent history && not holds)
  cover 5 "Session Present 0 discards a session" (not (historyPresent history) && holds)
  cover 5 "ended by a refused clean reconnect" (or (historyRefused history))
  cover 5 "no earlier connection" (null (historyFirst history))
  cover 5 "ended by its CONNACK's Session Expiry Interval" (any ((== Just SessionEndsOnClose) . firstServerExpiry) (historyFirst history))
  cover 2 "our DISCONNECT's Session Expiry Interval decides" (any keptByDisconnect (historyFirst history))
  annotate (renderTraces traces)
  case (historyPresent history, holds) of
    (True, False) -> do
      case version of
        MQTT50  -> disconnectsThenCloses ReasonProtocolError outputs
        MQTT311 -> sendsNothing outputs
      completed outputs === [(finalRequest, LocalFailure NotConnected)]
      closed outputs === [ClosedProtocolError SessionPresentWithoutSession]
      engineConnState (traceEngine final) === Idle
    (True, True) -> do
      sent outputs === [PublishPacket (Publish True (Just (PacketId 1)) (named (outbound AtLeastOnce)))]
      completed outputs === [(finalRequest, ConnectResult connAck)]
      closed outputs === []
      engineConnState (traceEngine final) === Connected
    (False, _) -> do
      sent outputs === []
      completed outputs === (finalRequest, ConnectResult connAck) : [(RequestId 2, LocalFailure SessionDiscarded) | holds]
      engineConnState (traceEngine final) === Connected
  where
    finalRequest :: RequestId
    finalRequest = RequestId 20

    outlives :: ProtocolVersion -> First -> Bool
    outlives MQTT311 first = not (firstClean first)
    outlives MQTT50 first = effective > SessionEndsOnClose
      where
        effective :: SessionExpiryInterval
        effective = fromMaybe (fromMaybe (firstExpiry first) (firstServerExpiry first)) (disconnectExpiry (firstEnding first))

    disconnectExpiry :: Ending -> Maybe SessionExpiryInterval
    disconnectExpiry (UserDisconnect interval) = interval
    disconnectExpiry _                         = Nothing

    keptByDisconnect :: First -> Bool
    keptByDisconnect first = firstServerExpiry first /= disconnectExpiry (firstEnding first) && isJust (disconnectExpiry (firstEnding first))

    inputs :: ProtocolVersion -> History -> [Input]
    inputs version history =
      concatMap (opened version) (historyFirst history)
        ++ concat (zipWith (refusal version) [10 ..] (historyRefused history))
        ++ [ Command (CmdConnect finalRequest (reconnect version (historyClean history))),
             Received (ConnAckPacket (accepting version (historyPresent history) def))
           ]

    opened :: ProtocolVersion -> First -> [Input]
    opened version first =
      [ Command (CmdConnect (RequestId 1) connect),
        Received (ConnAckPacket (accepting version False def {ConnAck.propSessionExpiryInterval = firstServerExpiry first})),
        Command (CmdPublish (RequestId 2) (outbound AtLeastOnce)),
        ending (firstEnding first)
      ]
      where
        connect :: Connect
        connect =
          (connectFor version)
            { connectCleanStart = firstClean first,
              connectProperties = case version of
                MQTT311 -> def
                MQTT50 -> def {Connect.propSessionExpiryInterval = firstExpiry first}
            }

    ending :: Ending -> Input
    ending Dropped = TransportFailed (userError "gone")
    ending (UserDisconnect interval) =
      Command (CmdDisconnect (RequestId 3) (Disconnect (ReasonCode 0x00) def {Disconnect.propSessionExpiryInterval = interval}))
    ending ServerDisconnect = Received (DisconnectPacket (Disconnect (ReasonCode 0x8E) def))

    refusal :: ProtocolVersion -> Word64 -> Bool -> [Input]
    refusal version r clean =
      [ Command (CmdConnect (RequestId r) (reconnect version clean)),
        Received (ConnAckPacket (refused version))
      ]

    refused :: ProtocolVersion -> ConnAck
    refused MQTT311 = ConnAck False (ConnAckV311 ReturnServerUnavailable) def
    refused MQTT50  = ConnAck False (ConnAckV50 (ReasonCode 0x87)) def

    reconnect :: ProtocolVersion -> Bool -> Connect
    reconnect version clean = (persistent version) {connectCleanStart = clean}

-- | On 3.1.1 nothing but CleanSession and a user DISCONNECT. On 5.0 a
-- DISCONNECT may set a Session Expiry Interval only when the CONNECT's was
-- not 0 (v5 §3.14.2.2.2).
genHistory :: ProtocolVersion -> Gen History
genHistory version =
  History
    <$> Gen.frequency [(1, pure Nothing), (6, Just <$> genFirst)]
    <*> Gen.list (Range.linear 0 2) (Gen.frequency [(3, pure False), (1, pure True)])
    <*> Gen.frequency [(3, pure False), (1, pure True)]
    <*> Gen.bool
  where
    genFirst :: Gen First
    genFirst = case version of
      MQTT311 -> First <$> Gen.bool <*> pure SessionEndsOnClose <*> pure Nothing <*> Gen.element [Dropped, UserDisconnect Nothing]
      MQTT50 -> allowed <$> (First <$> Gen.bool <*> genInterval <*> Gen.maybe genInterval <*> genEnding)

    genInterval :: Gen SessionExpiryInterval
    genInterval = Gen.element [SessionEndsOnClose, SessionExpiryInterval 600]

    genEnding :: Gen Ending
    genEnding = Gen.frequency [(1, pure Dropped), (2, UserDisconnect <$> Gen.maybe genInterval), (1, pure ServerDisconnect)]

    allowed :: First -> First
    allowed first = case firstEnding first of
      UserDisconnect (Just (SessionExpiryInterval _))
        | firstExpiry first == SessionEndsOnClose -> first {firstEnding = UserDisconnect Nothing}
      _ -> first

--------------------------------------------------------------------------------

-- | A resumed session's CONNACK may allow less than the one its PUBLISHes
-- were sent under: a QoS 2 PUBLISH above the new Maximum QoS and a retained
-- one with Retain Available 0 fail and are not resent; a QoS 1 one is
-- resent with DUP 1.
prop_resumedLimitsRefused :: Property
prop_resumedLimitsRefused = property do
  spec "MQTT-3.2.2-11, MQTT-3.2.2-14"
  let traces =
        run
          MQTT50
          ( at
              0
              [ Command (CmdConnect (RequestId 0) (persistent MQTT50)),
                Received (ConnAckPacket (accepting MQTT50 False def)),
                Command (CmdPublish (RequestId 5) (outbound ExactlyOnce)),
                Command (CmdPublish (RequestId 6) (outbound AtLeastOnce) {messageRetain = True}),
                Command (CmdPublish (RequestId 7) (outbound AtLeastOnce)),
                TransportFailed (userError "gone"),
                Command (CmdConnect (RequestId 9) (persistent MQTT50)),
                Received (ConnAckPacket resumed)
              ]
          )
      resumed = accepting MQTT50 True def {ConnAck.propMaximumQoS = AtLeastOnce, ConnAck.propRetainAvailable = False}
      outputs = traceOutputs (last traces)
  annotate (renderTraces traces)
  completed outputs
    === [ (RequestId 9, ConnectResult resumed),
          (RequestId 5, LocalFailure QoSNotSupported),
          (RequestId 6, LocalFailure RetainNotSupported)
        ]
  sent outputs === [PublishPacket (Publish True (Just (PacketId 3)) (named (outbound AtLeastOnce)))]

-- | A QoS 2 PUBLISH dropped on resume, above the new Maximum QoS, still ends
-- by the protocol: its request fails once, the server's PUBREC for the
-- earlier PUBLISH is answered with PUBREL, and PUBCOMP frees the identifier.
-- The session saves no PUBLISH for it, and its PUBREL once PUBREC arrived.
prop_droppedQoS2Released :: Property
prop_droppedQoS2Released = property do
  spec "MQTT-4.3.3-4"
  let traces =
        run
          MQTT50
          ( at
              0
              [ Command (CmdConnect (RequestId 0) (persistent MQTT50)),
                Received (ConnAckPacket (accepting MQTT50 False def)),
                Command (CmdPublish (RequestId 5) (outbound ExactlyOnce)),
                TransportFailed (userError "gone"),
                Command (CmdConnect (RequestId 9) (persistent MQTT50)),
                Received (ConnAckPacket (accepting MQTT50 True def {ConnAck.propMaximumQoS = AtLeastOnce})),
                Received (PubRecPacket (ackOf 1 0x00)),
                Received (PubCompPacket (ackOf 1 0x00))
              ]
          )
  annotate (renderTraces traces)
  [o | t <- traces, (RequestId 5, o) <- completed (traceOutputs t)] === [LocalFailure QoSNotSupported]
  sent (traceOutputs (traces !! 5)) === []
  savedFlows (traceEngine (traces !! 5)) === []
  sent (traceOutputs (traces !! 6)) === [PubRelPacket (ackOf 1 0x00)]
  savedFlows (traceEngine (traces !! 6)) === [SavedRelease (PacketId 1)]
  inUse (traceEngine (traces !! 6)) === [PacketId 1]
  inUse (traceEngine (traces !! 7)) === []

-- | After Session Present 1 with a smaller Receive Maximum, resends count
-- against the new quota: the PUBREL goes at once, the first PUBLISH is
-- resent after it and the last waits. The PUBCOMP of the flow whose PUBLISH
-- went out on the old connection releases nothing; the PUBACK of the resent
-- one lets the last resend out.
prop_resendQuota :: Property
prop_resendQuota = property do
  spec "MQTT-4.6.0-1, MQTT-4.9.0-2, MQTT-4.9.0-3"
  let traces =
        run
          MQTT50
          ( at
              0
              [ Command (CmdConnect (RequestId 0) (persistent MQTT50)),
                Received (ConnAckPacket (accepting MQTT50 False (receiveMaximum 3))),
                Command (CmdPublish (RequestId 5) (outbound AtLeastOnce)),
                Command (CmdPublish (RequestId 6) (outbound ExactlyOnce)),
                Command (CmdPublish (RequestId 7) (outbound AtLeastOnce)),
                Received (PubRecPacket (ackOf 2 0x00)),
                TransportFailed (userError "gone"),
                Command (CmdConnect (RequestId 9) (persistent MQTT50)),
                Received (ConnAckPacket (accepting MQTT50 True (receiveMaximum 1))),
                Received (PubCompPacket (ackOf 2 0x00)),
                Received (PubAckPacket (ackOf 1 0x00))
              ]
          )
  annotate (renderTraces traces)
  sent (traceOutputs (traces !! 8)) === [PubRelPacket (ackOf 2 0x00), resent 1]
  sent (traceOutputs (traces !! 9)) === []
  sent (traceOutputs (traces !! 10)) === [resent 3]
  where
    resent :: Word16 -> Packet
    resent p = PublishPacket (Publish True (Just (PacketId p)) (named (outbound AtLeastOnce)))

-- | A publish still queued when the connection closes fails with
-- 'NotConnected' and is never sent; the resumed session resends only the
-- PUBLISH that was sent, with DUP 1.
prop_queuedFailAtClose :: Property
prop_queuedFailAtClose = property do
  let traces =
        run
          MQTT50
          ( at
              0
              [ Command (CmdConnect (RequestId 0) (persistent MQTT50)),
                Received (ConnAckPacket (accepting MQTT50 False (receiveMaximum 1))),
                Command (CmdPublish (RequestId 5) (outbound AtLeastOnce)),
                Command (CmdPublish (RequestId 6) (outbound ExactlyOnce)),
                Command (CmdPublish (RequestId 7) (outbound AtLeastOnce)),
                TransportFailed (userError "gone"),
                Command (CmdConnect (RequestId 9) (persistent MQTT50)),
                Received (ConnAckPacket (accepting MQTT50 True def))
              ]
          )
  annotate (renderTraces traces)
  completed (traceOutputs (traces !! 5)) === [(RequestId 6, LocalFailure NotConnected), (RequestId 7, LocalFailure NotConnected)]
  length (engineWaitingPublishes (traceEngine (traces !! 5))) === 0
  sent (traceOutputs (traces !! 7)) === [PublishPacket (Publish True (Just (PacketId 1)) (named (outbound AtLeastOnce)))]
  length (engineWaitingPublishes (traceEngine (traces !! 7))) === 0

-- | The outbound alias table is cleared when a new connection starts. On
-- Session Present 1 the first resend on a topic defines its alias again,
-- with the topic, and the next resend on it uses the alias alone.
prop_outboundAliasReconnect :: Property
prop_outboundAliasReconnect = property do
  spec "MQTT-3.3.2-7"
  let traces =
        run
          MQTT50
          ( at
              0
              [ Command (CmdConnect (RequestId 0) (persistent MQTT50)),
                Received (ConnAckPacket (accepting MQTT50 False aliasMax)),
                Command (CmdPublish (RequestId 5) (outbound AtLeastOnce)),
                Command (CmdPublish (RequestId 6) (outbound AtLeastOnce)),
                TransportFailed (userError "gone"),
                Command (CmdConnect (RequestId 9) (persistent MQTT50)),
                Received (ConnAckPacket (accepting MQTT50 True aliasMax))
              ]
          )
  annotate (renderTraces traces)
  sentAliases (traces !! 2) === [("t", Just 1)]
  sentAliases (traces !! 3) === [(Topic (TopicLevel "" :| []), Just 1)]
  length (engineAliasSend (traceEngine (traces !! 5))) === 0
  sentAliases (traces !! 6) === [("t", Just 1), (Topic (TopicLevel "" :| []), Just 1)]
  where
    aliasMax :: ConnAckProperties
    aliasMax = def {ConnAck.propTopicAliasMaximum = TopicAliasMaximum 3}

-- | The CONNECT after a DISCONNECT resets the quota, the held set and both
-- alias tables, and keeps the session state until CONNACK. With Session
-- Present 1 and Receive Maximum 2, the resend takes one unit of the new
-- quota.
prop_reconnectResets :: Property
prop_reconnectResets = property do
  spec "MQTT-3.3.2-7, MQTT-4.9.0-1, MQTT-4.9.0-2"
  let traces =
        run
          MQTT50
          ( at
              0
              [ Command (CmdConnect (RequestId 0) ours),
                Received (ConnAckPacket (accepting MQTT50 False (receiveMaximum 1) {ConnAck.propTopicAliasMaximum = TopicAliasMaximum 3})),
                Command (CmdPublish (RequestId 5) (outbound AtLeastOnce)),
                Received (PublishPacket (Publish False Nothing aliased)),
                Received (inbound ExactlyOnce 7),
                Command (CmdDisconnect (RequestId 6) (Disconnect (ReasonCode 0x00) def)),
                Command (CmdConnect (RequestId 9) ours),
                Received (ConnAckPacket (accepting MQTT50 True (receiveMaximum 2)))
              ]
          )
      closing = traceEngine (traces !! 5)
      connecting = traceEngine (traces !! 6)
      resumed = traceEngine (traces !! 7)
  annotate (renderTraces traces)
  engineConnState closing === Idle
  quotaLeft closing === 0
  heldIds closing === [PacketId 1]
  length (engineAliasSend closing) === 1
  length (engineAliasReceive closing) === 1
  engineConnState connecting === Connecting
  quotaLeft connecting === 65535
  heldIds connecting === []
  length (engineAliasSend connecting) === 0
  length (engineAliasReceive connecting) === 0
  [flightPacketId f | f <- toList (engineInFlight connecting), Published AwaitingAck _ _ <- [flightStage f]] === [PacketId 1]
  toList (engineInboundQoS2 connecting) === [PacketId 7]
  sent (traceOutputs (traces !! 7)) === [PublishPacket (Publish True (Just (PacketId 1)) (named (outbound AtLeastOnce)))]
  quotaLeft resumed === 1
  heldIds resumed === [PacketId 1]
  where
    ours :: Connect
    ours =
      (persistent MQTT50) {connectProperties = (connectProperties (persistent MQTT50)) {Connect.propTopicAliasMaximum = TopicAliasMaximum 3}}

    aliased :: Message PublishTopic PublishProperties
    aliased = (outbound AtMostOnce) {messageTopic = NamedWithAlias "b" (TopicAlias 1)}

-- | A QoS 1 publish with an interval of 3 is sent, and the session resumes 3
-- seconds later. The resend has expired: it is not sent and its request
-- fails, but its in-flight entry stays with no request, so its identifier
-- stays reserved, since the server may hold the earlier PUBLISH under it.
prop_expiryResendExpired :: Property
prop_expiryResendExpired = property do
  spec "MQTT-2.2.1-3, v5 §3.3.2.3.3"
  let traces = run MQTT50 (resumedAfter [Command (CmdPublish (RequestId 5) (expiring AtLeastOnce 3))] 3000 ++ at 3000 [Command (CmdPublish (RequestId 7) (outbound AtLeastOnce))])
      resumed = traces !! 7
  annotate (renderTraces traces)
  [o | (RequestId 5, o) <- completed (traceOutputs resumed)] === [LocalFailure MessageExpired]
  sent (traceOutputs resumed) === []
  map flightRequestId (toList (engineInFlight (traceEngine resumed))) === [Nothing]
  inUse (traceEngine resumed) === [PacketId 1]
  sent (traceOutputs (last traces)) === [PublishPacket (Publish False (Just (PacketId 2)) (named (outbound AtLeastOnce)))]

-- | The identifier of a QoS 1 publish dropped on resume is freed by its
-- PUBACK alone: a PUBCOMP changes nothing, so the next publish takes
-- identifier 2. The PUBACK then frees it and completes nothing.
prop_droppedFreedByPubAck :: Property
prop_droppedFreedByPubAck = property do
  spec "MQTT-2.2.1-3"
  let traces =
        run
          MQTT50
          ( resumedAfter [Command (CmdPublish (RequestId 5) (expiring AtLeastOnce 3))] 3000
              ++ at
                3000
                [ Received (PubCompPacket (ackOf 1 0x00)),
                  Command (CmdPublish (RequestId 7) (outbound AtLeastOnce)),
                  Received (PubAckPacket (ackOf 1 0x00))
                ]
          )
  annotate (renderTraces traces)
  inUse (traceEngine (traces !! 8)) === [PacketId 1]
  sent (traceOutputs (traces !! 9)) === [PublishPacket (Publish False (Just (PacketId 2)) (named (outbound AtLeastOnce)))]
  traceOutputs (last traces) === []
  inUse (traceEngine (last traces)) === [PacketId 2]

-- | A QoS 2 publish with an interval of 3 and a QoS 1 one with 10 are sent,
-- and the session resumes 5 seconds later. The QoS 2 PUBLISH was sent, so it
-- never expires: it is resent with 1 second left. The QoS 1 one has 5 left.
prop_expiryQoS2Resend :: Property
prop_expiryQoS2Resend = property do
  spec "MQTT-4.3.3-7, v5 §3.3.2.3.3"
  let traces =
        run
          MQTT50
          ( resumedAfter
              [ Command (CmdPublish (RequestId 5) (expiring ExactlyOnce 3)),
                Command (CmdPublish (RequestId 6) (expiring AtLeastOnce 10))
              ]
              5000
          )
      resumed = last traces
  annotate (renderTraces traces)
  sent (traceOutputs resumed)
    === [ PublishPacket (Publish True (Just (PacketId 1)) (named (expiring ExactlyOnce 1))),
          PublishPacket (Publish True (Just (PacketId 2)) (named (expiring AtLeastOnce 5)))
        ]
  [r | (r, LocalFailure _) <- completed (traceOutputs resumed)] === []
  keptExpiries (traceEngine resumed) === [Just 3, Just 10]
  where
    keptExpiries :: Engine -> [Maybe Word32]
    keptExpiries engine =
      [ getMessageExpiryInterval (Publish.propMessageExpiryInterval (messageProperties m))
      | f <- toList (engineInFlight engine),
        Published _ m _ <- [flightStage f]
      ]

-- | A CONNECT with an empty ClientId: the session belongs to the identifier
-- the server assigned, which a reconnect must send.
prop_assignedClientId :: Property
prop_assignedClientId = property do
  spec "MQTT-3.1.3-2"
  let traces =
        run
          MQTT50
          ( at
              0
              [ Command (CmdConnect (RequestId 0) (persistent MQTT50) {connectClientId = ClientId ""}),
                Received (ConnAckPacket (accepting MQTT50 False def {ConnAck.propAssignedClientIdentifier = "X"}))
              ]
          )
  annotate (renderTraces traces)
  sessionClientId (engineSession (traceEngine (last traces))) === Just (ClientId "X")

-- | The client keeps its session state while the connection is open: a QoS 1
-- message stays in flight through a SUBSCRIBE and SUBACK, an inbound QoS 0
-- PUBLISH and a PINGRESP, no request is dropped, and the PUBACK completes
-- it.
prop_sessionKeptWhileOpen :: Property
prop_sessionKeptWhileOpen = property do
  spec "MQTT-4.1-1"
  let traces =
        run
          MQTT50
          ( at
              0
              [ Command (CmdConnect (RequestId 0) (connectFor MQTT50)),
                Received (ConnAckPacket (accepting MQTT50 False def)),
                Command (CmdPublish (RequestId 5) (outbound AtLeastOnce)),
                Command (CmdSubscribe (RequestId 6) (Subscription (PlainFilter "a/#") options :| []) (def :: SubscribeProperties)),
                Received (SubAckPacket (ackOf 2 0x01) {ackReason = ReasonCode 0x01 :| []}),
                Received (inbound AtMostOnce 0),
                Received PingRespPacket,
                Received (PubAckPacket (ackOf 1 0x00))
              ]
          )
      open = traceEngine (traces !! 6)
  annotate (renderTraces traces)
  [r | t <- traces, (r, LocalFailure e) <- completed (traceOutputs t), e `elem` [SessionDiscarded, NotConnected]] === []
  [flightPacketId f | f <- toList (engineInFlight open), Published AwaitingAck _ _ <- [flightStage f]] === [PacketId 1]
  sessionExists (engineSession open) === True
  engineConnState open === Connected
  completed (traceOutputs (last traces)) === [(RequestId 5, PublishAcknowledged (ReasonCode 0x00))]
  where
    options :: SubscribeOptions
    options = SubscribeOptions AtLeastOnce False False SendRetainedOnSubscribe

--------------------------------------------------------------------------------

-- | A persistent 5.0 session opened at 0 ms, these requests on it, a
-- transport failure, and the session resumed with Session Present 1 at this
-- many milliseconds.
resumedAfter :: [Input] -> Word64 -> [Timed]
resumedAfter requests ms =
  at 0 ([Command (CmdConnect (RequestId 0) (persistent MQTT50)), Received (ConnAckPacket (accepting MQTT50 False def)), Tick] ++ requests ++ [TransportFailed (userError "gone")])
    ++ at ms [Tick, Command (CmdConnect (RequestId 9) (persistent MQTT50)), Received (ConnAckPacket (accepting MQTT50 True def))]

-- | Server limits with only a Receive Maximum.

receiveMaximum :: Word16 -> ConnAckProperties
receiveMaximum n = def {ConnAck.propReceiveMaximum = ReceiveMaximum n}

-- | 'outbound' with this Message Expiry Interval.
expiring :: QoS -> Word32 -> Message Topic PublishProperties
expiring qos n = (outbound qos) {messageProperties = def {Publish.propMessageExpiryInterval = MessageExpiryInterval n}}

-- | The outbound packet identifiers in use.
inUse :: Engine -> [PacketId]
inUse engine = map flightPacketId (toList (engineInFlight engine))

-- | The in-flight identifiers holding a unit of the quota.
heldIds :: Engine -> [PacketId]
heldIds engine = [flightPacketId f | f <- toList (engineInFlight engine), flightHold f == Holding]

-- | The topics and Topic Aliases of the PUBLISHes a step sent.
sentAliases :: Trace -> [(Topic, Maybe Word16)]
sentAliases t =
  [ (name topic, alias topic)
  | PublishPacket p <- sent (traceOutputs t),
    let topic = messageTopic (publishMessage p)
  ]
  where
    name :: PublishTopic -> Topic
    name (Named n)            = n
    name (NamedWithAlias n _) = n
    name (AliasOnly _)        = Topic (TopicLevel "" :| [])

    alias :: PublishTopic -> Maybe Word16
    alias (Named _)            = Nothing
    alias (NamedWithAlias _ a) = Just (getTopicAlias a)
    alias (AliasOnly a)        = Just (getTopicAlias a)
