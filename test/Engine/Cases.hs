{-# LANGUAGE OverloadedStrings #-}

-- | Deterministic engine cases: fixed input sequences driven through 'step',
-- each checking the outputs of the last step against a plan §8 row or a spec
-- requirement.
module Engine.Cases
  ( -- * Tests
    tests
  )
where

import qualified Data.ByteString as ByteString
import Data.Foldable (toList)
import Data.List (mapAccumL)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (fromMaybe, isJust, isNothing)
import Data.Text (Text)
import qualified Data.Text as Text
import Data.Word (Word16, Word32, Word64, Word8)
import Nanotime (MonoTime (..), tdMag)
import Test.QuickCheck (Property, counterexample, once, property, (.&&.), (===))
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

import Engine.Timed (Timed (..), at, stepTimed, tickAt)
import Engine.Scenario
  ( noAckProperties,
    noAuthProperties,
    noConnAckProperties,
    noConnectProperties,
    noDisconnectProperties,
    noPublishProperties,
    noSubscribeProperties,
    noUnsubscribeProperties,
    testConfig
  )
import Network.MQTT.Codec (DecodeError (..), EncodeError (..), ErrorClass (..), encodePacket)
import Network.MQTT.Core
  ( ClientId (..),
    PacketId (..),
    ProtocolVersion (..),
    QoS (..)
  )
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine (AuthExchange (..), AuthKind (..), AuthTurn (..), ConnState (..), Engine (..), Hold (..), InFlight (..), Negotiated (..), PublishWait (..), SavedFlow (..), SessionState (..), Snapshot (..), Stage (..), defaultEngine, quotaLeft, restoredEngine, savedFlows, snapshot, step)
import Network.MQTT.Session (decodeSnapshot, encodeSnapshot)
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (Ack, SomeAck (..))
import Network.MQTT.Packet.Ack qualified as Ack
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Auth qualified as A
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckProperties, ConnAckResult (..), ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as CA
import Network.MQTT.Packet.Connect (Connect (..), ConnectProperties)
import Network.MQTT.Packet.Connect qualified as C
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Disconnect qualified as D
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties)
import Network.MQTT.Packet.Publish qualified as P
import Network.MQTT.Packet.Subscribe (Subscribe (..), SubscribeProperties)
import Network.MQTT.Packet.Subscribe qualified as S
import Network.MQTT.Property
  ( KeepAlive (..),
    MessageExpiryInterval (..),
    getMessageExpiryInterval,
    PacketSize (..),
    TopicAliasMaximum (..),
    ReceiveMaximum (..),
    SessionExpiryInterval (..),
    SubscriptionIdentifier (..),
    TopicAlias (..),
    integralToSubscriptionIdentifier
  )
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription
  ( RetainHandling (..),
    SharedFilter (..),
    SubscribeOptions (..),
    Subscription (..),
    SubscriptionFilter (..),
    TopicFilter (..)
  )
import Network.MQTT.Topic (TopicName (..))

tests :: TestTree
tests =
  testGroup
    "Cases"
    [ testProperty "Session Present 1 after a clean-session CONNECT closes, with session state (plan §8)" sessionPresentAfterClean
    , testProperty "3.1.1: Session Present 1 with no session state closes, no packet (v3 §3.2.2.2)" (sessionPresentNoState MQTT311)
    , testProperty "5.0: Session Present 1 with no session state sends DISCONNECT 0x82 ([MQTT-3.2.2-4])" (sessionPresentNoState MQTT50)
    , testProperty "3.1.1: Session Present 1 on a reconnect of the same engine resumes (v3 §3.2.2.2)" (sessionResumedSameEngine MQTT311)
    , testProperty "5.0: Session Present 1 on a reconnect of the same engine resumes ([MQTT-3.2.2-4], [MQTT-4.4.0-1])" (sessionResumedSameEngine MQTT50)
    , testProperty "5.0: a session with no Session Expiry Interval ends with its connection; Session Present 1 closes with DISCONNECT 0x82 ([MQTT-3.1.2-23], [MQTT-3.2.2-4])" endedSessionRefused
    , testProperty "5.0: a user DISCONNECT ends a session with no Session Expiry Interval, as a close does ([MQTT-3.1.2-23])" endedByDisconnect
    , testProperty "5.0: a Session Expiry Interval of 60 keeps the session across the close and resumes it ([MQTT-3.1.2-23])" resumedSessionKept
    , testProperty "5.0: a Session Expiry Interval in CONNACK replaces the CONNECT's (v5 §3.2.2.3.2)" serverSessionExpiry
    , testProperty "5.0: a Session Expiry Interval of 0 in our DISCONNECT ends the session (v5 §3.14.2.2.2)" disconnectSessionExpiry
    , testProperty "5.0: after a CONNECT with Session Expiry Interval 0, a DISCONNECT with a non-zero one is refused, nothing sent, connection open (v5 §3.14.2.2.2)" disconnectExpiryAfterZero
    , testProperty "3.1.1: a CleanSession 1 session ends with its connection; CleanSession 0 with Session Present 1 closes ([MQTT-3.1.2-6])" cleanSessionEnds311
    , testProperty "a refused reconnect keeps a session that outlives its connection ([MQTT-3.2.2-4])" refusedKeepsSession
    , testProperty "5.0: a session written and read back is the same session ([MQTT-3.1.2-23])" (snapshotRoundTrip MQTT50)
    , testProperty "3.1.1: a session written and read back is the same session (v3 [MQTT-4.1.0-1])" (snapshotRoundTrip MQTT311)
    , testProperty "a snapshot ages the Message Expiry Intervals by the time it waited" snapshotAges
    , testProperty "a restored message counts its expiry from the restore, in this process (v5 §3.3.2.3.3)" restoredAgesInProcess
    , testProperty "a session whose expiry has passed is not read back ([MQTT-3.1.2-23])" snapshotExpires
    , testProperty "a snapshot is read only at its version, in full, in its format" snapshotRejects
    , testProperty "a snapshot of a busy session is the format 2 layout, byte for byte" snapshotFormat
    , testProperty "format 2 bytes load back to the same snapshot" snapshotFormatLoads
    , testProperty "a stored deadline shortens a message's expiry and never lengthens it" snapshotDeadline
    , testProperty "a snapshot the engine could not resume is not read: identifier 0, a repeated identifier, the wrong QoS, a PUBLISH that cannot be sent" snapshotContent
    , testProperty "PUBREL for an unknown packet identifier is answered with PUBCOMP (plan §8)" pubrelUnknown
    , testProperty "3.1.1: PUBCOMP for an unknown PUBREL has no reason code (plan §8)" (pubrelUnknownReason MQTT311)
    , testProperty "5.0: PUBCOMP for an unknown PUBREL has reason 0x92 (plan §8)" (pubrelUnknownReason MQTT50)
    , testProperty "a repeated QoS 2 PUBLISH gets PUBREC and is not delivered again ([MQTT-4.3.3-2])" qos2Duplicate
    , testProperty "CONNECT while Connecting fails with AlreadyConnected" (alreadyConnected False)
    , testProperty "CONNECT while Connected fails with AlreadyConnected" (alreadyConnected True)
    , testGroup
        "5.0 CONNECT and CONNACK"
        [ testProperty "our limits are recorded from the CONNECT properties (v5 §3.1.2.11)" ownLimits
        , testProperty "an empty CONNECT and CONNACK leave every default (v5 §3.2.2.3)" (defaults MQTT50)
        , testProperty "3.1.1: every default applies" (defaults MQTT311)
        , testProperty "the server's limits are taken from CONNACK (v5 §3.2.2.3)" serverLimits
        , testProperty "Server Keep Alive overrides ours ([MQTT-3.1.2-21], [MQTT-3.2.2-21])" serverKeepAlive
        , testProperty "Session Present 1 after Clean Start, with session state, closes with DISCONNECT 0x82 ([MQTT-3.2.2-2])" sessionPresent50
        , testProperty "Clean Start 1 discards the session when sent, even if refused; Session Present 1 then resends nothing ([MQTT-3.1.2-4])" cleanStartDiscards
        , testProperty "QoS above Maximum QoS fails locally, nothing sent ([MQTT-3.2.2-11])" maxQoSRefused
        , testProperty "Retain with Retain Available 0 fails locally, nothing sent ([MQTT-3.2.2-14])" retainRefused
        , testProperty "A resend above the new Maximum QoS or with Retain Available 0 fails, nothing sent ([MQTT-3.2.2-11], [MQTT-3.2.2-14])" resumedLimitsRefused
        , testProperty "A QoS 2 PUBLISH dropped on resume is still released: PUBREC is answered with PUBREL, PUBCOMP frees the identifier ([MQTT-4.3.3-4])" droppedQoS2Released
        ]
    , testGroup
        "Protocol errors and DISCONNECT"
        [ testProperty "5.0: a Protocol Error sends DISCONNECT 0x82, then closes (v5 §4.13.1)" protocolErrorDisconnect
        , testProperty "5.0: a Malformed Packet sends DISCONNECT 0x81, then closes (v5 §4.13.1)" malformedDisconnect
        , testProperty "5.0: Request Problem Information 0 refuses a Reason String from the server, DISCONNECT 0x82 (v5 §3.1.2.11.7)" problemInfoOff
        , testProperty "5.0: a DISCONNECT reason only a server may send is refused, nothing sent, connection open ([MQTT-3.14.2-1])" disconnectReasonCheck
        , testProperty "5.0: nothing is sent after the DISCONNECT ([MQTT-3.14.4-1])" nothingAfterDisconnect
        , testProperty "5.0: a Malformed Packet before CONNACK closes without DISCONNECT (plan §5.1)" malformedConnecting
        , testProperty "3.1.1: a Protocol Error closes without DISCONNECT (v3 §4.8)" protocolError311
        , testProperty "5.0: server DISCONNECT 0x8E closes with its properties, no DISCONNECT back" sessionTakenOver
        , testProperty "5.0: a refused CONNACK closes without DISCONNECT ([MQTT-3.2.2-7])" refusedNoDisconnect
        , testProperty "5.0: a transport failure closes without DISCONNECT" transportNoDisconnect
        , testProperty "5.0: a ping timeout closes without DISCONNECT" pingTimeoutNoDisconnect
        ]
    , testGroup
        "keep-alive"
        [ testProperty "Keep Alive 1: PINGREQ goes out within the interval, one lead early ([MQTT-3.1.2-23])" pingWithinKeepAlive
        , testProperty "Keep Alive 1: the clock starts at the CONNECT, PINGREQ within 1 s of it ([MQTT-3.1.2-23])" pingFromConnect
        , testProperty "Keep Alive 1: a late CONNACK has a PINGREQ before it; with an Authentication Method the silence closes the CONNECT at the Keep Alive ([MQTT-3.1.2-23], [MQTT-3.1.2-30])" pingBeforeConnAck
        , testProperty "Keep Alive 1: an AUTH reply before CONNACK restarts the silence, so the close comes later ([MQTT-3.1.2-20], [MQTT-3.1.2-30])" authReplyRestartsSilence
        , testProperty "Keep Alive 1: a resumed session's clock runs from the CONNECT, not the CONNACK ([MQTT-3.1.2-20])" pingFromConnectResumed
        , testProperty "Keep Alive 0: no PINGREQ is sent (v5 §3.1.2.10)" noPingKeepAliveZero
        , testProperty "Keep Alive 1: a client that keeps sending to a silent server pings it, and the ping timeout closes" pingSilentServer
        , testProperty "Keep Alive 1: with packets both ways within the interval no PINGREQ is sent" noPingBothWays
        , testProperty "Keep Alive 1: while the runtime is not reading the ping timeout is not counted; it counts from the resume" pausedNoPingTimeout
        , testProperty "Keep Alive 1: a PINGRESP read after the resume ends the wait that the resume restarted" resumedPingResp
        ]
    , testGroup
        "5.0 flow control and packet size"
        [ testProperty "the quota runs out at Receive Maximum; PUBACK releases it ([MQTT-4.9.0-1], [MQTT-4.9.0-2])" quotaPuback
        , testProperty "PUBCOMP releases the quota, PUBREC 0x00 does not, PUBREL is not delayed ([MQTT-4.9.0-3])" quotaPubcomp
        , testProperty "PUBREC 0x80 releases the quota (v5 §4.9)" quotaPubrecError
        , testProperty "PUBACK 0x80 rejects the publish and releases the quota (v5 §2.4, §4.9)" quotaPubackError
        , testProperty "PUBCOMP 0x92 still acknowledges the publish: the server took it at PUBREC" pubcompErrorAcknowledged
        , testProperty "the quota never rises above the initial quota ([MQTT-4.9.0-1])" quotaCapped
        , testProperty "a SUBSCRIBE is sent while a publish waits for quota ([MQTT-3.3.4-8])" subscribeNotBlocked
        , testProperty "waiting publishes keep their order ([MQTT-4.6.0-1])" waitingOrder
        , testProperty "a publish still queued when the connection closes fails with NotConnected and is never sent" queuedFailAtClose
        , testProperty "resends count against the new quota, PUBRELs do not wait ([MQTT-4.6.0-1], [MQTT-4.9.0-2])" resendQuota
        , testProperty "PUBRELs resent after a resume follow PUBREC arrival order ([MQTT-4.6.0-4])" pubrelOrderResumed
        , testProperty "a CONNECT with no ClientId: the session belongs to the one the server assigned ([MQTT-3.1.3-2])" assignedClientId
        , testProperty "a packet above the server's Maximum Packet Size is refused, nothing sent ([MQTT-3.2.2-15])" sizeRefused
        , testProperty "inbound: Receive Maximum unacknowledged is allowed, one more sends DISCONNECT 0x93 ([MQTT-3.3.4-9])" inboundReceiveMax
        , testProperty "inbound: PUBACK and PUBCOMP end the count; a QoS 2 duplicate is not counted again" inboundCountReleased
        , testProperty "5.0: Oversized sends DISCONNECT 0x95, then closes (v5 §3.1.2.11.4)" oversized50
        , testProperty "5.0: Oversized before CONNACK closes without DISCONNECT" oversizedConnecting
        , testProperty "3.1.1: Oversized closes without a packet" oversized311
        ]
    , testGroup
        "5.0 topic aliases"
        [ testProperty "inbound: a Topic Alias above our maximum sends DISCONNECT 0x94 ([MQTT-3.1.2-26])" inboundAliasAboveMax
        , testProperty "inbound: an unknown alias with an empty topic sends DISCONNECT 0x82 (v5 §3.3.4)" inboundAliasUnknown
        , testProperty "inbound: an alias is defined, used and redefined; delivered without it ([MQTT-3.3.2-10])" inboundAliasUsed
        , testProperty "inbound: mappings do not survive a reconnect ([MQTT-3.3.2-7])" inboundAliasReconnect
        , testProperty "outbound: first send defines the alias, later sends use it alone (v5 §3.3.2.3.4)" outboundAliasUsed
        , testProperty "outbound: aliases stop at the server's maximum ([MQTT-3.3.2-9], [MQTT-3.2.2-17])" outboundAliasMax
        , testProperty "outbound: no alias when the server's maximum is 0 or absent ([MQTT-3.2.2-18])" outboundNoAlias
        , testProperty "outbound: the table is cleared on reconnect and a resend redefines its alias" outboundAliasReconnect
        , testProperty "CONNECT after a DISCONNECT resets the quota, the held set and both alias tables, and keeps the session" reconnectResets
        , testProperty "outbound: a caller-set Topic Alias is refused, nothing sent" callerAliasRefused
        , testProperty "outbound: a caller-set Subscription Identifier is refused, nothing sent ([MQTT-3.3.4-6])" callerSubscriptionIdRefused
        , testProperty "outbound: an aliased form above Maximum Packet Size falls back to the full topic ([MQTT-3.2.2-15])" aliasSizeFallback
        ]
    , testGroup
        "subscriptions"
        [ testProperty "5.0: a shared subscription with No Local is refused, nothing sent ([MQTT-3.8.3-4])" sharedNoLocalRefused
        , testProperty "5.0: No Local on a plain filter, and a shared filter without it, are sent ([MQTT-3.8.3-4])" sharedNoLocalAllowed
        , testProperty "5.0: Subscription Identifiers 1 and 268,435,455 are sent in the SUBSCRIBE properties (v5 §3.8.2.1.2)" subIdSent
        , testProperty "5.0: wildcard, shared and identifier availability 0 each refuse the SUBSCRIBE, nothing sent (v5 §3.2.2.3.11 to §3.2.2.3.13)" availabilityRefused
        , testProperty "5.0: the server's DISCONNECT 0xA2 after a SUBSCRIBE closes, no DISCONNECT back" availabilityServerDisconnect
        , testProperty "with every packet identifier in use, a freed one goes to a waiting SUBSCRIBE before a waiting PUBLISH" freedIdentifierOrder
        , testProperty "5.0: options on the wire: QoS bits 0-1, No Local bit 2, RAP bit 3, Retain Handling bits 4-5 (v5 §3.8.3.1)" optionBits
        , testProperty "SUBACK codes, 0x8F included, pass through in filter order ([MQTT-3.9.3-1])" subAckPassThrough
        , testProperty "5.0: a SUBACK with too few codes sends DISCONNECT 0x82, then closes (plan §5.3)" (subAckMismatch50 (1 :| []))
        , testProperty "5.0: a SUBACK with too many codes sends DISCONNECT 0x82, then closes (plan §5.3)" (subAckMismatch50 (1 :| [1, 1]))
        , testProperty "3.1.1: a SUBACK with the wrong count closes without a packet ([MQTT-3.8.4-5])" subAckMismatch311
        , testProperty "5.0: UNSUBACK codes pass through in filter order ([MQTT-3.11.3-1])" unsubAckPassThrough
        , testProperty "5.0: an UNSUBACK with the wrong count sends DISCONNECT 0x82, then closes (plan §5.3)" unsubAckMismatch50
        , testProperty "3.1.1: an UNSUBACK has no codes and completes with none (v3 §3.11.3)" unsubAck311
        ]
    , testGroup
        "5.0 Message Expiry"
        [ testProperty "a waiting publish that expires fails with MessageExpired, nothing sent (v5 §3.3.2.3.3)" expiryWaitingExpired
        , testProperty "a waiting publish still alive goes out with the seconds left (v5 §3.3.2.3.3)" expiryWaitingAlive
        , testProperty "an expired resend is dropped with MessageExpired; its identifier stays reserved ([MQTT-2.2.1-3])" expiryResendExpired
        , testProperty "the identifier of a dropped QoS 1 resend is freed by its PUBACK, not by a PUBCOMP ([MQTT-2.2.1-3])" droppedFreedByPubAck
        , testProperty "a QoS 2 resend after its PUBLISH was sent never expires ([MQTT-4.3.3-7])" expiryQoS2Resend
        , testProperty "a request is timed from its own step, with no Tick before it (plan Step 5)" expiryFromRequest
        , testProperty "a request between two Ticks is timed from its own step, not from the Tick before it" expiryBetweenTicks
        , testProperty "a message with no interval has none on the wire (v5 §3.3.2.3.3)" expiryAbsent
        , testProperty "QoS 0 goes out with its interval at once; an interval of 0 expires (v5 §3.3.2.3.3)" expiryQoS0
        , testProperty "a publish blocked by the quota expires at the Tick that passes its lifetime (v5 §3.3.2.3.3)" expiryTickBlocked
        ]
    , testGroup
        "5.0 AUTH before CONNACK"
        [ testProperty "challenge, answer with the method, CONNACK: Connected ([MQTT-4.12.0-2], [MQTT-4.12.0-3], [MQTT-4.12.0-5])" authHappy
        , testProperty "AUTH with no method in CONNECT is a Protocol Error ([MQTT-4.12.0-6])" authNoMethod
        , testProperty "AUTH with a different method is a Protocol Error ([MQTT-4.12.0-5])" authMismatch
        , testProperty "AUTH 0x00 before CONNACK is a Protocol Error ([MQTT-4.12.0-2])" authSuccessBeforeConnAck
        , testProperty "a successful CONNACK without the CONNECT's method sends DISCONNECT 0x82 ([MQTT-4.12.0-5])" connAckNoMethod
        , testProperty "a successful CONNACK with a method the CONNECT did not have sends DISCONNECT 0x82 ([MQTT-4.12.0-6])" connAckUnexpectedMethod
        , testProperty "an answer with another method, or none, goes out with the CONNECT's method ([MQTT-4.12.0-5])" answerMethod
        , testProperty "AuthFailed before CONNACK closes with ClosedAuthFailed, nothing sent ([MQTT-4.12.0-4])" authFailedConnecting
        , testProperty "AuthAnswer and AuthFailed with no challenge pending are ignored" authAnswerIgnored
        , testProperty "an answer after CONNACK has ended the exchange is ignored" authAnswerAfterConnAck
        ]
    , testGroup
        "5.0 re-authentication"
        [ testProperty "no method in CONNECT: NotAuthenticated, nothing sent ([MQTT-4.12.0-7])" reauthNotAuthenticated
        , testProperty "3.1.1: NotAuthenticated, AUTH never sent" reauth311
        , testProperty "not connected: NotConnected" reauthNotConnected
        , testProperty "AUTH 0x19, server 0x18, answer 0x18, server 0x00: Reauthenticated ([MQTT-4.12.1-1])" reauthHappy
        , testProperty "a second request while one runs fails with AuthInProgress" reauthInProgress
        , testProperty "PUBLISH flows both ways during the exchange (v5 §4.12.1)" reauthPacketsFlow
        , testProperty "AuthFailed sends DISCONNECT 0x80 and closes; the request fails ([MQTT-4.12.1-2])" reauthFailed
        , testProperty "a server AUTH that does not fit the flow sends DISCONNECT 0x82 and closes ([MQTT-4.12.1-2])" reauthBadAuth
        , testProperty "a server AUTH with no exchange running sends DISCONNECT 0x82" authNoExchange
        , testProperty "a server DISCONNECT during the exchange fails the request with NotConnected" reauthServerDisconnect
        ]
    , testGroup
        "5.0 redirection"
        [ testProperty "server DISCONNECT 0x9D closes with its properties, nothing sent back or followed (v5 §4.11)" (redirectDisconnect 0x9D)
        , testProperty "server DISCONNECT 0x9C closes with its properties, nothing sent back or followed (v5 §4.11)" (redirectDisconnect 0x9C)
        , testProperty "CONNACK 0x9C closes as ClosedRefused with the Server Reference, nothing sent (v5 §4.11)" redirectConnAck
        ]
    , testGroup
        "conformance review"
        [ testProperty "5.0: a plain $share/ filter is refused, nothing sent ([MQTT-4.8.2-1])" plainShareRefused
        , testProperty "3.1.1: a plain $share/ filter is an ordinary filter and is sent" plainShare311
        , testProperty "5.0: CONNACK 0x00 accepts the connection (v5 §3.2.2.2)" connAckSuccess
        , testProperty "5.0: CONNACK 0x18 is a Protocol Error, DISCONNECT 0x82 ([MQTT-3.2.2-8])" connAckReserved
        , testProperty "5.0: CONNACK 0x85 is a refusal, nothing sent ([MQTT-3.2.2-7])" connAckRefusal
        , testProperty "check on: Payload Format Indicator 1 with bad UTF-8 sends DISCONNECT 0x99 (v5 §3.3.2.3.2)" payloadFormatChecked
        , testProperty "check off: Payload Format Indicator 1 with bad UTF-8 is delivered (v5 §3.3.2.3.2)" payloadFormatUnchecked
        , testProperty "PINGREQ repeats at the Keep Alive while PINGRESP is pending, until the timeout (v3 [MQTT-3.1.2-23]; v5 §3.1.2.10)" pingRepeatsUntilTimeout
        , testProperty "a DISCONNECT above Maximum Packet Size fails with PacketTooLarge, nothing sent ([MQTT-3.2.2-15])" disconnectTooLarge
        , testProperty "5.0: a QoS 1 PUBLISH after its PUBACK, same identifier, DUP set, is delivered again ([MQTT-4.3.2-5])" qos1AfterPuback
        , testProperty "5.0: a QoS 2 PUBLISH after PUBREL and PUBCOMP, same identifier, is delivered again ([MQTT-4.3.3-12])" qos2AfterPubcomp
        , testProperty "5.0: PUBACK, PUBREC and PUBREL carry reason 0x00 and no properties ([MQTT-3.4.2-1], [MQTT-3.5.2-1], [MQTT-3.6.2-1], [MQTT-3.4.2-2], [MQTT-3.4.2-3], [MQTT-3.5.2-2], [MQTT-3.5.2-3], [MQTT-3.6.2-2], [MQTT-3.6.2-3])" acksSuccessNoProperties
        , testProperty "5.0: session state is kept while the connection is open ([MQTT-4.1-1])" sessionKeptWhileOpen
        , testProperty "5.0: an AUTH above Maximum Packet Size is not sent ([MQTT-3.15.2-2], [MQTT-3.15.2-3])" authTooLarge
        ]
    ]

-- Helpers ---------------------------------------------------------------------

-- | The engine's session as the bytes stored at this time, in seconds, when
-- it holds one that outlives its connection.
storedSession :: Word64 -> Engine -> Maybe ByteString.ByteString
storedSession now engine = snapshot engine >>= encodeSnapshot now (engineVersion engine)

-- | Run inputs through a fresh MQTT 3.1.1 engine. Returns the outputs of each
-- step and the final engine.
run :: [Input] -> ([[Output]], Engine)
run = runVersion MQTT311

-- | Run inputs through a fresh engine for the given version, all at time 0.
runVersion :: ProtocolVersion -> [Input] -> ([[Output]], Engine)
runVersion version = runTimed version . at 0

-- | Run inputs through a fresh engine for the given version, each at its
-- own time.
runTimed :: ProtocolVersion -> [Timed] -> ([[Output]], Engine)
runTimed version inputs = (outputs, final)
  where
    (final, outputs) = mapAccumL (flip (stepTimed testConfig)) defaultEngine {engineVersion = version} inputs

-- | The outputs of the last step.
lastOutputs :: [Input] -> [Output]
lastOutputs inputs =
  case fst (run inputs) of
    [] -> []
    steps -> last steps

connectCmd :: Word -> Bool -> Input
connectCmd r clean =
  Command
    ( CmdConnect
        (RequestId (fromIntegral r))
        Connect
          { connectVersion = MQTT311
          , connectCleanStart = clean
          , connectKeepAlive = KeepAliveDisabled
          , connectClientId = ClientId "c"
          , connectWill = Nothing
          , connectUserName = Nothing
          , connectPassword = Nothing
          , connectProperties = noConnectProperties
          }
    )

connAck :: Bool -> Input
connAck present =
  Received
    ( ConnAckPacket
        ConnAck
          { connAckSessionPresent = present
          , connAckResult = ConnAckV311 ReturnAccepted
          , connAckProperties = noConnAckProperties
          }
    )

ack :: Word -> Ack
ack p = SomeAck {ackPacketId = PacketId (fromIntegral p), ackReason = ReasonCode 0, ackProperties = noAckProperties}

-- | A connected engine's inputs: clean CONNECT, then CONNACK 0 / Session
-- Present 0.
connected :: [Input]
connected = [connectCmd 0 True, connAck False]

qos2Publish :: Word -> Input
qos2Publish p =
  Received
    ( PublishPacket
        Publish
          { publishDup = False
          , publishPacketId = Just (PacketId (fromIntegral p))
          , publishMessage =
              Message
                { messageTopic = TopicName "t"
                , messagePayload = Payload "x"
                , messageQoS = ExactlyOnce
                , messageRetain = False
                , messageProperties = noPublishProperties
                }
          }
    )

-- Cases -----------------------------------------------------------------------

-- | CONNACK with Session Present 1 after a clean-session CONNECT: the CONNECT
-- request fails, and the connection closes as a Protocol Error (plan §8
-- and §5.1; v3 §3.2.2.2). The engine has had an accepted connection first,
-- so it held session state until the clean CONNECT discarded it (v5
-- [MQTT-3.1.2-4]); the close is for the missing state, as in
-- 'sessionPresentNoState'.
sessionPresentAfterClean :: Property
sessionPresentAfterClean =
  once $
    let inputs = connected ++ [TransportFailed (userError "gone"), connectCmd 1 True, connAck True]
        outputs = lastOutputs inputs
        closes = [(code, detail) | Close (ClosedProtocolError code detail) <- outputs]
     in counterexample (show outputs) $
          property
            ( closes == [(ReasonProtocolError, "Session Present 1 but the client has no session state")]
                && Complete (RequestId 1) (LocalFailure NotConnected) `elem` outputs
                && engineConnState (snd (run inputs)) == Idle
            )

-- | A fresh engine has no session state, so an accepted CONNACK with Session
-- Present 1 closes as a Protocol Error (v5 §3.2.2.2 [MQTT-3.2.2-4]; v3
-- §3.2.2.2), even after a CONNECT with Clean Start 0. The CONNECT request
-- fails. On 5.0 the only packet sent is DISCONNECT 0x82
-- (v5 §4.13.1); on 3.1.1 nothing is sent (v3 §4.8). The engine still holds
-- no session state afterwards.
sessionPresentNoState :: ProtocolVersion -> Property
sessionPresentNoState version =
  once $
    let inputs = [connectFor, connAckFor]
        (steps, final) = runVersion version inputs
        outputs = last steps
        expectedSends = [ReasonProtocolError | version == MQTT50]
     in counterexample (show outputs) $
          property
            ( [code | Close (ClosedProtocolError code _) <- outputs] == [ReasonProtocolError]
                && sentDisconnects outputs == expectedSends
                && length (filter isSend outputs) == length expectedSends
                && Complete (RequestId 0) (LocalFailure NotConnected) `elem` outputs
                && engineConnState final == Idle
                && not (sessionExists (engineSession final))
            )
  where
    connectFor = case connectCmd 0 False of
      Command (CmdConnect r c) -> Command (CmdConnect r c {connectVersion = version})
      other -> other
    connAckFor =
      Received
        ( ConnAckPacket
            ConnAck
              { connAckSessionPresent = True
              , connAckResult = if version == MQTT50 then ConnAckV50 (ReasonCode 0) else ConnAckV311 ReturnAccepted
              , connAckProperties = noConnAckProperties
              }
        )

-- | A session is resumed by the engine that holds it: after an accepted
-- connection with Clean Start 0 and Session Present 0, a QoS 1 publish, and
-- a close, a reconnect of the same engine accepts Session Present 1 (v5
-- §3.2.2.2 [MQTT-3.2.2-4]; v3 §3.2.2.2) and resends the PUBLISH with DUP=1
-- and its original identifier (v5 [MQTT-4.4.0-1]).
sessionResumedSameEngine :: ProtocolVersion -> Property
sessionResumedSameEngine version =
  once $
    let inputs =
          [ connectFor 0
          , connAckFor False
          , publishN 5 AtLeastOnce 1
          , TransportFailed (userError "gone")
          , connectFor 9
          , connAckFor True
          ]
        (steps, final) = runVersion version inputs
        outputs = last steps
     in counterexample (show outputs) $
          property
            ( null [() | Close _ <- outputs]
                && sentPublishes outputs == [(pid 1, True)]
                && or [True | Complete (RequestId 9) (ConnectResult _) <- outputs]
                && engineConnState final == Connected
                && sessionExists (engineSession final)
            )
  where
    connectFor r = case connectCmd r False of
      Command (CmdConnect q c) ->
        Command
          (CmdConnect q c {connectVersion = version, connectProperties = if version == MQTT50 then persistent else noConnectProperties})
      other -> other
    connAckFor present =
      Received
        ( ConnAckPacket
            ConnAck
              { connAckSessionPresent = present
              , connAckResult = if version == MQTT50 then ConnAckV50 (ReasonCode 0) else ConnAckV311 ReturnAccepted
              , connAckProperties = noConnAckProperties
              }
        )

-- | A PUBREL whose identifier has no inbound QoS 2 flow is answered with
-- PUBCOMP for that identifier (plan §8; v5 [MQTT-4.3.3-11]).
pubrelUnknown :: Property
pubrelUnknown =
  once $
    let outputs = lastOutputs (connected ++ [Received (PubRelPacket (ack 42))])
     in counterexample (show outputs) $
          [p | Send (PubCompPacket a) <- outputs, p <- [ackPacketId a]] === [PacketId 42]

-- | The PUBCOMP for an unknown PUBREL carries reason 0x92, Packet Identifier
-- not found, on 5.0 (plan §8; v5 §3.7.2.1) and reason 0x00 on 3.1.1, which the
-- codec writes as a PUBCOMP with no reason code. The encoded 3.1.1 packet is
-- checked to be the 4-byte form.
pubrelUnknownReason :: ProtocolVersion -> Property
pubrelUnknownReason version =
  once $
    let steps = fst (runVersion version (connectFor ++ [connAckFor, Received (PubRelPacket (ack 42))]))
        outputs = if null steps then [] else last steps
        comps = [a | Send (PubCompPacket a) <- outputs]
        expected = if version == MQTT50 then ReasonPacketIdentifierNotFound else ReasonCode 0
        encoded = [encodePacket version (PubCompPacket a) | a <- comps]
        wireOk = case version of
          MQTT311 -> encoded == [Right (ByteString.pack [0x70, 0x02, 0x00, 42])]
          MQTT50 -> True
     in counterexample (show outputs ++ " " ++ show encoded) $
          property (map ackReason comps == [expected] && map ackPacketId comps == [PacketId 42] && wireOk)
  where
    connectFor = case connectCmd 0 True of
      Command (CmdConnect r c) -> [Command (CmdConnect r c {connectVersion = version})]
      other -> [other]
    connAckFor =
      Received
        ( ConnAckPacket
            ConnAck
              { connAckSessionPresent = False
              , connAckResult = if version == MQTT50 then ConnAckV50 (ReasonCode 0) else ConnAckV311 ReturnAccepted
              , connAckProperties = noConnAckProperties
              }
        )

-- | A QoS 2 PUBLISH that arrives again before PUBREL, with the same
-- identifier, is answered with PUBREC and not delivered a second time (v3
-- [MQTT-4.3.3-2]; plan §5.2).
qos2Duplicate :: Property
qos2Duplicate =
  once $
    let (steps, _) = run (connected ++ [qos2Publish 7, Enqueued (PacketId 7), qos2Publish 7])
        firstDelivery = steps !! 2
        firstAck = steps !! 3
        repeated = steps !! 4
     in counterexample (show (drop 2 steps)) $
          property
            ( length [() | Deliver (Just (PacketId 7)) _ <- firstDelivery] == 1
                && [ackPacketId a | Send (PubRecPacket a) <- firstAck] == [PacketId 7]
                && [ackPacketId a | Send (PubRecPacket a) <- repeated] == [PacketId 7]
                && null [() | Deliver _ _ <- repeated]
            )

-- | A CONNECT request while the connection is opening or open fails at once
-- with 'AlreadyConnected', sends nothing, and leaves the state unchanged.
alreadyConnected :: Bool -> Property
alreadyConnected isConnected =
  once $
    let before = if isConnected then connected else [connectCmd 0 True]
        (_, engineBefore) = run before
        inputs = before ++ [connectCmd 9 True]
        (_, engineAfter) = run inputs
        outputs = lastOutputs inputs
     in counterexample (show outputs) $
          property
            ( outputs == [Complete (RequestId 9) (LocalFailure AlreadyConnected)]
                && engineAfter == engineBefore
            )

-- 5.0 helpers -----------------------------------------------------------------

-- | A clean 5.0 CONNECT with the given properties and keep-alive.
connect50 :: Word16 -> ConnectProperties -> Input
connect50 keepAlive properties =
  Command
    ( CmdConnect
        (RequestId 0)
        Connect
          { connectVersion = MQTT50
          , connectCleanStart = True
          , connectKeepAlive = KeepAlive keepAlive
          , connectClientId = ClientId "c"
          , connectWill = Nothing
          , connectUserName = Nothing
          , connectPassword = Nothing
          , connectProperties = properties
          }
    )

-- | A 5.0 CONNACK, Session Present 0, with the given reason and properties.
connAck50 :: Word8 -> ConnAckProperties -> Input
connAck50 code properties =
  Received
    ( ConnAckPacket
        ConnAck
          { connAckSessionPresent = False
          , connAckResult = ConnAckV50 (ReasonCode code)
          , connAckProperties = properties
          }
    )

-- | A connected 5.0 engine's inputs, with the given CONNACK properties.
connected50 :: ConnAckProperties -> [Input]
connected50 properties = [connect50 0 noConnectProperties, connAck50 0x00 properties]

-- | The outputs of the last step on a 5.0 engine.
lastOutputs50 :: [Input] -> [Output]
lastOutputs50 = lastTimed50 . at 0

-- | The outputs of the last step on a 5.0 engine, for inputs with their
-- times.
lastTimed50 :: [Timed] -> [Output]
lastTimed50 inputs =
  case fst (runTimed MQTT50 inputs) of
    [] -> []
    steps -> last steps

-- | Whether an output writes a DISCONNECT.
isDisconnect :: Output -> Bool
isDisconnect (Send (DisconnectPacket _)) = True
isDisconnect _ = False

-- | Whether an output writes any packet.
isSend :: Output -> Bool
isSend (Send _) = True
isSend _ = False

-- | The reason codes of the DISCONNECT packets sent, in order.
sentDisconnects :: [Output] -> [ReasonCode]
sentDisconnects outputs = [disconnectReason d | Send (DisconnectPacket d) <- outputs]

publishCmd :: QoS -> Bool -> Input
publishCmd qos retain =
  Command
    ( CmdPublish
        (RequestId 5)
        Message
          { messageTopic = TopicName "t"
          , messagePayload = Payload "x"
          , messageQoS = qos
          , messageRetain = retain
          , messageProperties = noPublishProperties
          }
    )

-- 5.0 CONNECT and CONNACK -----------------------------------------------------

-- | Maximum Packet Size, Topic Alias Maximum, Receive Maximum and
-- Authentication Method of the CONNECT are recorded as our limits (v5
-- §3.1.2.11.3, §3.1.2.11.4, §3.1.2.11.5, §3.1.2.11.9).
ownLimits :: Property
ownLimits =
  once $
    let properties =
          noConnectProperties
            { C.propMaximumPacketSize = PacketSize 1000
            , C.propTopicAliasMaximum = TopicAliasMaximum 5
            , C.propReceiveMaximum = ReceiveMaximum 7
            , C.propAuthenticationMethod = "m"
            }
        negotiated = engineNegotiated (snd (runVersion MQTT50 [connect50 0 properties]))
     in counterexample (show negotiated) $
          property
            ( negotiatedReceiveMaxPacket negotiated == PacketSize 1000
                && negotiatedReceiveAliasMax negotiated == 5
                && negotiatedReceiveQuota negotiated == ReceiveMaximum 7
                && negotiatedAuthMethod negotiated == "m"
            )

-- | With no properties on CONNECT or CONNACK, every limit has the value the
-- specification gives for an absent property (v5 §3.1.2.11, §3.2.2.3). On
-- 3.1.1 there are no properties, so the same values apply.
defaults :: ProtocolVersion -> Property
defaults version =
  once $
    let inputs =
          case version of
            MQTT50 -> connected50 noConnAckProperties
            MQTT311 -> connected
        engine = snd (runVersion version inputs)
        negotiated = engineNegotiated engine
     in counterexample (show engine) $
          property
            ( engineConnState engine == Connected
                && quotaLeft engine == 65535
                && negotiatedReceiveQuota negotiated == ReceiveMaximum 65535
                && negotiatedSendMaxPacket negotiated == PacketSizeUnspecified
                && negotiatedReceiveMaxPacket negotiated == PacketSizeUnspecified
                && negotiatedSendAliasMax negotiated == 0
                && negotiatedReceiveAliasMax negotiated == 0
                && negotiatedMaxQoS negotiated == ExactlyOnce
                && negotiatedRetainAvailable negotiated
                && negotiatedWildcardAvailable negotiated
                && negotiatedSharedAvailable negotiated
                && negotiatedSubIdAvailable negotiated
                && Text.null (negotiatedAuthMethod negotiated)
            )

-- | An accepted CONNACK's properties fill the server's limits, and its
-- Receive Maximum becomes the send quota (v5 §3.2.2.3).
serverLimits :: Property
serverLimits =
  once $
    let properties =
          noConnAckProperties
            { CA.propReceiveMaximum = ReceiveMaximum 10
            , CA.propMaximumPacketSize = PacketSize 2048
            , CA.propTopicAliasMaximum = TopicAliasMaximum 8
            , CA.propMaximumQoS = AtLeastOnce
            , CA.propRetainAvailable = False
            , CA.propWildcardSubscriptionAvailable = False
            , CA.propSharedSubscriptionAvailable = False
            , CA.propSubscriptionIdentifierAvailable = False
            }
        engine = snd (runVersion MQTT50 (connected50 properties))
        negotiated = engineNegotiated engine
     in counterexample (show engine) $
          property
            ( engineConnState engine == Connected
                && quotaLeft engine == 10
                && negotiatedSendMaxPacket negotiated == PacketSize 2048
                && negotiatedSendAliasMax negotiated == 8
                && negotiatedMaxQoS negotiated == AtLeastOnce
                && not (negotiatedRetainAvailable negotiated)
                && not (negotiatedWildcardAvailable negotiated)
                && not (negotiatedSharedAvailable negotiated)
                && not (negotiatedSubIdAvailable negotiated)
            )

-- | A Server Keep Alive in CONNACK replaces the CONNECT's Keep Alive (v5
-- [MQTT-3.1.2-21], [MQTT-3.2.2-21]); without one, ours stays
-- ([MQTT-3.2.2-22]).
serverKeepAlive :: Property
serverKeepAlive =
  once $
    let keepAlive props =
          negotiatedKeepAlive
            (engineNegotiated (snd (runVersion MQTT50 [connect50 60 noConnectProperties, connAck50 0x00 props])))
     in ( keepAlive noConnAckProperties {CA.propServerKeepAlive = Just (KeepAlive 5)}
        , keepAlive noConnAckProperties
        , keepAlive noConnAckProperties {CA.propServerKeepAlive = Just KeepAliveDisabled}
        )
          === (KeepAlive 5, KeepAlive 60, KeepAliveDisabled)

-- | 5.0 Session Present 1 after Clean Start: the client sends DISCONNECT 0x82
-- and closes (v5 [MQTT-3.2.2-2]; v5 §4.13.1), as for every error found in a
-- CONNACK that has arrived. The engine has had an accepted connection first,
-- so it held session state until the clean CONNECT discarded it (v5
-- [MQTT-3.1.2-4]); the close is for the missing state, as in
-- 'sessionPresentNoState'.
sessionPresent50 :: Property
sessionPresent50 =
  once $
    let present =
          Received
            ( ConnAckPacket
                ConnAck
                  { connAckSessionPresent = True
                  , connAckResult = ConnAckV50 (ReasonCode 0)
                  , connAckProperties = noConnAckProperties
                  }
            )
        outputs = lastOutputs50 (connected50 noConnAckProperties ++ [TransportFailed (userError "gone"), connect50 0 noConnectProperties, present])
     in counterexample (show outputs) $
          property
            ( [(code, detail) | Close (ClosedProtocolError code detail) <- outputs]
                == [(ReasonProtocolError, "Session Present 1 but the client has no session state")]
                && sentDisconnects outputs == [ReasonProtocolError]
                && length (filter isSend outputs) == 1
            )

-- | A CONNECT with Clean Start 1 discards the local session state when it is
-- sent, not when an accepting CONNACK has Session Present 0 (v5 §3.1.2.4
-- [MQTT-3.1.2-4]). A 5.0 connection is accepted with Clean Start 0, a QoS 1
-- message is left in flight, and the connection fails. A CONNECT with Clean
-- Start 1 then drops the message and its packet identifier, and its CONNACK
-- refuses the connection (0x87). A reconnect with Clean Start 0 that gets
-- Session Present 1 must not resend the old message: the engine has held no
-- session state since the clean CONNECT, so the CONNACK closes as a Protocol
-- Error with DISCONNECT 0x82 and nothing else is sent (v5 [MQTT-3.2.2-4]).
cleanStartDiscards :: Property
cleanStartDiscards =
  once $
    let before =
          [ connectClean50 0 False persistent
          , connAckPresent50 False noConnAckProperties
          , publishN 5 AtLeastOnce 1
          , TransportFailed (userError "gone")
          ]
        cleanConnect = connectClean50 1 True noConnectProperties
        refused = [cleanConnect, connAck50 0x87 noConnAckProperties]
        failed = snd (runVersion MQTT50 before)
        connecting = snd (runVersion MQTT50 (before ++ [cleanConnect]))
        inputs = before ++ refused ++ [connectClean50 2 False persistent, connAckPresent50 True noConnAckProperties]
        (steps, final) = runVersion MQTT50 inputs
        outputs = last steps
     in counterexample (show connecting ++ "\n" ++ show outputs) $
          property
            ( length (engineInFlight failed) == 1
                && null (engineInFlight connecting)
                && null (inUse connecting)
                && not (sessionExists (engineSession connecting))
                && null (sentPublishes (concat (drop (length before) steps)))
                && [code | Close (ClosedProtocolError code _) <- outputs] == [ReasonProtocolError]
                && sentDisconnects outputs == [ReasonProtocolError]
                && length (filter isSend outputs) == 1
                && engineConnState final == Idle
            )

-- | With Maximum QoS 0, QoS 1 and 2 publishes fail with 'QoSNotSupported' and
-- send nothing, while QoS 0 still goes out; with Maximum QoS 1, only QoS 2
-- fails (v5 [MQTT-3.2.2-11]).
maxQoSRefused :: Property
maxQoSRefused =
  once $
    let attempt maxQoS qos = lastOutputs50 (connected50 noConnAckProperties {CA.propMaximumQoS = maxQoS} ++ [publishCmd qos False])
        refused outputs = outputs == [Complete (RequestId 5) (LocalFailure QoSNotSupported)]
        sent = any isSend
     in counterexample (show [attempt m q | m <- [AtMostOnce, AtLeastOnce], q <- [AtMostOnce, AtLeastOnce, ExactlyOnce]]) $
          property
            ( sent (attempt AtMostOnce AtMostOnce)
                && refused (attempt AtMostOnce AtLeastOnce)
                && refused (attempt AtMostOnce ExactlyOnce)
                && sent (attempt AtLeastOnce AtLeastOnce)
                && refused (attempt AtLeastOnce ExactlyOnce)
            )

-- | With Retain Available 0, a retained publish fails with
-- 'RetainNotSupported' and sends nothing; a non-retained one goes out (v5
-- [MQTT-3.2.2-14]).
retainRefused :: Property
retainRefused =
  once $
    let attempt retain = lastOutputs50 (connected50 noConnAckProperties {CA.propRetainAvailable = False} ++ [publishCmd AtMostOnce retain])
     in counterexample (show (attempt True, attempt False)) $
          property
            ( attempt True == [Complete (RequestId 5) (LocalFailure RetainNotSupported)]
                && any isSend (attempt False)
            )

-- Protocol errors and DISCONNECT ----------------------------------------------

-- | The outputs carry DISCONNECT with this code and no properties, then
-- 'Close' with 'ClosedProtocolError' and the same code, and the DISCONNECT is
-- the only packet written.
disconnectThenClose :: ReasonCode -> [Output] -> Bool
disconnectThenClose code outputs =
  case [i | (i, out) <- indexed, isSend out] of
    [i] ->
      case (outputs !! i, [j | (j, Close (ClosedProtocolError c _)) <- indexed, c == code]) of
        (Send (DisconnectPacket d), [j]) ->
          disconnectReason d == code && disconnectProperties d == noDisconnectProperties && i < j
        _ -> False
    _ -> False
  where
    indexed = zip [0 :: Int ..] outputs

-- | On a connected 5.0 connection a Protocol Error (here PINGREQ from the
-- server) sends DISCONNECT 0x82 and then closes (v5 §4.13.1; plan §5.5).
protocolErrorDisconnect :: Property
protocolErrorDisconnect =
  once $
    let outputs = lastOutputs50 (connected50 noConnAckProperties ++ [Received PingReqPacket])
     in counterexample (show outputs) (property (disconnectThenClose ReasonProtocolError outputs))

-- | On a connected 5.0 connection a Malformed Packet sends DISCONNECT 0x81
-- and then closes (v5 §4.13.1; plan §5.5).
malformedDisconnect :: Property
malformedDisconnect =
  once $
    let outputs = lastOutputs50 (connected50 noConnAckProperties ++ [Malformed (DecodeError MalformedPacket "bad")])
     in counterexample (show outputs) (property (disconnectThenClose ReasonMalformedPacket outputs))

-- | After the DISCONNECT of a protocol error, the engine is 'Idle' and sends
-- nothing more: not for a later packet, a 'Tick', or a publish (v5
-- [MQTT-3.14.4-1]).
nothingAfterDisconnect :: Property
nothingAfterDisconnect =
  once $
    let inputs =
          at 0 (connected50 noConnAckProperties ++ [Received PingReqPacket, Received PingRespPacket, qos2Publish 3])
            ++ at 100000 [Tick, publishCmd AtLeastOnce False]
        (steps, final) = runTimed MQTT50 inputs
        after = concat (drop 3 steps)
     in counterexample (show after) $
          property (not (any isSend after) && engineConnState final == Idle)

-- | Before CONNACK nothing but CONNECT is sent (plan §5.1), so a Malformed
-- Packet while 'Connecting' closes without DISCONNECT.
malformedConnecting :: Property
malformedConnecting =
  once $
    let outputs = lastOutputs50 [connect50 0 noConnectProperties, Malformed (DecodeError MalformedPacket "bad")]
     in counterexample (show outputs) $
          property
            ( not (any isSend outputs)
                && [code | Close (ClosedProtocolError code _) <- outputs] == [ReasonMalformedPacket]
            )

-- | MQTT 3.1.1 closes on a Protocol Error without sending a packet (v3 §4.8).
protocolError311 :: Property
protocolError311 =
  once $
    let outputs = lastOutputs (connected ++ [Received PingReqPacket])
     in counterexample (show outputs) $
          property
            ( not (any isSend outputs)
                && [code | Close (ClosedProtocolError code _) <- outputs] == [ReasonProtocolError]
            )

-- | A server DISCONNECT with 0x8E, Session taken over, closes with
-- 'ClosedByServer' carrying the reason and properties, and nothing is sent
-- back (v5 §3.14.2.1; [MQTT-3.14.4-1]).
sessionTakenOver :: Property
sessionTakenOver =
  once $
    let disconnect =
          Disconnect
            { disconnectReason = ReasonSessionTakenOver
            , disconnectProperties = noDisconnectProperties {D.propReasonString = Just "taken over"}
            }
        outputs = lastOutputs50 (connected50 noConnAckProperties ++ [Received (DisconnectPacket disconnect)])
     in counterexample (show outputs) $
          property
            ( not (any isSend outputs)
                && [d | Close (ClosedByServer d) <- outputs] == [disconnect]
                && getReasonCode (disconnectReason disconnect) == 0x8E
            )

-- | A refused 5.0 CONNACK closes with 'ClosedRefused' and sends nothing (v5
-- [MQTT-3.2.2-7]).
refusedNoDisconnect :: Property
refusedNoDisconnect =
  once $
    let outputs = lastOutputs50 [connect50 0 noConnectProperties, connAck50 0x87 noConnAckProperties]
     in counterexample (show outputs) $
          property
            ( not (any isSend outputs)
                && length [() | Close (ClosedRefused _) <- outputs] == 1
            )

-- | A transport failure on a connected 5.0 connection closes without
-- DISCONNECT: there is no transport to write it to.
transportNoDisconnect :: Property
transportNoDisconnect =
  once $
    let outputs = lastOutputs50 (connected50 noConnAckProperties ++ [TransportFailed (userError "gone")])
     in counterexample (show outputs) $
          property
            ( not (any isDisconnect outputs)
                && length [() | Close (ClosedTransport _) <- outputs] == 1
            )

-- | A ping timeout on a connected 5.0 connection closes without DISCONNECT.
pingTimeoutNoDisconnect :: Property
pingTimeoutNoDisconnect =
  once $
    let inputs =
          at 0 [connect50 1 noConnectProperties, connAck50 0x00 noConnAckProperties, Tick]
            ++ [tickAt 1000, tickAt 4100]
        (steps, _) = runTimed MQTT50 inputs
        pinged = [() | Send PingReqPacket <- steps !! 3]
        outputs = last steps
     in counterexample (show steps) $
          property
            ( not (null pinged)
                && not (any isSend outputs)
                && [() | Close ClosedPingTimeout <- outputs] == [()]
            )

-- | A 'Tick' at 0, then ticks every 250 ms from 100 ms up to the given number
-- of milliseconds. The runtime posts a tick at most every 250 ms, and its
-- ticks drift against the time a packet was stamped with; the 100 ms offset
-- puts the ticks off the grid of the first stamp, so a PINGREQ sent only
-- once the full Keep Alive has passed would go out late.
ticksTo :: Word64 -> [Timed]
ticksTo end = [tickAt t | t <- 0 : [100, 350 .. end]]

-- | The times, in nanoseconds, of the 'Tick' steps that send PINGREQ.
pingTimes :: [Timed] -> [[Output]] -> [Word64]
pingTimes inputs steps =
  [t | (Timed (MonoTime t) Tick, outputs) <- zip inputs steps, Send PingReqPacket `elem` outputs]

-- | A 5.0 connection with Keep Alive 1 and no other traffic, ticked as
-- 'ticksTo' does for 1.1 seconds. The connection's last packet is stamped
-- with the time of its step (time 0), so the one PINGREQ goes out at a tick where
-- the silence is at most the Keep Alive and at least the Keep Alive less
-- 'configPingLead': at 850 ms. Without the lead it would go out at 1100 ms,
-- after the interval ended (v3 [MQTT-3.1.2-23]; v5 §3.1.2.10).
pingWithinKeepAlive :: Property
pingWithinKeepAlive =
  once $
    let inputs = at 0 [connect50 1 noConnectProperties, connAck50 0x00 noConnAckProperties] ++ ticksTo 1100
        (steps, _) = runTimed MQTT50 inputs
        second = 1000000000
     in counterexample (show steps) $
          case pingTimes inputs steps of
            [t] -> property (t <= second && t >= second - tdMag (configPingLead testConfig))
            times -> counterexample ("PINGREQ at " ++ show times) False

-- | The keep-alive clock runs from the CONNECT, not from the CONNACK. A 5.0
-- connection with Keep Alive 1 sends its CONNECT at time 0, and a 'Tick'
-- comes while 'Connecting'. CONNACK follows, then silence, ticked every
-- 240 ms. The first PINGREQ must
-- go out no later than 1 s after the CONNECT (v3 [MQTT-3.1.2-23]; v5
-- §3.1.2.10): at 960 ms. A clock started at the first 'Tick' after CONNACK
-- (240 ms) would send it only at 1200 ms.
pingFromConnect :: Property
pingFromConnect =
  once $
    let inputs =
          at 0 [connect50 1 noConnectProperties, Tick, connAck50 0x00 noConnAckProperties]
            ++ [tickAt t | t <- [240, 480 .. 1200]]
        (steps, _) = runTimed MQTT50 inputs
        second = 1000000000
     in counterexample (show steps) $
          case pingTimes inputs steps of
            t : _ -> counterexample ("first PINGREQ at " ++ show t) (property (t <= second))
            [] -> counterexample "no PINGREQ" False

-- | A CONNACK that comes after the Keep Alive has run leaves the interval
-- between packets broken unless PINGREQ goes out before it: the client must
-- send one within the interval ([MQTT-3.1.2-23]). A CONNECT with an
-- Authentication Method sends nothing but AUTH and DISCONNECT before CONNACK
-- ([MQTT-3.1.2-30]), so it sends no PINGREQ then.
pingBeforeConnAck :: Property
pingBeforeConnAck =
  once $
    let ticks = [tickAt t | t <- [0, 240 .. 1200]]
        plain = at 0 [connect50 1 noConnectProperties] ++ ticks ++ at 1200 [connAck50 0x00 noConnAckProperties]
        withAuth =
          at 0 [connect50 1 (withMethod "scram")] ++ ticks ++ at 1200 [connAck50 0x00 (connAckWithMethod "scram")]
        pingsBeforeConnAck inputs =
          let (steps, _) = runTimed MQTT50 inputs
           in length [() | outputs <- init steps, Send PingReqPacket <- outputs]
        silenceClosed inputs =
          let (steps, _) = runTimed MQTT50 inputs
           in or [True | outputs <- steps, Close ClosedConnectSilence <- outputs]
     in counterexample (show (pingsBeforeConnAck plain, pingsBeforeConnAck withAuth)) $
          property
            ( pingsBeforeConnAck plain == 1
                && pingsBeforeConnAck withAuth == 0
                && silenceClosed withAuth
            )

-- | With an Authentication Method, the silence before CONNACK closes the
-- connection at the point a PINGREQ would have gone out, so it never reaches
-- the Keep Alive ([MQTT-3.1.2-30], [MQTT-3.1.2-20]). An AUTH reply sent at
-- 480 ms restarts the interval: the close comes at 1440 ms, not at 960 ms.
authReplyRestartsSilence :: Property
authReplyRestartsSilence =
  once $
    let inputs =
          at 0 [connectKeep50 1 1 True (withMethod "M"), Tick]
            ++ [tickAt 240]
            ++ at 480 [Tick, serverAuth 0x18 (Just "M") "challenge", AuthAnswer (authOf 0x18 (Just "M") "answer")]
            ++ [tickAt t | t <- [720, 960 .. 1680]]
        (steps, _) = runTimed MQTT50 inputs
        closes = [t | (Timed (MonoTime t) Tick, outputs) <- zip inputs steps, Close ClosedConnectSilence <- outputs]
     in counterexample (show closes) $
          property (closes == [1440 * 1000000])

-- | A resumed session keeps the keep-alive clock of its CONNECT: CONNACK is
-- received, not sent, so it does not restart the interval (v5
-- [MQTT-3.1.2-20]; v3 [MQTT-3.1.2-23]; v5 §3.1.2.10). A 5.0 connection with
-- Keep Alive 1 is accepted, then lost; the CONNECT with Clean Start 0 goes
-- out at 1000 ms, and CONNACK with Session Present 1, with nothing to
-- resend, arrives after the 'Tick' at 1240 ms. Then silence, ticked every
-- 240 ms. The first PINGREQ must go out no later than 2000 ms, 1 s after
-- the CONNECT: at 1960 ms. A clock restarted at the CONNACK (1240 ms) would
-- send it only at 2200 ms.
pingFromConnectResumed :: Property
pingFromConnectResumed =
  once $
    let inputs =
          at 0 [Tick, connectKeep50 1 1 True persistent, connAck50 0x00 noConnAckProperties, TransportFailed (userError "gone")]
            ++ at 1000 [Tick, connectKeep50 2 1 False persistent]
            ++ at 1240 [Tick, connAckPresent50 True noConnAckProperties]
            ++ [tickAt t | t <- [1480, 1720 .. 2440]]
        (steps, _) = runTimed MQTT50 inputs
        milli = 1000000
     in counterexample (show steps) $
          case pingTimes inputs steps of
            t : _ -> counterexample ("first PINGREQ at " ++ show t) (property (t <= 2000 * milli))
            [] -> counterexample "no PINGREQ" False

-- | A Keep Alive of 0 turns keep-alive off: five seconds of ticks send no
-- PINGREQ (v3 §3.1.2.10; v5 §3.1.2.10).
noPingKeepAliveZero :: Property
noPingKeepAliveZero =
  once $
    let inputs = at 0 [connect50 0 noConnectProperties, connAck50 0x00 noConnAckProperties] ++ ticksTo 5000
        (steps, _) = runTimed MQTT50 inputs
     in counterexample (show steps) (null (pingTimes inputs steps))

-- 5.0 flow-control helpers ----------------------------------------------------

-- | A 5.0 CONNECT with the given Clean Start flag and properties.
connectClean50 :: Word -> Bool -> ConnectProperties -> Input
connectClean50 r clean properties =
  case connect50 0 properties of
    Command (CmdConnect _ c) -> Command (CmdConnect (RequestId (fromIntegral r)) c {connectCleanStart = clean})
    other -> other

-- | A 5.0 CONNECT with the given request identifier, Keep Alive, Clean Start
-- flag and properties.
connectKeep50 :: Word -> Word16 -> Bool -> ConnectProperties -> Input
connectKeep50 r keepAlive clean properties =
  case connect50 keepAlive properties of
    Command (CmdConnect _ c) -> Command (CmdConnect (RequestId (fromIntegral r)) c {connectCleanStart = clean})
    other -> other

-- | A 5.0 CONNACK accepting with the given Session Present flag and
-- properties.
connAckPresent50 :: Bool -> ConnAckProperties -> Input
connAckPresent50 present properties =
  Received
    ( ConnAckPacket
        ConnAck
          { connAckSessionPresent = present
          , connAckResult = ConnAckV50 (ReasonCode 0)
          , connAckProperties = properties
          }
    )

-- | CONNACK properties with only a Receive Maximum.
receiveMax :: Word16 -> ConnAckProperties
receiveMax n = noConnAckProperties {CA.propReceiveMaximum = ReceiveMaximum n}

-- | CONNECT properties with only a Receive Maximum.
ownReceiveMax :: Word16 -> ConnectProperties
ownReceiveMax n = noConnectProperties {C.propReceiveMaximum = ReceiveMaximum n}

-- | A publish request with this request identifier, QoS and payload size, on
-- topic "t".
publishN :: Word -> QoS -> Int -> Input
publishN r qos size =
  Command
    ( CmdPublish
        (RequestId (fromIntegral r))
        Message
          { messageTopic = TopicName "t"
          , messagePayload = Payload (ByteString.replicate size 0x78)
          , messageQoS = qos
          , messageRetain = False
          , messageProperties = noPublishProperties
          }
    )

-- | A SUBSCRIBE request for "a/#".
subscribeN :: Word -> Input
subscribeN r =
  Command
    ( CmdSubscribe
        (RequestId (fromIntegral r))
        (Subscription (PlainFilter (TopicFilter "a/#")) options :| [])
        noSubscribeProperties
    )
  where
    options =
      SubscribeOptions
        { subOptMaxQoS = AtLeastOnce
        , subOptNoLocal = False
        , subOptRetainAsPublished = False
        , subOptRetainHandling = SendRetainedOnSubscribe
        }

-- | An acknowledgement with this identifier and reason.
ackWith :: Word -> Word8 -> Ack
ackWith p code = (ack p) {ackReason = ReasonCode code}

-- | The PUBLISHes sent, as (packet identifier, DUP) pairs.
sentPublishes :: [Output] -> [(Maybe PacketId, Bool)]
sentPublishes outputs = [(publishPacketId p, publishDup p) | Send (PublishPacket p) <- outputs]

-- | An inbound QoS 1 PUBLISH with this identifier.
qos1Publish :: Word -> Input
qos1Publish p =
  case qos2Publish p of
    Received (PublishPacket pub) ->
      Received (PublishPacket pub {publishMessage = (publishMessage pub) {messageQoS = AtLeastOnce}})
    other -> other

-- | The identifier of a sent PUBLISH.
pid :: Word -> Maybe PacketId
pid = Just . PacketId . fromIntegral

-- | The outbound packet identifiers in use: those of the in-flight messages,
-- of the SUBSCRIBEs and UNSUBSCRIBEs awaiting their acknowledgement, and of
-- the dropped publishes that the server may still acknowledge.
inUse :: Engine -> [PacketId]
inUse engine = map flightPacketId (toList (engineInFlight engine))

-- 5.0 flow control and packet size --------------------------------------------

-- | With Receive Maximum 2, two QoS 1 PUBLISHes go out and the third waits;
-- the quota counts down to 0 ([MQTT-4.9.0-1], [MQTT-4.9.0-2]). A PUBACK
-- gives a unit back and the waiting publish goes out at once (v5 §4.9).
quotaPuback :: Property
quotaPuback =
  once $
    let inputs =
          connected50 (receiveMax 2)
            ++ [ publishN 5 AtLeastOnce 1
               , publishN 6 AtLeastOnce 1
               , publishN 7 AtLeastOnce 1
               , Received (PubAckPacket (ack 1))
               ]
        (steps, final) = runVersion MQTT50 inputs
        (_, blocked) = runVersion MQTT50 (take 5 inputs)
     in counterexample (show (drop 2 steps)) $
          property
            ( sentPublishes (steps !! 2) == [(pid 1, False)]
                && sentPublishes (steps !! 3) == [(pid 2, False)]
                && null (steps !! 4)
                && quotaLeft blocked == 0
                && sentPublishes (steps !! 5) == [(pid 1, False)]
                && Complete (RequestId 5) (PublishAcknowledged (ReasonCode 0)) `elem` (steps !! 5)
                && quotaLeft final == 0
            )

-- | With Receive Maximum 1 and a QoS 2 flow in progress, PUBREC 0x00 sends
-- PUBREL at once although the quota is 0 ([MQTT-4.9.0-3]) and releases
-- nothing; PUBCOMP releases the unit and the waiting publish goes out (v5
-- §4.9).
quotaPubcomp :: Property
quotaPubcomp =
  once $
    let inputs =
          connected50 (receiveMax 1)
            ++ [ publishN 5 ExactlyOnce 1
               , publishN 6 AtLeastOnce 1
               , Received (PubRecPacket (ack 1))
               , Received (PubCompPacket (ack 1))
               ]
        (steps, _) = runVersion MQTT50 inputs
        pubrec = steps !! 4
        pubcomp = steps !! 5
     in counterexample (show (drop 2 steps)) $
          property
            ( null (steps !! 3)
                && [ackPacketId a | Send (PubRelPacket a) <- pubrec] == [PacketId 1]
                && null (sentPublishes pubrec)
                && sentPublishes pubcomp == [(pid 1, False)]
            )

-- | PUBREC with a reason of 0x80 or more ends the QoS 2 flow and releases its
-- unit of the quota (v5 §4.9).
quotaPubrecError :: Property
quotaPubrecError =
  once $
    let inputs =
          connected50 (receiveMax 1)
            ++ [ publishN 5 ExactlyOnce 1
               , publishN 6 AtLeastOnce 1
               , Received (PubRecPacket (ackWith 1 0x80))
               ]
        outputs = lastOutputs50 inputs
     in counterexample (show outputs) $
          property
            ( Complete (RequestId 5) (PublishRejected (ReasonCode 0x80)) `elem` outputs
                && sentPublishes outputs == [(pid 1, False)]
                && null [() | Send (PubRelPacket _) <- outputs]
            )

-- | PUBACK with a reason of 0x80 or more says the server did not accept the
-- message (v5 §2.4): the publish is rejected, as it is for PUBREC, and its
-- unit of the quota is released (v5 §4.9).
quotaPubackError :: Property
quotaPubackError =
  once $
    let inputs =
          connected50 (receiveMax 1)
            ++ [ publishN 5 AtLeastOnce 1
               , publishN 6 AtLeastOnce 1
               , Received (PubAckPacket (ackWith 1 0x80))
               ]
        outputs = lastOutputs50 inputs
     in counterexample (show outputs) $
          property
            ( Complete (RequestId 5) (PublishRejected (ReasonCode 0x80)) `elem` outputs
                && sentPublishes outputs == [(pid 1, False)]
            )

-- | PUBCOMP with a reason of 0x80 or more still acknowledges the publish. The
-- server took the message when it answered with PUBREC; 0x92, Packet
-- Identifier not found, says only that it no longer knows the identifier.
pubcompErrorAcknowledged :: Property
pubcompErrorAcknowledged =
  once $
    let inputs =
          connected50 noConnAckProperties
            ++ [ publishN 5 ExactlyOnce 1
               , Received (PubRecPacket (ack 1))
               , Received (PubCompPacket (ackWith 1 0x92))
               ]
        outputs = lastOutputs50 inputs
     in counterexample (show outputs) $
          property (outputs == [Complete (RequestId 5) (PublishAcknowledged (ReasonCode 0x92))])

-- | Acknowledgements that end no flow sent on this connection give nothing
-- back, so the quota never rises above the initial quota ([MQTT-4.9.0-1]).
quotaCapped :: Property
quotaCapped =
  once $
    let inputs =
          connected50 (receiveMax 2)
            ++ [ publishN 5 AtLeastOnce 1
               , Received (PubAckPacket (ack 1))
               , Received (PubAckPacket (ack 1))
               , Received (PubCompPacket (ack 9))
               , Received (PubRecPacket (ackWith 7 0x80))
               ]
        quotas = [quotaLeft (snd (runVersion MQTT50 (take n inputs))) | n <- [2 .. length inputs]]
     in counterexample (show quotas) (quotas === [2, 1, 2, 2, 2, 2])

-- | A SUBSCRIBE goes out at once while a publish waits for the quota, and an
-- UNSUBSCRIBE too: the quota delays only PUBLISH ([MQTT-3.3.4-8],
-- [MQTT-4.9.0-3]).
subscribeNotBlocked :: Property
subscribeNotBlocked =
  once $
    let inputs =
          connected50 (receiveMax 1)
            ++ [publishN 5 AtLeastOnce 1, publishN 6 AtLeastOnce 1, subscribeN 7]
        outputs = lastOutputs50 inputs
     in counterexample (show outputs) $
          property ([() | Send (SubscribePacket _) <- outputs] == [()] && null (sentPublishes outputs))

-- | Publishes waiting for the quota go out in request order as it is
-- replenished, QoS 0 is not held back by them, and a QoS 1 publish
-- requested while others wait joins the end of the queue ([MQTT-4.6.0-1]).
waitingOrder :: Property
waitingOrder =
  once $
    let inputs =
          connected50 (receiveMax 1)
            ++ [ publishN 5 AtLeastOnce 1
               , publishN 6 AtLeastOnce 2
               , publishN 7 AtLeastOnce 3
               , publishN 8 AtMostOnce 4
               , Received (PubAckPacket (ack 1))
               , Received (PubAckPacket (ack 1))
               ]
        (steps, _) = runVersion MQTT50 inputs
        sizes outputs = [ByteString.length (getPayload (messagePayload (publishMessage p))) | Send (PublishPacket p) <- outputs]
     in counterexample (show (drop 2 steps)) $
          property
            ( map sizes (drop 2 steps) == [[1], [], [], [4], [2], [3]]
            )

-- | A publish still queued when the connection closes fails with
-- 'NotConnected' and is never sent: it leaves the queue, and the resumed
-- session resends only the PUBLISH that was sent, with DUP=1.
queuedFailAtClose :: Property
queuedFailAtClose =
  once $
    let inputs =
          [ connectClean50 0 False persistent
          , connAckPresent50 False (receiveMax 1)
          , publishN 5 AtLeastOnce 1
          , publishN 6 ExactlyOnce 1
          , publishN 7 AtLeastOnce 1
          , TransportFailed (userError "gone")
          , connectClean50 9 False persistent
          , connAckPresent50 True noConnAckProperties
          ]
        (steps, final) = runVersion MQTT50 inputs
        afterClose = snd (runVersion MQTT50 (take 6 inputs))
     in counterexample (show (drop 2 steps)) $
          property
            ( [r | Complete r (LocalFailure NotConnected) <- steps !! 5] == [RequestId 6, RequestId 7]
                && null (engineWaitingPublishes afterClose)
                && sentPublishes (last steps) == [(pid 1, True)]
                && null (engineWaitingPublishes final)
            )

-- | After Session Present 1 with a smaller Receive Maximum, resends count
-- against the new connection's quota (v5 §4.9, [MQTT-4.9.0-2]): the PUBREL
-- of the QoS 2 flow is sent at once ([MQTT-4.9.0-3]), the first PUBLISH is
-- resent with DUP=1 after it, and the last PUBLISH waits. The PUBCOMP of
-- the flow whose PUBLISH went out on the old connection releases nothing; the
-- PUBACK of the resent one lets the last resend out, in send order
-- ([MQTT-4.6.0-1]).
resendQuota :: Property
resendQuota =
  once $
    let inputs =
          [ connectClean50 0 False persistent
          , connAckPresent50 False (receiveMax 3)
          , publishN 5 AtLeastOnce 1
          , publishN 6 ExactlyOnce 1
          , publishN 7 AtLeastOnce 1
          , Received (PubRecPacket (ack 2))
          , TransportFailed (userError "gone")
          , connectClean50 9 False persistent
          , connAckPresent50 True (receiveMax 1)
          , Received (PubCompPacket (ack 2))
          , Received (PubAckPacket (ack 1))
          ]
        (steps, _) = runVersion MQTT50 inputs
        resumed = steps !! 8
        packets outputs = [p | Send p <- outputs]
     in counterexample (show (drop 8 steps)) $
          property
            ( ( case packets resumed of
                  [PubRelPacket a, PublishPacket p] ->
                    publishPacketId p == pid 1 && publishDup p && ackPacketId a == PacketId 2
                  _ -> False
              )
                && null (packets (steps !! 9))
                && sentPublishes (steps !! 10) == [(pid 3, True)]
            )

-- | A resumed session's CONNACK may allow less than the one the in-flight
-- PUBLISHes were sent under. A QoS 2 PUBLISH above the new Maximum QoS fails
-- with 'QoSNotSupported', and a retained one with Retain Available 0 fails
-- with 'RetainNotSupported' ([MQTT-3.2.2-11], [MQTT-3.2.2-14]): neither is
-- resent. A QoS 1 PUBLISH the new CONNACK allows is resent with DUP=1.
resumedLimitsRefused :: Property
resumedLimitsRefused =
  once $
    let inputs =
          [ connectClean50 0 False persistent
          , connAckPresent50 False noConnAckProperties
          , publishN 5 ExactlyOnce 1
          , retainedN 6 AtLeastOnce
          , publishN 7 AtLeastOnce 1
          , TransportFailed (userError "gone")
          , connectClean50 9 False persistent
          , connAckPresent50 True noConnAckProperties {CA.propMaximumQoS = AtLeastOnce, CA.propRetainAvailable = False}
          ]
        outputs = lastOutputs50 inputs
     in counterexample (show outputs) $
          property
            ( Complete (RequestId 5) (LocalFailure QoSNotSupported) `elem` outputs
                && Complete (RequestId 6) (LocalFailure RetainNotSupported) `elem` outputs
                && sentPublishes outputs == [(pid 3, True)]
            )
  where
    retainedN r qos =
      Command
        ( CmdPublish
            (RequestId r)
            Message
              { messageTopic = TopicName "t"
              , messagePayload = Payload "x"
              , messageQoS = qos
              , messageRetain = True
              , messageProperties = noPublishProperties
              }
        )

-- | A QoS 2 PUBLISH dropped on resume, above the new Maximum QoS, still ends
-- by the protocol. Its request fails once, at the resume. The server's PUBREC
-- for the earlier PUBLISH is answered with PUBREL ([MQTT-4.3.3-4]), and the
-- PUBCOMP frees the identifier. The session saves no PUBLISH for it, and its
-- PUBREL once the PUBREC has arrived.
droppedQoS2Released :: Property
droppedQoS2Released =
  once $
    let inputs =
          [ connectClean50 0 False persistent
          , connAckPresent50 False noConnAckProperties
          , publishN 5 ExactlyOnce 1
          , TransportFailed (userError "gone")
          , connectClean50 9 False persistent
          , connAckPresent50 True noConnAckProperties {CA.propMaximumQoS = AtLeastOnce}
          , Received (PubRecPacket (ack 1))
          , Received (PubCompPacket (ack 1))
          ]
        (steps, final) = runVersion MQTT50 inputs
        engineAt n = snd (runVersion MQTT50 (take n inputs))
     in counterexample (show (drop 2 steps)) $
          property
            ( [outcome | Complete (RequestId 5) outcome <- concat steps] == [LocalFailure QoSNotSupported]
                && null (sentPublishes (steps !! 5))
                && null (savedFlows (engineAt 6))
                && [ackPacketId a | Send (PubRelPacket a) <- steps !! 6] == [PacketId 1]
                && savedFlows (engineAt 7) == [SavedRelease (PacketId 1)]
                && inUse (engineAt 7) == [PacketId 1]
                && null (inUse final)
            )

-- | With Request Problem Information 0 in the CONNECT, the server may not send
-- a Reason String on a PUBACK: the client answers DISCONNECT 0x82 and closes
-- (v5 §3.1.2.11.7, [MQTT-3.1.2-29]). With the default, the same PUBACK is
-- accepted.
problemInfoOff :: Property
problemInfoOff =
  once $
    let pubAckWithReason =
          Received (PubAckPacket (ack 1) {ackProperties = noAckProperties {Ack.propReasonString = Just "gone"}})
        refused =
          lastOutputs50
            [ connectClean50 0 True noConnectProperties {C.propRequestProblemInformation = False}
            , connAckPresent50 False noConnAckProperties
            , pubAckWithReason
            ]
        accepted =
          lastOutputs50
            [connectClean50 0 True noConnectProperties, connAckPresent50 False noConnAckProperties, pubAckWithReason]
     in counterexample (show (refused, accepted)) $
          property
            ( sentDisconnects refused == [ReasonCode 0x82]
                && or [True | Close _ <- refused]
                && null [() | Close _ <- accepted]
                && null (sentDisconnects accepted)
            )

-- | The PUBRELs a resumed session resends follow the order in which the PUBRECs
-- arrived, not the order of the PUBLISHes (v5 [MQTT-4.6.0-4]). PUBRECs for
-- 2, 1 and 3 arrive, the connection drops, and the resumed PUBRELs go out as
-- 2, 1, 3.
pubrelOrderResumed :: Property
pubrelOrderResumed =
  once $
    let inputs =
          [ connectClean50 0 False persistent
          , connAckPresent50 False noConnAckProperties
          , publishN 5 ExactlyOnce 1
          , publishN 6 ExactlyOnce 1
          , publishN 7 ExactlyOnce 1
          , Received (PubRecPacket (ack 2))
          , Received (PubRecPacket (ack 1))
          , Received (PubRecPacket (ack 3))
          , TransportFailed (userError "gone")
          , connectClean50 9 False persistent
          , connAckPresent50 True noConnAckProperties
          ]
        outputs = lastOutputs50 inputs
        resent = [ackPacketId a | Send (PubRelPacket a) <- outputs]
     in counterexample (show outputs) $
          property (resent == [PacketId 2, PacketId 1, PacketId 3])

-- | A 5.0 session with no Session Expiry Interval ends with its connection
-- (v5 [MQTT-3.1.2-23]): after a close, a Session Present 1 reconnect has
-- nothing to resume, so the connection closes with DISCONNECT 0x82
-- ([MQTT-3.2.2-4]) and nothing is resent.
endedSessionRefused :: Property
endedSessionRefused =
  once $
    let outputs = lastOutputs50 (sessionAfterClose noConnectProperties)
     in counterexample (show outputs) $
          property
            ( sentDisconnects outputs == [ReasonCode 0x82]
                && or [True | Close _ <- outputs]
                && null [() | Send (PublishPacket _) <- outputs]
            )

-- | A user DISCONNECT ends a session with no Session Expiry Interval just as a
-- dropped connection does: a Session Present 1 reconnect afterwards closes
-- with DISCONNECT 0x82 and resends nothing ([MQTT-3.1.2-23], [MQTT-3.2.2-4]).
endedByDisconnect :: Property
endedByDisconnect =
  once $
    let disconnect = Command (CmdDisconnect (RequestId 6) Disconnect {disconnectReason = ReasonCode 0, disconnectProperties = noDisconnectProperties})
        inputs =
          [ connectClean50 0 False noConnectProperties
          , connAckPresent50 False noConnAckProperties
          , publishN 5 AtLeastOnce 1
          , disconnect
          , connectClean50 9 False noConnectProperties
          , connAckPresent50 True noConnAckProperties
          ]
        outputs = lastOutputs50 inputs
     in counterexample (show outputs) $
          property (sentDisconnects outputs == [ReasonCode 0x82] && null [() | Send (PublishPacket _) <- outputs])

-- | The same reconnect, with a Session Expiry Interval of 60 seconds, resumes
-- the message that was in flight (v5 [MQTT-3.1.2-23], [MQTT-4.4.0-1]).
resumedSessionKept :: Property
resumedSessionKept =
  once $
    let outlives = noConnectProperties {C.propSessionExpiryInterval = SessionExpiryInterval 60}
     in counterexample (show (lastOutputs50 (sessionAfterClose outlives))) $
          property (sentPublishes (lastOutputs50 (sessionAfterClose outlives)) == [(pid 1, True)])

-- | The inputs of an accepted 5.0 connection with one QoS 1 publish in flight,
-- its close, and a reconnect with Clean Start 0 and Session Present 1.
sessionAfterClose :: ConnectProperties -> [Input]
sessionAfterClose properties = sessionAfter properties noConnAckProperties (TransportFailed (userError "gone"))

-- | The same, with the properties of the first CONNACK and the input that
-- closes the first connection.
sessionAfter :: ConnectProperties -> ConnAckProperties -> Input -> [Input]
sessionAfter properties accepting close =
  [ connectClean50 0 False properties
  , connAckPresent50 False accepting
  , publishN 5 AtLeastOnce 1
  , close
  , connectClean50 9 False properties
  , connAckPresent50 True noConnAckProperties
  ]

-- | The server's Session Expiry Interval is the one the session has (v5
-- §3.2.2.3.2). The CONNECT asks for 60 and the CONNACK says 0: the session
-- ends with the connection, so a Session Present 1 reconnect closes with
-- DISCONNECT 0x82 and resends nothing. The CONNECT asks for none and the
-- CONNACK says 60: the session is kept and the publish is resent.
serverSessionExpiry :: Property
serverSessionExpiry =
  once $
    let told interval = noConnAckProperties {CA.propSessionExpiryInterval = Just interval}
        asked interval = noConnectProperties {C.propSessionExpiryInterval = interval}
        gone = TransportFailed (userError "gone")
        shortened = lastOutputs50 (sessionAfter (asked (SessionExpiryInterval 60)) (told SessionEndsOnClose) gone)
        lengthened = lastOutputs50 (sessionAfter (asked SessionEndsOnClose) (told (SessionExpiryInterval 60)) gone)
     in counterexample (show (shortened, lengthened)) $
          property
            ( sentDisconnects shortened == [ReasonCode 0x82]
                && null (sentPublishes shortened)
                && sentPublishes lengthened == [(pid 1, True)]
            )

-- | A DISCONNECT of ours with a Session Expiry Interval of 0 ends a session
-- that had 60 seconds (v5 §3.14.2.2.2): a Session Present 1 reconnect closes
-- with DISCONNECT 0x82 and resends nothing. The DISCONNECT carries the
-- property.
disconnectSessionExpiry :: Property
disconnectSessionExpiry =
  once $
    let ending = Disconnect {disconnectReason = ReasonCode 0, disconnectProperties = noDisconnectProperties {D.propSessionExpiryInterval = Just SessionEndsOnClose}}
        inputs =
          sessionAfter
            noConnectProperties {C.propSessionExpiryInterval = SessionExpiryInterval 60}
            noConnAckProperties
            (Command (CmdDisconnect (RequestId 6) ending))
        (steps, _) = runVersion MQTT50 inputs
        outputs = last steps
     in counterexample (show steps) $
          property
            ( [d | Send (DisconnectPacket d) <- steps !! 3] == [ending]
                && sentDisconnects outputs == [ReasonCode 0x82]
                && null (sentPublishes outputs)
            )

-- | After a CONNECT with a Session Expiry Interval of 0, our DISCONNECT may not
-- set a non-zero one (v5 §3.14.2.2.2): it is refused with nothing sent and the
-- connection still open, also when the CONNACK gave the session 60 seconds. A
-- DISCONNECT with 0 goes out and the connection closes.
disconnectExpiryAfterZero :: Property
disconnectExpiryAfterZero =
  once $
    let request interval =
          Command
            ( CmdDisconnect
                (RequestId 9)
                Disconnect
                  { disconnectReason = ReasonCode 0x00
                  , disconnectProperties = noDisconnectProperties {D.propSessionExpiryInterval = Just interval}
                  }
            )
        lengthened = noConnAckProperties {CA.propSessionExpiryInterval = Just (SessionExpiryInterval 60)}
        refusal accepting = runVersion MQTT50 (connected50 accepting ++ [request (SessionExpiryInterval 60)])
        refused accepting =
          last (fst (refusal accepting)) == [Complete (RequestId 9) (LocalFailure SessionExpiryNotAllowed)]
            && snd (refusal accepting) == snd (runVersion MQTT50 (connected50 accepting))
        allowed = lastOutputs50 (connected50 noConnAckProperties ++ [request SessionEndsOnClose])
     in counterexample (show (last (fst (refusal noConnAckProperties)), last (fst (refusal lengthened)), allowed)) $
          property
            ( refused noConnAckProperties
                && refused lengthened
                && sentDisconnects allowed == [ReasonCode 0x00]
                && Close ClosedByUser `elem` allowed
            )

-- | On 3.1.1 a CleanSession 1 session ends with its connection; a reconnect
-- with CleanSession 0 and Session Present 1 has nothing to resume, so the
-- connection closes and nothing is resent ([MQTT-3.1.2-6]).
cleanSessionEnds311 :: Property
cleanSessionEnds311 =
  once $
    let accepted present =
          Received
            ( ConnAckPacket
                ConnAck
                  { connAckSessionPresent = present
                  , connAckResult = ConnAckV311 ReturnAccepted
                  , connAckProperties = noConnAckProperties
                  }
            )
        inputs =
          [ connectCmd 0 True
          , accepted False
          , publishN 5 AtLeastOnce 1
          , TransportFailed (userError "gone")
          , connectCmd 9 False
          , accepted True
          ]
        (steps, _) = runVersion MQTT311 inputs
        outputs = last steps
     in counterexample (show outputs) $
          property (or [True | Close _ <- outputs] && null [() | Send (PublishPacket _) <- outputs])

-- | A reconnect the server refuses ends nothing: the session of an accepted
-- connection that outlives it is still there for the next Session Present 1,
-- which resends the message in flight ([MQTT-3.2.2-4]).
refusedKeepsSession :: Property
refusedKeepsSession =
  once $
    let refusal =
          Received
            ( ConnAckPacket
                ConnAck
                  { connAckSessionPresent = False
                  , connAckResult = ConnAckV50 (ReasonCode 0x87)
                  , connAckProperties = noConnAckProperties
                  }
            )
        inputs =
          [ connectClean50 0 False persistent
          , connAckPresent50 False noConnAckProperties
          , publishN 5 AtLeastOnce 1
          , TransportFailed (userError "gone")
          , connectClean50 9 False persistent
          , refusal
          , connectClean50 10 False persistent
          , connAckPresent50 True noConnAckProperties
          ]
        outputs = lastOutputs50 inputs
     in counterexample (show outputs) $
          property (sentPublishes outputs == [(pid 1, True)])

-- | A 5.0 CONNECT with an empty ClientId, accepted with the server's Assigned
-- Client Identifier: the session belongs to that identifier, which a later
-- reconnect must send ([MQTT-3.1.3-2]).
assignedClientId :: Property
assignedClientId =
  once $
    let connectEmpty =
          Command
            ( CmdConnect
                (RequestId 0)
                Connect
                  { connectVersion = MQTT50
                  , connectCleanStart = False
                  , connectKeepAlive = KeepAliveDisabled
                  , connectClientId = ClientId ""
                  , connectWill = Nothing
                  , connectUserName = Nothing
                  , connectPassword = Nothing
                  , connectProperties = persistent
                  }
            )
        inputs = [connectEmpty, connAckPresent50 False noConnAckProperties {CA.propAssignedClientIdentifier = "X"}]
        (_, final) = runVersion MQTT50 inputs
     in counterexample (show (sessionClientId (engineSession final))) $
          property (sessionClientId (engineSession final) == Just (ClientId "X"))

-- Session store --------------------------------------------------------------

-- | The inputs that open a session at a version: a persistent CONNECT and its
-- CONNACK with Session Present 0.
openSession :: ProtocolVersion -> [Input]
openSession MQTT311 =
  [ connectCmd 0 False
  , Received
      ( ConnAckPacket
          ConnAck
            { connAckSessionPresent = False
            , connAckResult = ConnAckV311 ReturnAccepted
            , connAckProperties = noConnAckProperties
            }
      )
  ]
openSession MQTT50 = [connectClean50 0 False persistent, connAckPresent50 False noConnAckProperties]

-- | An open session with a QoS 1 message awaiting PUBACK, a QoS 2 message
-- awaiting PUBCOMP, and a QoS 2 message received and not yet released.
busySession :: ProtocolVersion -> [Input]
busySession version =
  openSession version
    ++ [ publishN 5 AtLeastOnce 1
       , publishN 6 ExactlyOnce 1
       , Received (PubRecPacket (ack 2))
       , qos2Publish 7
       ]

-- | A session written to bytes and read back is the same session: the same
-- outbound messages in the same order, the same QoS 2 identifiers received,
-- and the same ClientId and expiry ([MQTT-3.1.2-23]; v3 [MQTT-4.1.0-1]).
snapshotRoundTrip :: ProtocolVersion -> Property
snapshotRoundTrip version =
  once $
    let (_, final) = runVersion version (busySession version)
        now = 1000
     in case storedSession now final of
          Nothing -> counterexample "no snapshot" False
          Just bytes -> case decodeSnapshot now version bytes of
            Nothing -> counterexample "not read back" False
            Just snap ->
              let restored = restoredEngine version (MonoTime 0) snap
               in counterexample (show (savedFlows final)) $
                    property
                      ( savedFlows restored == savedFlows final
                          && engineInboundQoS2 restored == engineInboundQoS2 final
                          && sessionClientId (engineSession restored) == sessionClientId (engineSession final)
                          && sessionExpiry (engineSession restored) == sessionExpiry (engineSession final)
                          && sessionExists (engineSession restored)
                      )

-- | A restored message counts its Message Expiry Interval from the moment the
-- session was restored, so the time it is held in this process comes off it.
-- Restored at 0 with an interval of 60, and resent once the clock reads 10
-- seconds, its PUBLISH carries 50 seconds.
restoredAgesInProcess :: Property
restoredAgesInProcess =
  once $
    let expiringPublish =
          Command
            ( CmdPublish
                (RequestId 5)
                Message
                  { messageTopic = TopicName "t"
                  , messagePayload = Payload "x"
                  , messageQoS = AtLeastOnce
                  , messageRetain = False
                  , messageProperties = noPublishProperties {P.propMessageExpiryInterval = MessageExpiryInterval 60}
                  }
            )
        (_, source) = runVersion MQTT50 (openSession MQTT50 ++ [expiringPublish])
     in case storedSession 1000 source >>= decodeSnapshot 1000 MQTT50 of
          Nothing -> counterexample "no snapshot" False
          Just snap ->
            let restored = restoredEngine MQTT50 (MonoTime 0) snap
                inputs = at 10000 [Tick, connectClean50 200 False persistent, connAckPresent50 True noConnAckProperties]
                (_, steps) = mapAccumL (flip (stepTimed testConfig)) restored inputs
                resent = [expiryOf (publishMessage p) | Send (PublishPacket p) <- concat steps]
             in counterexample (show resent) $ property (resent == [Just 50])

-- | The time a snapshot waited is taken off the Message Expiry Interval of
-- its messages. Saved at 1000 seconds with an interval of 10, read at 1004 the
-- message has 6 left, and read at 1010 it has run out and is left out.
snapshotAges :: Property
snapshotAges =
  once $
    let expiringPublish =
          Command
            ( CmdPublish
                (RequestId 5)
                Message
                  { messageTopic = TopicName "t"
                  , messagePayload = Payload "x"
                  , messageQoS = AtLeastOnce
                  , messageRetain = False
                  , messageProperties = noPublishProperties {P.propMessageExpiryInterval = MessageExpiryInterval 10}
                  }
            )
        (_, final) = runVersion MQTT50 (openSession MQTT50 ++ [expiringPublish])
        flowExpiry flow = case flow of
          SavedPublish _ _ message -> expiryOf message
          _ -> Nothing
        expiryAt time bytes =
          fmap
            (map flowExpiry . snapshotFlows)
            (decodeSnapshot time MQTT50 bytes)
     in case storedSession 1000 final of
          Nothing -> counterexample "no snapshot" False
          Just bytes ->
            counterexample (show (expiryAt 1004 bytes, expiryAt 1010 bytes)) $
              property (expiryAt 1004 bytes == Just [Just 6] && expiryAt 1010 bytes == Just [])

-- | A session with an expiry of 60 seconds, saved at 1000, is gone at 1060
-- ([MQTT-3.1.2-23]): it is read at 1059 and not at 1060.
snapshotExpires :: Property
snapshotExpires =
  once $
    let (_, final) =
          runVersion
            MQTT50
            [ connectClean50 0 False (noConnectProperties {C.propSessionExpiryInterval = SessionExpiryInterval 60})
            , connAckPresent50 False noConnAckProperties
            ]
     in case storedSession 1000 final of
          Nothing -> counterexample "no snapshot" False
          Just bytes ->
            property (isJust (decodeSnapshot 1059 MQTT50 bytes) && isNothing (decodeSnapshot 1060 MQTT50 bytes))

-- | A snapshot is read only at the version it was written at, in full, and in
-- the format it was written in. Another version, any truncation and another
-- format byte each give nothing.
snapshotRejects :: Property
snapshotRejects =
  once $
    let (_, final) = runVersion MQTT50 (busySession MQTT50)
     in case storedSession 1000 final of
          Nothing -> counterexample "no snapshot" False
          Just bytes ->
            property
              ( isNothing (decodeSnapshot 1000 MQTT311 bytes)
                  && and [isNothing (decodeSnapshot 1000 MQTT50 (ByteString.take n bytes)) | n <- [0 .. ByteString.length bytes - 1]]
                  && isNothing (decodeSnapshot 1000 MQTT50 (ByteString.cons 9 (ByteString.drop 1 bytes)))
                  && isJust (decodeSnapshot 1000 MQTT50 bytes)
              )

-- | The session that 'snapshotFormat' and 'snapshotFormatLoads' write and
-- read: a QoS 1 PUBLISH awaiting PUBACK with a Message Expiry Interval of 10,
-- a QoS 2 PUBLISH awaiting PUBREC, a QoS 2 PUBLISH awaiting PUBCOMP, and a
-- QoS 2 identifier received, with a Session Expiry Interval of 600.
formatEngine :: Engine
formatEngine =
  snd
    ( runVersion
        MQTT50
        ( openSession MQTT50
            ++ [ expiring 5 AtLeastOnce (Just 10)
               , publishN 6 ExactlyOnce 1
               , Received (PubRecPacket (ack 2))
               , publishN 7 ExactlyOnce 1
               , qos2Publish 7
               ]
        )
    )

-- | The bytes of 'formatEngine' saved at 1000 seconds, in format 2. The first
-- message expires at 1010 seconds; the other does not expire, so its deadline
-- is 0.
formatBytes :: [Word8]
formatBytes =
  [ 2, 5, 0, 1, 99, 0, 0, 2, 88, 0, 0, 0, 0, 0, 0, 3, 232, 0, 0, 0, 3
  , 1, 0, 1, 0, 0, 0, 0, 0, 0, 3, 242, 0, 0, 0, 14, 50, 12, 0, 1, 116, 0, 1, 5, 2, 0, 0, 0, 10, 120
  , 3, 0, 2
  , 2, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9, 52, 7, 0, 1, 116, 0, 3, 0, 120
  , 0, 0, 0, 1, 0, 7
  ]

-- | A snapshot of 'formatEngine' is the format 2 layout, byte for byte.
snapshotFormat :: Property
snapshotFormat =
  once $
    let actual = fmap ByteString.unpack (storedSession 1000 formatEngine)
     in counterexample (show actual) $ property (actual == Just formatBytes)

-- | The format 2 bytes of 'formatEngine' load back to the same snapshot: the
-- same flows, the QoS 2 identifier received, the ClientId and the expiry.
snapshotFormatLoads :: Property
snapshotFormatLoads =
  once $
    let expected =
          Snapshot
            { snapshotClientId = ClientId "c"
            , snapshotExpiry = SessionExpiryInterval 600
            , snapshotFlows = savedFlows formatEngine
            , snapshotInbound = [PacketId 7]
            }
        loaded = decodeSnapshot 1000 MQTT50 (ByteString.pack formatBytes)
     in counterexample (show loaded) $ property (loaded == Just expected)

-- | The deadline stored with a message decides what it has left when read,
-- up to the interval stored in its PUBLISH. The first message of
-- 'formatBytes' has an interval of 10. Read at 1000 seconds, a deadline of
-- 1004 leaves 4, a deadline of 2000 leaves the 10 and no more, and a deadline
-- of 1000 has passed, so the message is left out.
snapshotDeadline :: Property
snapshotDeadline =
  once $
    let withDeadline :: [Word8] -> ByteString.ByteString
        withDeadline deadline = ByteString.pack (take 24 formatBytes ++ deadline ++ drop 32 formatBytes)
        firstExpiry :: [Word8] -> Maybe [Maybe Word32]
        firstExpiry deadline =
          fmap
            (\snap -> [expiryOf message | SavedPublish AwaitingAck _ message <- snapshotFlows snap])
            (decodeSnapshot 1000 MQTT50 (withDeadline deadline))
        results =
          ( firstExpiry [0, 0, 0, 0, 0, 0, 3, 236]
          , firstExpiry [0, 0, 0, 0, 0, 0, 7, 208]
          , firstExpiry [0, 0, 0, 0, 0, 0, 3, 232]
          )
     in counterexample (show results) $
          property (results == (Just [Just 4], Just [Just 10], Just []))

-- | A snapshot that is well formed but that the engine could not resume is
-- not read. Each case is 'formatBytes' with one change: a packet identifier
-- of 0, one identifier in two flows, a PUBLISH whose QoS is not the one its
-- flow waits for, and a PUBLISH that cannot be sent again as stored. The
-- last flow written back unchanged still loads.
snapshotContent :: Property
snapshotContent =
  once $
    let loads :: [Word8] -> Bool
        loads = isJust . decodeSnapshot 1000 MQTT50 . ByteString.pack
        set :: Int -> Word8 -> [Word8]
        set index byte = take index formatBytes ++ [byte] ++ drop (index + 1) formatBytes
        lastFlow :: [Word8] -> [Word8]
        lastFlow publish =
          take 53 formatBytes
            ++ [2, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, fromIntegral (length publish)]
            ++ publish
            ++ drop 77 formatBytes
        cases :: [(String, [Word8])]
        cases =
          [ ("release with identifier 0", set 52 0)
          , ("identifier 1 in two flows", set 52 1)
          , ("received identifier 0", set 82 0)
          , ("QoS 1 PUBLISH in a flow awaiting PUBREC", set 21 2)
          , ("QoS 2 PUBLISH in a flow awaiting PUBACK", set 53 1)
          , ("PUBLISH with a Topic Alias", lastFlow [52, 10, 0, 1, 116, 0, 3, 3, 35, 0, 5, 120])
          , ("PUBLISH with a Subscription Identifier", lastFlow [52, 9, 0, 1, 116, 0, 3, 2, 11, 1, 120])
          ]
        loaded :: [String]
        loaded = [name | (name, bytes) <- cases, loads bytes]
     in counterexample ("loaded: " ++ show loaded) $
          property (loads (lastFlow [52, 7, 0, 1, 116, 0, 3, 0, 120]) && null loaded)

-- | A PUBLISH or SUBSCRIBE above the server's Maximum Packet Size fails with
-- 'PacketTooLarge'; nothing is sent and no packet identifier or quota is
-- taken ([MQTT-3.2.2-15]). One that fits goes out. QoS 0 is checked too. The
-- sizes include the fixed header: a 5.0 QoS 1 PUBLISH to "t" is 8 bytes plus
-- the payload, QoS 0 is 6 plus the payload, and the SUBSCRIBE is 11.
sizeRefused :: Property
sizeRefused =
  once $
    let limits = noConnAckProperties {CA.propMaximumPacketSize = PacketSize 10}
        before = snd (runVersion MQTT50 (connected50 limits))
        attempt input = runVersion MQTT50 (connected50 limits ++ [input])
        refused r input =
          let (steps, engine) = attempt input
           in last steps == [Complete (RequestId r) (LocalFailure PacketTooLarge)] && engine == before
        fits = sentPublishes (last (fst (attempt (publishN 5 AtLeastOnce 1))))
     in counterexample (show fits) $
          property
            ( refused 5 (publishN 5 AtLeastOnce 3)
                && refused 6 (publishN 6 AtMostOnce 6)
                && refused 7 (subscribeN 7)
                && fits == [(pid 1, False)]
            )

-- | With our Receive Maximum 2, two QoS 1 PUBLISHes still unacknowledged are
-- delivered; a third, of either QoS, is not delivered: DISCONNECT 0x93 is
-- sent and the connection closes (v5 §3.3.4, [MQTT-3.3.4-9]; v5 §4.13).
inboundReceiveMax :: Property
inboundReceiveMax =
  once $
    let base = [connect50 0 (ownReceiveMax 2), connAck50 0x00 noConnAckProperties, qos1Publish 1, qos2Publish 2]
        (steps, _) = runVersion MQTT50 base
        third input = lastOutputs50 (base ++ [input])
        exceeded outputs =
          disconnectThenClose ReasonReceiveMaximumExceeded outputs && null [() | Deliver _ _ <- outputs]
     in counterexample (show (steps, third (qos1Publish 3))) $
          property
            ( all (any isDeliver) (drop 2 steps)
                && exceeded (third (qos1Publish 3))
                && exceeded (third (qos2Publish 3))
            )
  where
    isDeliver (Deliver _ _) = True
    isDeliver _ = False

-- | The count against our Receive Maximum (1 here) ends with the PUBACK or
-- the PUBCOMP sent, and a QoS 2 PUBLISH repeated before PUBREL is not
-- counted twice (v5 §3.3.4).
inboundCountReleased :: Property
inboundCountReleased =
  once $
    let base = [connect50 0 (ownReceiveMax 1), connAck50 0x00 noConnAckProperties]
        afterPuback = base ++ [qos1Publish 1, Enqueued (PacketId 1), qos1Publish 2]
        afterPubcomp =
          base ++ [qos2Publish 1, Enqueued (PacketId 1), Received (PubRelPacket (ack 1)), qos1Publish 2]
        duplicate = base ++ [qos2Publish 1, Enqueued (PacketId 1), qos2Publish 1]
        open inputs = engineConnState (snd (runVersion MQTT50 inputs)) == Connected
     in property (open afterPuback && open afterPubcomp && open duplicate)

-- | 'Oversized' on a connected 5.0 connection: DISCONNECT 0x95, then the
-- close (v5 §3.1.2.11.4; v5 §4.13).
oversized50 :: Property
oversized50 =
  once $
    let outputs = lastOutputs50 (connected50 noConnAckProperties ++ [Oversized])
     in counterexample (show outputs) (property (disconnectThenClose ReasonPacketTooLarge outputs))

-- | 'Oversized' before CONNACK closes without DISCONNECT, since nothing but
-- CONNECT is sent before CONNACK (plan §5.1).
oversizedConnecting :: Property
oversizedConnecting =
  once $
    let outputs = lastOutputs50 [connect50 0 noConnectProperties, Oversized]
     in counterexample (show outputs) $
          property
            ( not (any isSend outputs)
                && [code | Close (ClosedProtocolError code _) <- outputs] == [ReasonPacketTooLarge]
            )

-- | On 3.1.1, 'Oversized' closes without a packet (v3 §4.8).
oversized311 :: Property
oversized311 =
  once $
    let outputs = lastOutputs (connected ++ [Oversized])
     in counterexample (show outputs) $
          property
            ( not (any isSend outputs)
                && [code | Close (ClosedProtocolError code _) <- outputs] == [ReasonPacketTooLarge]
            )

-- 5.0 topic aliases -----------------------------------------------------------

-- | A connected 5.0 engine's inputs, with our CONNECT properties and the
-- server's CONNACK properties.
connectedWith :: ConnectProperties -> ConnAckProperties -> [Input]
connectedWith ours theirs = [connect50 0 ours, connAck50 0x00 theirs]

-- | CONNECT properties of a session that outlives its connection: a Session
-- Expiry Interval of 600 seconds (v5 §3.1.2.11.2). A Clean Start 0 CONNECT
-- with no such interval ends its session with the connection, so a reconnect
-- has nothing to resume.
persistent :: ConnectProperties
persistent = persisting noConnectProperties

-- | The given properties with a Session Expiry Interval of 600 seconds.
persisting :: ConnectProperties -> ConnectProperties
persisting properties = properties {C.propSessionExpiryInterval = SessionExpiryInterval 600}

-- | CONNECT properties with only a Topic Alias Maximum.
ownAliasMax :: Word16 -> ConnectProperties
ownAliasMax n = noConnectProperties {C.propTopicAliasMaximum = TopicAliasMaximum n}

-- | CONNACK properties with only a Topic Alias Maximum.
aliasMax :: Word16 -> ConnAckProperties
aliasMax n = noConnAckProperties {CA.propTopicAliasMaximum = TopicAliasMaximum n}

-- | An inbound QoS 0 PUBLISH with this topic and Topic Alias.
aliasedPublish :: TopicName -> Word16 -> Input
aliasedPublish topic alias =
  Received
    ( PublishPacket
        Publish
          { publishDup = False
          , publishPacketId = Nothing
          , publishMessage =
              Message
                { messageTopic = topic
                , messagePayload = Payload "x"
                , messageQoS = AtMostOnce
                , messageRetain = False
                , messageProperties = noPublishProperties {P.propTopicAlias = TopicAlias alias}
                }
          }
    )

-- | A publish request on this topic.
publishTo :: Word -> QoS -> TopicName -> Input
publishTo r qos topic =
  case publishN r qos 1 of
    Command (CmdPublish requestId message) ->
      Command (CmdPublish requestId message {messageTopic = topic})
    other -> other

-- | The topics and Topic Aliases of the PUBLISHes sent.
sentAliases :: [Output] -> [(TopicName, Maybe Word16)]
sentAliases outputs =
  [ (messageTopic m, aliasOf m)
  | Send (PublishPacket p) <- outputs
  , let m = publishMessage p
  ]

-- | The topics and Topic Aliases of the messages delivered.
delivered :: [Output] -> [(TopicName, Maybe Word16)]
delivered outputs =
  [(messageTopic m, aliasOf m) | Deliver _ m <- outputs]

-- | A message's Topic Alias, if it has one.
aliasOf :: Message PublishProperties -> Maybe Word16
aliasOf m =
  case P.propTopicAlias (messageProperties m) of
    NoTopicAlias -> Nothing
    TopicAlias alias -> Just alias

-- | An inbound Topic Alias above the Topic Alias Maximum of our CONNECT is
-- Topic Alias invalid, 0x94 (v5 §3.3.4 rule 1; [MQTT-3.1.2-26]). With no
-- Topic Alias Maximum in the CONNECT our maximum is 0, so any alias is.
inboundAliasAboveMax :: Property
inboundAliasAboveMax =
  once $
    let above = lastOutputs50 (connectedWith (ownAliasMax 2) noConnAckProperties ++ [aliasedPublish (TopicName "t") 3])
        none = lastOutputs50 (connectedWith noConnectProperties noConnAckProperties ++ [aliasedPublish (TopicName "t") 1])
     in counterexample (show (above, none)) $
          property
            ( disconnectThenClose ReasonTopicAliasInvalid above
                && disconnectThenClose ReasonTopicAliasInvalid none
            )

-- | An inbound alias with no mapping and an empty topic is a Protocol Error:
-- DISCONNECT 0x82 (v5 §3.3.4 rule 3a).
inboundAliasUnknown :: Property
inboundAliasUnknown =
  once $
    let outputs =
          lastOutputs50
            (connectedWith (ownAliasMax 2) noConnAckProperties ++ [aliasedPublish (TopicName "t") 1, aliasedPublish (TopicName "") 2])
     in counterexample (show outputs) $
          property (disconnectThenClose ReasonProtocolError outputs && null (delivered outputs))

-- | An alias with a topic defines the mapping; an alias with an empty topic
-- uses it; a new topic redefines it (v5 §3.3.4 rules 2 and 3b). Every
-- message is delivered with its topic and without the alias property, and
-- the largest alias our maximum allows is accepted ([MQTT-3.3.2-10]).
inboundAliasUsed :: Property
inboundAliasUsed =
  once $
    let inputs =
          connectedWith (ownAliasMax 2) noConnAckProperties
            ++ [ aliasedPublish (TopicName "a/b") 2
               , aliasedPublish (TopicName "") 2
               , aliasedPublish (TopicName "c") 2
               , aliasedPublish (TopicName "") 2
               ]
        (steps, final) = runVersion MQTT50 inputs
     in counterexample (show (drop 2 steps)) $
          property
            ( map delivered (drop 2 steps)
                == [[(TopicName "a/b", Nothing)], [(TopicName "a/b", Nothing)], [(TopicName "c", Nothing)], [(TopicName "c", Nothing)]]
                && toList (engineAliasReceive final) == [TopicName "c"]
            )

-- | Inbound mappings belong to the connection: after a reconnect, the alias
-- defined on the old one is unknown, so using it with an empty topic is a
-- Protocol Error ([MQTT-3.3.2-7]; v5 §3.3.4 rule 3a).
inboundAliasReconnect :: Property
inboundAliasReconnect =
  once $
    let inputs =
          connectedWith (ownAliasMax 2) noConnAckProperties
            ++ [ aliasedPublish (TopicName "a") 1
               , TransportFailed (userError "gone")
               , connect50 0 (ownAliasMax 2)
               , connAck50 0x00 noConnAckProperties
               , aliasedPublish (TopicName "") 1
               ]
        outputs = lastOutputs50 inputs
     in counterexample (show outputs) (property (disconnectThenClose ReasonProtocolError outputs))

-- | The first PUBLISH on a topic carries the topic and a new alias; later
-- ones carry the alias and an empty topic (v5 §3.3.2.3.4). Aliases start at
-- 1, never 0 ([MQTT-3.3.2-8]). QoS 0 and QoS 1 share the table, and the
-- in-flight message keeps no alias.
outboundAliasUsed :: Property
outboundAliasUsed =
  once $
    let inputs =
          connectedWith noConnectProperties (aliasMax 5)
            ++ [ publishTo 5 AtMostOnce (TopicName "a/b")
               , publishTo 6 AtLeastOnce (TopicName "a/b")
               , publishTo 7 AtMostOnce (TopicName "c/d")
               , publishTo 8 AtMostOnce (TopicName "a/b")
               ]
        (steps, final) = runVersion MQTT50 inputs
        inFlightAliases =
          [ aliasOf message
          | InFlight {flightStage = Published AwaitingAck message _} <- toList (engineInFlight final)
          ]
     in counterexample (show (drop 2 steps)) $
          property
            ( map sentAliases (drop 2 steps)
                == [[(TopicName "a/b", Just 1)], [(TopicName "", Just 1)], [(TopicName "c/d", Just 2)], [(TopicName "", Just 1)]]
                && toList (engineAliasSend final) == [1, 2]
                && inFlightAliases == [Nothing]
            )

-- | With the server's Topic Alias Maximum 1, the second topic goes with its
-- full name and no alias, every time ([MQTT-3.3.2-9], [MQTT-3.2.2-17]).
outboundAliasMax :: Property
outboundAliasMax =
  once $
    let inputs =
          connectedWith noConnectProperties (aliasMax 1)
            ++ [publishTo 5 AtMostOnce (TopicName "a"), publishTo 6 AtMostOnce (TopicName "b"), publishTo 7 AtMostOnce (TopicName "b")]
        (steps, _) = runVersion MQTT50 inputs
     in counterexample (show (drop 2 steps)) $
          map sentAliases (drop 2 steps) === [[(TopicName "a", Just 1)], [(TopicName "b", Nothing)], [(TopicName "b", Nothing)]]

-- | With the server's Topic Alias Maximum 0 or absent no alias is sent
-- ([MQTT-3.2.2-18]), and on 3.1.1 none either.
outboundNoAlias :: Property
outboundNoAlias =
  once $
    let twice limits = connectedWith noConnectProperties limits ++ [publishTo 5 AtMostOnce (TopicName "a"), publishTo 6 AtLeastOnce (TopicName "a")]
        sentWith limits = concatMap sentAliases (fst (runVersion MQTT50 (twice limits)))
        sent311 = concatMap sentAliases (fst (run (connected ++ [publishTo 5 AtMostOnce (TopicName "a"), publishTo 6 AtMostOnce (TopicName "a")])))
        plain = [(TopicName "a", Nothing), (TopicName "a", Nothing)]
     in counterexample (show (sentWith (aliasMax 0), sentWith noConnAckProperties, sent311)) $
          property (sentWith (aliasMax 0) == plain && sentWith noConnAckProperties == plain && sent311 == plain)

-- | The outbound table is cleared when a new connection starts
-- ([MQTT-3.3.2-7]). On Session Present 1 the first resend on a topic defines
-- its alias again, with the topic, and the next resend on that topic uses it
-- alone.
outboundAliasReconnect :: Property
outboundAliasReconnect =
  once $
    let inputs =
          [ connectClean50 0 False persistent
          , connAckPresent50 False (aliasMax 3)
          , publishTo 5 AtLeastOnce (TopicName "a")
          , publishTo 6 AtLeastOnce (TopicName "a")
          , TransportFailed (userError "gone")
          , connectClean50 9 False persistent
          , connAckPresent50 True (aliasMax 3)
          ]
        (steps, _) = runVersion MQTT50 inputs
        reconnecting = snd (runVersion MQTT50 (take 6 inputs))
     in counterexample (show (drop 2 steps)) $
          property
            ( map sentAliases (take 2 (drop 2 steps)) == [[(TopicName "a", Just 1)], [(TopicName "", Just 1)]]
                && null (engineAliasSend reconnecting)
                && sentAliases (steps !! 6) == [(TopicName "a", Just 1), (TopicName "", Just 1)]
            )

-- | The state 'reconnect' starts from: a QoS 1 message in flight on topic "a"
-- with Receive Maximum 1, so the quota is 0 and held by identifier 1, alias 1
-- defined both ways, and an inbound QoS 2 identifier 7, then a DISCONNECT.
-- The CONNECT after a DISCONNECT resets the per-connection state: the quota
-- to its default (v5 §4.9), the held set (plan Step 2) and both alias tables
-- (v5 §3.3.2.3.4; [MQTT-3.3.2-7]). The session state stays until CONNACK.
-- With Session Present 1 and Receive Maximum 2, the resend takes one unit of
-- the new quota ([MQTT-4.9.0-1], [MQTT-4.9.0-2]).
reconnectResets :: Property
reconnectResets =
  once $
    let limits = (receiveMax 1) {CA.propTopicAliasMaximum = TopicAliasMaximum 3}
        before =
          [ connectClean50 0 False (persisting (ownAliasMax 3))
          , connAckPresent50 False limits
          , publishTo 5 AtLeastOnce (TopicName "a")
          , aliasedPublish (TopicName "b") 1
          , qos2Publish 7
          , Command (CmdDisconnect (RequestId 6) Disconnect {disconnectReason = ReasonCode 0, disconnectProperties = noDisconnectProperties})
          ]
        closing = snd (runVersion MQTT50 before)
        connecting = snd (runVersion MQTT50 (before ++ [connectClean50 9 False (persisting (ownAliasMax 3))]))
        (steps, resumed) =
          runVersion MQTT50 (before ++ [connectClean50 9 False (persisting (ownAliasMax 3)), connAckPresent50 True (receiveMax 2)])
     in counterexample (show closing ++ "\n" ++ show connecting ++ "\n" ++ show resumed) $
          property
            ( engineConnState closing == Idle
                && quotaLeft closing == 0
                && heldIds closing == [PacketId 1]
                && not (null (engineAliasSend closing))
                && not (null (engineAliasReceive closing))
                && engineConnState connecting == Connecting
                && quotaLeft connecting == 65535
                && null (heldIds connecting)
                && null (engineAliasSend connecting)
                && null (engineAliasReceive connecting)
                && [flightPacketId f | f <- toList (engineInFlight connecting), Published AwaitingAck _ _ <- [flightStage f]] == [PacketId 1]
                && toList (engineInboundQoS2 connecting) == [PacketId 7]
                && sentPublishes (last steps) == [(pid 1, True)]
                && quotaLeft resumed == 1
                && heldIds resumed == [PacketId 1]
            )

-- | A message that carries its own Topic Alias is refused with
-- 'TopicAliasNotAllowed': nothing is sent and the engine is unchanged.
callerAliasRefused :: Property
callerAliasRefused =
  once $
    let base = connectedWith noConnectProperties (aliasMax 5)
        request qos =
          case publishTo 5 qos (TopicName "a") of
            Command (CmdPublish r m) -> Command (CmdPublish r m {messageProperties = noPublishProperties {P.propTopicAlias = TopicAlias 1}})
            other -> other
        before = snd (runVersion MQTT50 base)
        refused qos =
          let (steps, engine) = runVersion MQTT50 (base ++ [request qos])
           in last steps == [Complete (RequestId 5) (LocalFailure TopicAliasNotAllowed)] && engine == before
     in property (refused AtMostOnce && refused AtLeastOnce)

-- | A client's PUBLISH carries no Subscription Identifier (v5
-- [MQTT-3.3.4-6]). A message with one is refused with
-- 'SubscriptionIdentifierNotAllowed': nothing is sent and the engine is
-- unchanged.
callerSubscriptionIdRefused :: Property
callerSubscriptionIdRefused =
  once $
    let base = connected50 noConnAckProperties
        request qos =
          case publishTo 5 qos (TopicName "a") of
            Command (CmdPublish r m) ->
              Command (CmdPublish r m {messageProperties = noPublishProperties {P.propSubscriptionIdentifiers = [SubscriptionIdentifier 1]}})
            other -> other
        before = snd (runVersion MQTT50 base)
        refused qos =
          let (steps, engine) = runVersion MQTT50 (base ++ [request qos])
           in last steps == [Complete (RequestId 5) (LocalFailure SubscriptionIdentifierNotAllowed)] && engine == before
     in property (refused AtMostOnce && refused AtLeastOnce)

-- | The aliased PUBLISH is the packet on the wire, so it is the one checked
-- against the server's Maximum Packet Size ([MQTT-3.2.2-15]). A QoS 1
-- PUBLISH to "t" with a 1-byte payload is 9 bytes, 12 with an alias
-- definition, and with the alias alone 11 plus the payload. With a limit of
-- 10 the first send goes with the full topic and defines no alias. With a
-- limit of 12 the first send defines alias 1; a later 3-byte payload fits
-- with the full topic (11 bytes) but not with the alias alone (13), so it
-- goes with the full topic. A PUBLISH too large in every form is refused.
aliasSizeFallback :: Property
aliasSizeFallback =
  once $
    let limits n = (aliasMax 5) {CA.propMaximumPacketSize = PacketSize n}
        (small, smallFinal) = runVersion MQTT50 (connectedWith noConnectProperties (limits 10) ++ [publishN 5 AtLeastOnce 1])
        (large, _) =
          runVersion MQTT50 (connectedWith noConnectProperties (limits 12) ++ [publishN 5 AtLeastOnce 1, publishN 6 AtLeastOnce 3])
        sizes outputs = [either (const 0) ByteString.length (encodePacket MQTT50 (PublishPacket p)) | Send (PublishPacket p) <- outputs]
        tooLarge = lastOutputs50 (connectedWith noConnectProperties (limits 10) ++ [publishN 5 AtLeastOnce 3])
     in counterexample (show (drop 2 small, drop 2 large, tooLarge)) $
          property
            ( sentAliases (last small) == [(TopicName "t", Nothing)]
                && null (engineAliasSend smallFinal)
                && sentAliases (large !! 2) == [(TopicName "t", Just 1)]
                && sizes (large !! 2) == [12]
                && sentAliases (large !! 3) == [(TopicName "t", Nothing)]
                && sizes (large !! 3) == [11]
                && tooLarge == [Complete (RequestId 5) (LocalFailure PacketTooLarge)]
            )

-- Subscriptions ---------------------------------------------------------------

-- | Subscribe options with this QoS and nothing else set.
plainOptions :: QoS -> SubscribeOptions
plainOptions qos =
  SubscribeOptions
    { subOptMaxQoS = qos
    , subOptNoLocal = False
    , subOptRetainAsPublished = False
    , subOptRetainHandling = SendRetainedOnSubscribe
    }

-- | The shared subscription @$share/g/a@.
sharedA :: SubscriptionFilter
sharedA = SharedSubscription (SharedFilter "g" (TopicFilter "a"))

-- | A subscribe request with request identifier 7.
subscribeWith :: NonEmpty Subscription -> SubscribeProperties -> Input
subscribeWith subscriptions properties = Command (CmdSubscribe (RequestId 7) subscriptions properties)

-- | A subscribe request for two plain filters, request identifier 7.
subscribeTwo :: Input
subscribeTwo =
  subscribeWith
    ( Subscription (PlainFilter (TopicFilter "a")) (plainOptions AtLeastOnce)
        :| [Subscription (PlainFilter (TopicFilter "b/#")) (plainOptions ExactlyOnce)]
    )
    noSubscribeProperties

-- | An unsubscribe request for two plain filters, request identifier 8.
unsubscribeTwo :: Input
unsubscribeTwo =
  Command
    ( CmdUnsubscribe
        (RequestId 8)
        (PlainFilter (TopicFilter "a") :| [PlainFilter (TopicFilter "b/#")])
        noUnsubscribeProperties
    )

-- | A SUBACK with this packet identifier and these codes.
subAck :: Word -> NonEmpty Word8 -> Input
subAck p codes =
  Received
    ( SubAckPacket
        SomeAck
          { ackPacketId = PacketId (fromIntegral p)
          , ackReason = fmap ReasonCode codes
          , ackProperties = noAckProperties
          }
    )

-- | An UNSUBACK with this packet identifier and these codes.
unsubAck :: Word -> NonEmpty Word8 -> Input
unsubAck p codes =
  Received
    ( UnsubAckPacket
        SomeAck
          { ackPacketId = PacketId (fromIntegral p)
          , ackReason = fmap ReasonCode codes
          , ackProperties = noAckProperties
          }
    )

-- | The SUBSCRIBE packets sent.
sentSubscribes :: [Output] -> [Subscribe]
sentSubscribes outputs = [s | Send (SubscribePacket s) <- outputs]

-- | The engine refuses a 5.0 SUBSCRIBE that sets No Local on a shared
-- subscription: the request fails with 'InvalidRequest' and nothing is sent
-- ([MQTT-3.8.3-4]). The check is in the SUBSCRIBE encoder.
sharedNoLocalRefused :: Property
sharedNoLocalRefused =
  once $
    let noLocal = (plainOptions AtMostOnce) {subOptNoLocal = True}
        outputs =
          lastOutputs50
            ( connected50 noConnAckProperties
                ++ [ subscribeWith
                       (Subscription (PlainFilter (TopicFilter "x")) (plainOptions AtMostOnce) :| [Subscription sharedA noLocal])
                       noSubscribeProperties
                   ]
            )
     in outputs === [Complete (RequestId 7) (LocalFailure (InvalidRequest NoLocalOnSharedSubscription))]

-- | No Local on a plain filter and a shared filter without No Local are both
-- sent, in one SUBSCRIBE.
sharedNoLocalAllowed :: Property
sharedNoLocalAllowed =
  once $
    let noLocal = (plainOptions AtMostOnce) {subOptNoLocal = True}
        subscriptions = Subscription (PlainFilter (TopicFilter "x")) noLocal :| [Subscription sharedA (plainOptions AtLeastOnce)]
        outputs = lastOutputs50 (connected50 noConnAckProperties ++ [subscribeWith subscriptions noSubscribeProperties])
     in counterexample (show outputs) $
          map subscribeSubscriptions (sentSubscribes outputs) === [subscriptions]

-- | A valid Subscription Identifier is sent as given, in the SUBSCRIBE
-- properties: property 0x0B and its Variable Byte Integer on the wire.
subIdSent :: Property
subIdSent =
  once $
    let sent subId = sentSubscribes (lastOutputs50 (connected50 noConnAckProperties ++ [subscribeWith (one "a") (withId subId)]))
        wire subId = map (encodePacket MQTT50 . SubscribePacket) (sent subId)
        hasId bytes = either (const False) (ByteString.isInfixOf (ByteString.pack bytes))
     in counterexample (show (wire 1, wire 268435455)) $
          map (fmap getSubscriptionIdentifier . S.propSubscriptionIdentifier . subscribeProperties) (sent 1 ++ sent 268435455)
            === [Just 1, Just 268435455]
            .&&. property (all (hasId [0x0B, 0x01]) (wire 1))
            .&&. property (all (hasId [0x0B, 0xFF, 0xFF, 0xFF, 0x7F]) (wire 268435455))

-- | When the CONNACK says wildcard subscriptions, Subscription Identifiers or
-- shared subscriptions are not supported, a SUBSCRIBE that uses one is a
-- Protocol Error for the server (v5 §3.2.2.3.11 to §3.2.2.3.13). The engine
-- refuses it, as it refuses a PUBLISH above the Maximum QoS: the request
-- fails, nothing is sent and the connection stays open. A SUBSCRIBE that
-- uses none of the three is sent under the same CONNACK, and each one is
-- sent when the CONNACK does not turn it off.
availabilityRefused :: Property
availabilityRefused =
  once $
    let noWildcard = noConnAckProperties {CA.propWildcardSubscriptionAvailable = False}
        noShared = noConnAckProperties {CA.propSharedSubscriptionAvailable = False}
        noSubId = noConnAckProperties {CA.propSubscriptionIdentifierAvailable = False}
        none =
          noConnAckProperties
            { CA.propWildcardSubscriptionAvailable = False
            , CA.propSubscriptionIdentifierAvailable = False
            , CA.propSharedSubscriptionAvailable = False
            }
        shared = Subscription sharedA (plainOptions AtMostOnce) :| []
        requests =
          [ (one "a/+", noSubscribeProperties)
          , (one "a/#", noSubscribeProperties)
          , (shared, noSubscribeProperties)
          , (one "a", withId 9)
          ]
        outcome limits (subscriptions, properties) =
          runVersion MQTT50 (connected50 limits ++ [subscribeWith subscriptions properties])
        refusals limits = [[err | Complete _ (LocalFailure err) <- last steps] | (steps, _) <- map (outcome limits) requests]
        sends limits = [length (sentSubscribes (last steps)) | (steps, _) <- map (outcome limits) requests]
        open limits = [engineConnState final == Connected | (_, final) <- map (outcome limits) requests]
     in counterexample (show (map refusals [noWildcard, noShared, noSubId, none])) $
          property
            ( refusals noWildcard == [[WildcardNotSupported], [WildcardNotSupported], [], []]
                && sends noWildcard == [0, 0, 1, 1]
                && refusals noShared == [[], [], [SharedNotSupported], []]
                && sends noShared == [1, 1, 0, 1]
                && refusals noSubId == [[], [], [], [SubscriptionIdentifierNotSupported]]
                && sends noSubId == [1, 1, 1, 0]
                && sends none == [0, 0, 0, 0]
                && sends noConnAckProperties == [1, 1, 1, 1]
                && and (open none)
                && length (sentSubscribes (last (fst (outcome none (one "a", noSubscribeProperties))))) == 1
            )

-- | All 65,535 packet identifiers are taken by SUBSCRIBEs awaiting SUBACK. A
-- QoS 1 publish and then a subscribe wait for one. The SUBACK that frees
-- identifier 1 sends the waiting SUBSCRIBE with it, though the publish was
-- asked for first; the SUBACK that frees identifier 2 sends the PUBLISH.
freedIdentifierOrder :: Property
freedIdentifierOrder =
  once $
    let full = connected50 noConnAckProperties ++ map subscribeN [10 .. 65544]
        waiting = full ++ [publishN 5 AtLeastOnce 1, subscribeN 6]
        (steps, final) = runVersion MQTT50 (waiting ++ [subAck 1 (0x00 :| []), subAck 2 (0x00 :| [])])
        (_, queued) = runVersion MQTT50 waiting
        first = steps !! (length steps - 2)
        second = last steps
     in counterexample (show (first, second)) $
          property
            ( length (inUse queued) == 65535
                && (length (engineWaitingPublishes queued), length (engineWaitingRequests queued)) == (1, 1)
                && map subscribePacketId (sentSubscribes first) == [PacketId 1]
                && null (sentPublishes first)
                && sentPublishes second == [(pid 2, False)]
                && null (sentSubscribes second)
                && (null (engineWaitingPublishes final) && null (engineWaitingRequests final))
            )

-- | A server's DISCONNECT 0xA2 after a SUBSCRIBE closes with
-- 'ClosedByServer'; nothing is sent back ([MQTT-3.14.4-1]).
availabilityServerDisconnect :: Property
availabilityServerDisconnect =
  once $
    let disconnect = Disconnect {disconnectReason = ReasonCode 0xA2, disconnectProperties = noDisconnectProperties}
        outputs =
          lastOutputs50
            ( connected50 noConnAckProperties
                ++ [subscribeWith (one "a/#") noSubscribeProperties, Received (DisconnectPacket disconnect)]
            )
     in counterexample (show outputs) $
          property
            ( not (any isSend outputs)
                && [d | Close (ClosedByServer d) <- outputs] == [disconnect]
            )

-- | Every combination of the options, as the engine sends it, has the
-- options byte of v5 §3.8.3.1: Maximum QoS in bits 0 and 1, No Local in bit
-- 2, Retain As Published in bit 3, Retain Handling in bits 4 and 5, and bits
-- 6 and 7 zero ([MQTT-3.8.3-5] for the server's side).
optionBits :: Property
optionBits =
  once $
    let combos =
          [ SubscribeOptions qos nl rap rh
          | qos <- [AtMostOnce, AtLeastOnce, ExactlyOnce]
          , nl <- [False, True]
          , rap <- [False, True]
          , rh <- [minBound .. maxBound]
          ]
        expected o =
          fromIntegral (fromEnum (subOptMaxQoS o))
            + (if subOptNoLocal o then 0x04 else 0)
            + (if subOptRetainAsPublished o then 0x08 else 0)
            + fromIntegral (fromEnum (subOptRetainHandling o)) * 0x10 :: Word8
        optionByte o =
          [ ByteString.last bytes
          | s <- sentSubscribes (lastOutputs50 (connected50 noConnAckProperties ++ [subscribeWith (Subscription (PlainFilter (TopicFilter "a")) o :| []) noSubscribeProperties]))
          , Right bytes <- [encodePacket MQTT50 (SubscribePacket s)]
          ]
     in map optionByte combos === map (\o -> [expected o]) combos

-- | SUBACK reason codes reach the caller as received, one per filter in the
-- SUBSCRIBE's order, failures such as 0x8F included ([MQTT-3.9.3-1]).
subAckPassThrough :: Property
subAckPassThrough =
  once $
    let outputs50 = lastOutputs50 (connected50 noConnAckProperties ++ [subscribeTwo, subAck 1 (0x8F :| [0x01])])
        outputs311 = lastOutputs (connected ++ [subscribeTwo, subAck 1 (0x80 :| [0x02])])
     in (outputs50, outputs311)
          === ( [Complete (RequestId 7) (SubscribeResult [ReasonCode 0x8F, ReasonCode 0x01])]
              , [Complete (RequestId 7) (SubscribeResult [ReasonCode 0x80, ReasonCode 0x02])]
              )

-- | A 5.0 SUBACK whose number of codes differs from the SUBSCRIBE's filters
-- is a Protocol Error: DISCONNECT 0x82, then close, and the request fails.
subAckMismatch50 :: NonEmpty Word8 -> Property
subAckMismatch50 codes =
  once $
    let outputs = lastOutputs50 (connected50 noConnAckProperties ++ [subscribeTwo, subAck 1 codes])
     in counterexample (show outputs) $
          property
            ( disconnectThenClose ReasonProtocolError outputs
                && null [() | Complete _ (SubscribeResult _) <- outputs]
            )

-- | On 3.1.1 the same mismatch closes without a packet (v3 §4.8,
-- [MQTT-3.8.4-5]).
subAckMismatch311 :: Property
subAckMismatch311 =
  once $
    let outputs = lastOutputs (connected ++ [subscribeTwo, subAck 1 (1 :| [])])
     in counterexample (show outputs) $
          property
            ( not (any isSend outputs)
                && [code | Close (ClosedProtocolError code _) <- outputs] == [ReasonProtocolError]
                && null [() | Complete _ (SubscribeResult _) <- outputs]
            )

-- | 5.0 UNSUBACK codes reach the caller as received, in filter order
-- ([MQTT-3.11.3-1]).
unsubAckPassThrough :: Property
unsubAckPassThrough =
  once $
    lastOutputs50 (connected50 noConnAckProperties ++ [unsubscribeTwo, unsubAck 1 (0x00 :| [0x11])])
      === [Complete (RequestId 8) (UnsubscribeResult [ReasonCode 0x00, ReasonCode 0x11])]

-- | A 5.0 UNSUBACK with the wrong number of codes is a Protocol Error.
unsubAckMismatch50 :: Property
unsubAckMismatch50 =
  once $
    let outputs = lastOutputs50 (connected50 noConnAckProperties ++ [unsubscribeTwo, unsubAck 1 (0x00 :| [])])
     in counterexample (show outputs) (property (disconnectThenClose ReasonProtocolError outputs))

-- | A 3.1.1 UNSUBACK carries no reason codes (v3 §3.11.3), so the request
-- completes with none, whatever the number of filters. The codec decodes it
-- with the single reason 0x00.
unsubAck311 :: Property
unsubAck311 =
  once $
    lastOutputs (connected ++ [unsubscribeTwo, unsubAck 1 (0x00 :| [])])
      === [Complete (RequestId 8) (UnsubscribeResult [])]

-- | One plain filter at QoS 0.
one :: Text -> NonEmpty Subscription
one f = Subscription (PlainFilter (TopicFilter f)) (plainOptions AtMostOnce) :| []

-- | SUBSCRIBE properties with this Subscription Identifier.
withId :: Word32 -> SubscribeProperties
withId subId = noSubscribeProperties {S.propSubscriptionIdentifier = integralToSubscriptionIdentifier subId}

-- Message Expiry helpers ------------------------------------------------------

-- | A publish request on topic "t" with this request identifier, QoS and
-- Message Expiry Interval.
expiring :: Word -> QoS -> Maybe Word32 -> Input
expiring r qos interval =
  case publishN r qos 1 of
    Command (CmdPublish requestId message) ->
      Command
        ( CmdPublish
            requestId
            message {messageProperties = noPublishProperties {P.propMessageExpiryInterval = maybe NoMessageExpiryInterval MessageExpiryInterval interval}}
        )
    other -> other

-- | A message's Message Expiry Interval, if it has one.
expiryOf :: Message PublishProperties -> Maybe Word32
expiryOf = getMessageExpiryInterval . P.propMessageExpiryInterval . messageProperties

-- | The PUBLISHes sent, as (packet identifier, DUP, Message Expiry Interval).
sentExpiries :: [Output] -> [(Maybe PacketId, Bool, Maybe Word32)]
sentExpiries outputs =
  [ (publishPacketId p, publishDup p, expiryOf (publishMessage p))
  | Send (PublishPacket p) <- outputs
  ]

-- | The packet identifiers of the in-flight messages holding quota.
heldIds :: Engine -> [PacketId]
heldIds engine = [flightPacketId f | f <- toList (engineInFlight engine), flightHold f == Holding]

-- | The Message Expiry Intervals of the in-flight messages, as kept.
keptExpiries :: Engine -> [Maybe Word32]
keptExpiries engine =
  [ expiryOf message
  | flight <- toList (engineInFlight engine)
  , message <- publishing (flightStage flight)
  ]
  where
    publishing :: Stage -> [Message PublishProperties]
    publishing (Published AwaitingAck message _) = [message]
    publishing (Published AwaitingRec message _) = [message]
    publishing _ = []

-- | A persistent 5.0 session opened at 0 ms, the given publishes sent on it,
-- a transport failure, and the session resumed with Session Present 1 at the
-- given time in milliseconds.
resumedAfter :: [Input] -> Word64 -> [Timed]
resumedAfter publishes ms =
  at 0 ([connectClean50 0 False persistent, connAckPresent50 False noConnAckProperties, Tick] ++ publishes ++ [TransportFailed (userError "gone")])
    ++ at ms [Tick, connectClean50 9 False persistent, connAckPresent50 True noConnAckProperties]

-- 5.0 Message Expiry ----------------------------------------------------------

-- | With Receive Maximum 1, a publish with a Message Expiry Interval of 2
-- waits behind another; the 'Tick' 2.5 seconds later finds it expired: its
-- request fails with 'MessageExpired' (see 'expiryTickBlocked'). The PUBACK
-- that then frees the quota sends nothing, and no packet identifier is
-- taken (v5 §3.3.2.3.3).
expiryWaitingExpired :: Property
expiryWaitingExpired =
  once $
    let inputs =
          at 0 (connected50 (receiveMax 1) ++ [Tick, expiring 5 AtLeastOnce Nothing, expiring 6 AtLeastOnce (Just 2)])
            ++ at 2500 [Tick, Received (PubAckPacket (ack 1))]
        (steps, final) = runTimed MQTT50 inputs
        outputs = last steps
     in counterexample (show (drop 2 steps)) $
          property
            ( steps !! 5 == [Complete (RequestId 6) (LocalFailure MessageExpired)]
                && not (any isSend outputs)
                && null (inUse final)
                && null (engineWaitingPublishes final)
                && null (engineInFlight final)
            )

-- | The same with an interval of 10: the waiting publish goes out with 8
-- seconds left, whole seconds elapsed being 2 (v5 §3.3.2.3.3). The in-flight
-- message keeps the original 10.
expiryWaitingAlive :: Property
expiryWaitingAlive =
  once $
    let inputs =
          at 0 (connected50 (receiveMax 1) ++ [Tick, expiring 5 AtLeastOnce Nothing, expiring 6 AtLeastOnce (Just 10)])
            ++ at 2500 [Tick, Received (PubAckPacket (ack 1))]
        (steps, final) = runTimed MQTT50 inputs
        outputs = last steps
     in counterexample (show (drop 2 steps)) $
          property
            ( sentExpiries outputs == [(pid 1, False, Just 8)]
                && keptExpiries final == [Just 10]
            )

-- | A QoS 1 publish with an interval of 3 is sent, the connection fails, and
-- the session resumes 3 seconds later. The resend has expired: it is not
-- sent, its request fails with 'MessageExpired', and its in-flight entry
-- stays, with no request, so its packet identifier stays reserved, because
-- the server may hold the earlier PUBLISH under it (v5 [MQTT-2.2.1-3]). The
-- next publish takes identifier 2.
expiryResendExpired :: Property
expiryResendExpired =
  once $
    let inputs = resumedAfter [expiring 5 AtLeastOnce (Just 3)] 3000 ++ at 3000 [publishN 7 AtLeastOnce 1]
        (steps, _) = runTimed MQTT50 inputs
        resumed = steps !! 7
        afterResume = snd (runTimed MQTT50 (take 8 inputs))
     in counterexample (show (drop 3 steps)) $
          property
            ( Complete (RequestId 5) (LocalFailure MessageExpired) `elem` resumed
                && null (sentExpiries resumed)
                && map flightRequestId (toList (engineInFlight afterResume)) == [Nothing]
                && inUse afterResume == [PacketId 1]
                && sentPublishes (last steps) == [(pid 2, False)]
            )

-- | The identifier of a QoS 1 publish dropped on resume is freed by its
-- PUBACK alone. A PUBCOMP for it changes nothing: the identifier stays in
-- use and the next publish takes identifier 2. The PUBACK then frees it and
-- completes nothing, the request having failed at the resume.
droppedFreedByPubAck :: Property
droppedFreedByPubAck =
  once $
    let inputs =
          resumedAfter [expiring 5 AtLeastOnce (Just 3)] 3000
            ++ at 3000 [Received (PubCompPacket (ack 1)), publishN 7 AtLeastOnce 1, Received (PubAckPacket (ack 1))]
        (steps, final) = runTimed MQTT50 inputs
        afterPubComp = snd (runTimed MQTT50 (take 9 inputs))
     in counterexample (show (drop 3 steps)) $
          property
            ( inUse afterPubComp == [PacketId 1]
                && sentPublishes (steps !! 9) == [(pid 2, False)]
                && null (last steps)
                && inUse final == [PacketId 2]
            )

-- | A QoS 2 publish with an interval of 3 and a QoS 1 one with 10 are sent,
-- and the session resumes 5 seconds later. The QoS 2 PUBLISH was sent, so
-- it never expires ([MQTT-4.3.3-7]): it is resent with DUP=1 and 1 second
-- left, the least the engine sends. The QoS 1 one is resent with 5 left.
expiryQoS2Resend :: Property
expiryQoS2Resend =
  once $
    let inputs =
          resumedAfter [expiring 5 ExactlyOnce (Just 3), expiring 6 AtLeastOnce (Just 10)] 5000
        (steps, final) = runTimed MQTT50 inputs
        resumed = last steps
     in counterexample (show (drop 3 steps)) $
          property
            ( sentExpiries resumed == [(pid 1, True, Just 1), (pid 2, True, Just 5)]
                && null [() | Complete _ (LocalFailure _) <- resumed]
                && keptExpiries final == [Just 3, Just 10]
            )

-- | Every step has a time, so a request is timed from its own step, with or
-- without a 'Tick' before it (plan Step 5). A publish with an interval of 1
-- that waited no time goes out with 1. One still waiting at a 'Tick' 10
-- seconds later expires there, and is not sent.
expiryFromRequest :: Property
expiryFromRequest =
  once $
    let base = connected50 (receiveMax 1) ++ [expiring 5 AtLeastOnce Nothing, expiring 6 AtLeastOnce (Just 1)]
        noTick = lastOutputs50 (base ++ [Received (PubAckPacket (ack 1))])
        (lateSteps, _) = runTimed MQTT50 (at 0 base ++ at 10000 [Tick, Received (PubAckPacket (ack 1))])
        expired = [r | Complete r (LocalFailure MessageExpired) <- lateSteps !! length base]
     in counterexample (show (noTick, drop (length base) lateSteps)) $
          property
            ( sentExpiries noTick == [(pid 1, False, Just 1)]
                && expired == [RequestId 6]
                && null (sentExpiries (last lateSteps))
            )

-- | A request stepped between two ticks is timed from its own step. A
-- publish with an interval of 2, requested at 1.5 seconds and blocked by the
-- quota, is still waiting at the 'Tick' at 3 seconds and expires at the one
-- at 3.5 seconds. Timed from a tick at 0 it would expire at 3 seconds.
expiryBetweenTicks :: Property
expiryBetweenTicks =
  once $
    let inputs =
          at 0 (connected50 (receiveMax 1) ++ [Tick, expiring 5 AtLeastOnce Nothing])
            ++ at 1500 [expiring 6 AtLeastOnce (Just 2)]
            ++ [tickAt 3000, tickAt 3500]
        (steps, _) = runTimed MQTT50 inputs
        expired = [[r | Complete r (LocalFailure MessageExpired) <- outputs] | outputs <- drop (length inputs - 2) steps]
     in expired === [[], [RequestId 6]]

-- | A message with no Message Expiry Interval never expires and is sent
-- with none, however long it waited (v5 §3.3.2.3.3, "If absent, the
-- Application Message does not expire").
expiryAbsent :: Property
expiryAbsent =
  once $
    let outputs =
          lastTimed50
            ( at 0 (connected50 (receiveMax 1) ++ [Tick, expiring 5 AtLeastOnce Nothing, expiring 6 AtLeastOnce Nothing])
                ++ at 100000 [Tick, Received (PubAckPacket (ack 1))]
            )
     in counterexample (show outputs) (sentExpiries outputs === [(pid 1, False, Nothing)])

-- | QoS 0 is written when requested, so no time has elapsed: an interval of
-- 5 goes out as 5. By the same rule an interval of 0 has expired at once:
-- 'MessageExpired', nothing sent.
expiryQoS0 :: Property
expiryQoS0 =
  once $
    let five = lastTimed50 (at 0 (connected50 noConnAckProperties) ++ at 7000 [Tick, expiring 5 AtMostOnce (Just 5)])
        zero = lastTimed50 (at 0 (connected50 noConnAckProperties) ++ at 7000 [Tick, expiring 5 AtMostOnce (Just 0)])
     in counterexample (show (five, zero)) $
          property
            ( sentExpiries five == [(Nothing, False, Just 5)]
                && zero == [Complete (RequestId 5) (LocalFailure MessageExpired)]
            )

-- 5.0 redirection -------------------------------------------------------------

-- | A server DISCONNECT with 0x9C (Use another server) or 0x9D (Server
-- moved) and a Server Reference closes with 'ClosedByServer' carrying the
-- whole DISCONNECT, properties included, and sends nothing back (v5 §4.11,
-- §3.14.2.2.5; [MQTT-3.14.4-1]). Nothing follows the reference: the engine
-- is 'Idle' and sends no CONNECT.
redirectDisconnect :: Word8 -> Property
redirectDisconnect code =
  once $
    let disconnect =
          Disconnect
            { disconnectReason = ReasonCode code
            , disconnectProperties = noDisconnectProperties {D.propServerReference = "other:1883"}
            }
        (steps, final) = runVersion MQTT50 (connected50 noConnAckProperties ++ [Received (DisconnectPacket disconnect)])
        outputs = last steps
     in counterexample (show outputs) $
          property
            ( not (any isSend outputs)
                && [d | Close (ClosedByServer d) <- outputs] == [disconnect]
                && engineConnState final == Idle
            )

-- | A CONNACK with 0x9C and a Server Reference is a refusal: the CONNECT
-- request fails, the connection closes with 'ClosedRefused' carrying the
-- CONNACK, and nothing is sent or followed (v5 §4.11,
-- §3.2.2.3.16; [MQTT-3.2.2-7]).
redirectConnAck :: Property
redirectConnAck =
  once $
    let refusal =
          ConnAck
            { connAckSessionPresent = False
            , connAckResult = ConnAckV50 (ReasonCode 0x9C)
            , connAckProperties = noConnAckProperties {CA.propServerReference = "a:1883 b:1883"}
            }
        (steps, final) = runVersion MQTT50 [connect50 0 noConnectProperties, Received (ConnAckPacket refusal)]
        outputs = last steps
     in counterexample (show outputs) $
          property
            ( outputs == [Complete (RequestId 0) (LocalFailure NotConnected), Close (ClosedRefused refusal)]
                && engineConnState final == Idle
            )

-- | With Receive Maximum 1, a publish with a Message Expiry Interval of 2
-- waits behind another. The 'Tick' at 1.5 seconds leaves it; the 'Tick' at
-- 2.5 seconds fails it with 'MessageExpired' and drops it from the queue,
-- before the quota reopens, so the PUBACK that frees the quota sends nothing
-- (v5 §3.3.2.3.3). A waiting publish with no interval stays.
expiryTickBlocked :: Property
expiryTickBlocked =
  once $
    let base =
          at 0 (connected50 (receiveMax 1) ++ [Tick, expiring 5 AtLeastOnce Nothing, expiring 6 AtLeastOnce (Just 2), expiring 7 AtLeastOnce Nothing])
            ++ [tickAt 1500, tickAt 2500]
        (steps, final) = runTimed MQTT50 base
        early = steps !! 6
        expired = last steps
        afterAck = lastTimed50 (base ++ at 2500 [Received (PubAckPacket (ack 1))])
     in counterexample (show (drop 2 steps, afterAck)) $
          property
            ( null early
                && expired == [Complete (RequestId 6) (LocalFailure MessageExpired)]
                && length (engineWaitingPublishes final) == 1
                && sentExpiries afterAck == [(pid 1, False, Nothing)]
            )

-- AUTH helpers ----------------------------------------------------------------

-- | CONNECT properties with this Authentication Method.
withMethod :: Text -> ConnectProperties
withMethod m = noConnectProperties {C.propAuthenticationMethod = m}

-- | CONNACK properties with this Authentication Method.
connAckWithMethod :: Text -> ConnAckProperties
connAckWithMethod m = noConnAckProperties {CA.propAuthenticationMethod = m}

-- | An AUTH with this reason code, Authentication Method and Authentication
-- Data.
authOf :: Word8 -> Maybe Text -> ByteString.ByteString -> Auth
authOf code m bytes =
  Auth
    { authReason = ReasonCode code
    , authProperties = noAuthProperties {A.propAuthenticationMethod = fromMaybe "" m, A.propAuthenticationData = bytes}
    }

-- | A server AUTH.
serverAuth :: Word8 -> Maybe Text -> ByteString.ByteString -> Input
serverAuth code m bytes = Received (AuthPacket (authOf code m bytes))

-- | A 5.0 CONNECT with Authentication Method "M", CONNACK pending.
connectingAuth :: [Input]
connectingAuth = [connect50 0 (withMethod "M")]

-- | A 5.0 connection whose CONNECT and CONNACK carried method "M".
connectedAuth :: [Input]
connectedAuth = connectingAuth ++ [connAck50 0x00 (connAckWithMethod "M")]

-- | A re-authentication request.
reauth :: Word -> Auth -> Input
reauth r auth = Command (CmdReauthenticate (RequestId (fromIntegral r)) auth)

-- | The AUTH packets sent.
sentAuths :: [Output] -> [Auth]
sentAuths outputs = [a | Send (AuthPacket a) <- outputs]

-- | The outputs close as a Protocol Error, 0x82, and send nothing.
silentProtocolError :: [Output] -> Bool
silentProtocolError outputs =
  not (any isSend outputs)
    && [c | Close (ClosedProtocolError c _) <- outputs] == [ReasonProtocolError]

-- 5.0 AUTH before CONNACK -----------------------------------------------------

-- | The SCRAM-style exchange of v5 §4.12: the server's AUTH 0x18 with the
-- CONNECT's method asks the runtime to run the handler and sends nothing
-- ([MQTT-4.12.0-2]); the answer goes out as AUTH 0x18 with the same method
-- whatever reason the handler put in it ([MQTT-4.12.0-3], [MQTT-4.12.0-5]);
-- the CONNACK with the method connects and ends the exchange.
authHappy :: Property
authHappy =
  once $
    let challenge = authOf 0x18 (Just "M") "server-first"
        inputs =
          connectingAuth
            ++ [ Received (AuthPacket challenge)
               , AuthAnswer (authOf 0x00 (Just "M") "client-final")
               , connAck50 0x00 (connAckWithMethod "M")
               ]
        (steps, final) = runVersion MQTT50 inputs
        started = snd (runVersion MQTT50 connectingAuth)
     in counterexample (show steps) $
          property
            ( engineAuthExchange started == Exchange ConnectAuth ServerTurn
                && steps !! 1 == [AuthChallenge challenge]
                && steps !! 2 == [Send (AuthPacket (authOf 0x18 (Just "M") "client-final"))]
                && [() | Complete (RequestId 0) (ConnectResult _) <- steps !! 3] == [()]
                && not (any isSend (steps !! 3))
                && engineConnState final == Connected
                && engineAuthExchange final == NoExchange
            )

-- | With no Authentication Method in the CONNECT, the server must not send
-- AUTH ([MQTT-4.12.0-6]): before CONNACK it closes as a Protocol Error with
-- nothing sent; after CONNACK DISCONNECT 0x82 goes first.
authNoMethod :: Property
authNoMethod =
  once $
    let connecting = lastOutputs50 [connect50 0 noConnectProperties, serverAuth 0x18 (Just "M") "x"]
        open = lastOutputs50 (connected50 noConnAckProperties ++ [serverAuth 0x18 (Just "M") "x"])
     in counterexample (show (connecting, open)) $
          property
            ( silentProtocolError connecting
                && disconnectThenClose ReasonProtocolError open
            )

-- | A server AUTH whose method differs from the CONNECT's, or is absent, is a
-- Protocol Error ([MQTT-4.12.0-5]).
authMismatch :: Property
authMismatch =
  once $
    let other = lastOutputs50 (connectingAuth ++ [serverAuth 0x18 (Just "N") "x"])
        none = lastOutputs50 (connectingAuth ++ [serverAuth 0x18 Nothing "x"])
     in counterexample (show (other, none)) $
          property (silentProtocolError other && silentProtocolError none)

-- | Before CONNACK the server's AUTH must carry 0x18 ([MQTT-4.12.0-2]);
-- success comes as CONNACK, so AUTH 0x00 is a Protocol Error.
authSuccessBeforeConnAck :: Property
authSuccessBeforeConnAck =
  once $
    let outputs = lastOutputs50 (connectingAuth ++ [serverAuth 0x00 (Just "M") "x"])
     in counterexample (show outputs) (property (silentProtocolError outputs))

-- | A successful CONNACK must carry the CONNECT's Authentication Method
-- ([MQTT-4.12.0-5]). Without it, the CONNECT request fails and the
-- client sends DISCONNECT 0x82 and closes. With another method the same. A
-- refusal is not checked.
connAckNoMethod :: Property
connAckNoMethod =
  once $
    let missing = lastOutputs50 (connectingAuth ++ [connAck50 0x00 noConnAckProperties])
        other = lastOutputs50 (connectingAuth ++ [connAck50 0x00 (connAckWithMethod "N")])
        refused = lastOutputs50 (connectingAuth ++ [connAck50 0x87 noConnAckProperties])
     in counterexample (show (missing, other, refused)) $
          property
            ( disconnectThenClose ReasonProtocolError missing
                && disconnectThenClose ReasonProtocolError other
                && [() | Complete (RequestId 0) (LocalFailure NotConnected) <- missing] == [()]
                && [() | Close (ClosedRefused _) <- refused] == [()]
            )

-- | A CONNECT without an Authentication Method: an accepted CONNACK that
-- carries one is a Protocol Error (v5 §4.12, [MQTT-4.12.0-6]). The CONNECT
-- request fails and the client sends DISCONNECT 0x82 and closes.
connAckUnexpectedMethod :: Property
connAckUnexpectedMethod =
  once $
    let outputs = lastOutputs50 [connect50 0 noConnectProperties, connAck50 0x00 (connAckWithMethod "N")]
     in counterexample (show outputs) $
          property
            ( disconnectThenClose ReasonProtocolError outputs
                && [() | Complete (RequestId 0) (LocalFailure NotConnected) <- outputs] == [()]
            )

-- | The handler's answer goes out with the CONNECT's method, whatever method
-- the handler gave it, or none ([MQTT-4.12.0-5]).
answerMethod :: Property
answerMethod =
  once $
    let challenged = connectingAuth ++ [serverAuth 0x18 (Just "M") "s"]
        other = lastOutputs50 (challenged ++ [AuthAnswer (authOf 0x18 (Just "N") "c")])
        none = lastOutputs50 (challenged ++ [AuthAnswer (authOf 0x18 Nothing "c")])
        sent = [Send (AuthPacket (authOf 0x18 (Just "M") "c"))]
     in (other, none) === (sent, sent)

-- | The handler failed before CONNACK: the connection closes with
-- 'ClosedAuthFailed' and its text, and the CONNECT request fails. The client
-- MAY send DISCONNECT ([MQTT-4.12.0-4]); before CONNACK it sends nothing.
authFailedConnecting :: Property
authFailedConnecting =
  once $
    let (steps, final) =
          runVersion MQTT50 (connectingAuth ++ [serverAuth 0x18 (Just "M") "s", AuthFailed "boom"])
        outputs = last steps
     in counterexample (show outputs) $
          property
            ( outputs == [Complete (RequestId 0) (LocalFailure NotConnected), Close (ClosedAuthFailed "boom")]
                && engineConnState final == Idle
            )

-- | 'AuthAnswer' and 'AuthFailed' with no challenge pending change nothing
-- and output nothing: on a connection with no exchange, and during the
-- exchange before the server has challenged.
authAnswerIgnored :: Property
authAnswerIgnored =
  once $
    let check inputs extra =
          let before = snd (runVersion MQTT50 inputs)
              (steps, after) = runVersion MQTT50 (inputs ++ [extra])
           in null (last steps) && after == before
        answer = AuthAnswer (authOf 0x18 (Just "M") "c")
     in property
          ( check connectedAuth answer
              && check connectedAuth (AuthFailed "late")
              && check connectingAuth answer
              && check (connected50 noConnAckProperties) (AuthFailed "late")
              && check [] answer
          )

-- | CONNACK arrives while the handler is still answering: the connection is
-- accepted and the late answer is ignored, nothing sent.
authAnswerAfterConnAck :: Property
authAnswerAfterConnAck =
  once $
    let (steps, final) =
          runVersion
            MQTT50
            ( connectingAuth
                ++ [ serverAuth 0x18 (Just "M") "s"
                   , connAck50 0x00 (connAckWithMethod "M")
                   , AuthAnswer (authOf 0x18 (Just "M") "c")
                   ]
            )
     in counterexample (show steps) $
          property (null (last steps) && engineConnState final == Connected)

-- 5.0 re-authentication -------------------------------------------------------

-- | With no Authentication Method in the CONNECT the client must not send
-- AUTH ([MQTT-4.12.0-7]): the request fails with 'NotAuthenticated'.
reauthNotAuthenticated :: Property
reauthNotAuthenticated =
  once $
    let outputs = lastOutputs50 (connected50 noConnAckProperties ++ [reauth 7 (authOf 0x19 (Just "M") "d")])
     in outputs === [Complete (RequestId 7) (LocalFailure NotAuthenticated)]

-- | 3.1.1 has no AUTH: a re-authentication always fails with
-- 'NotAuthenticated'.
reauth311 :: Property
reauth311 =
  once $
    lastOutputs (connected ++ [reauth 7 (authOf 0x19 (Just "M") "d")])
      === [Complete (RequestId 7) (LocalFailure NotAuthenticated)]

-- | Before CONNACK, or with no connection, the request fails with
-- 'NotConnected'.
reauthNotConnected :: Property
reauthNotConnected =
  once $
    let request = reauth 7 (authOf 0x19 (Just "M") "d")
        failed = [Complete (RequestId 7) (LocalFailure NotConnected)]
     in property
          ( lastOutputs50 (connectingAuth ++ [request]) == failed
              && lastOutputs50 [request] == failed
          )

-- | The whole re-authentication (v5 §4.12.1): AUTH 0x19 with the CONNECT's
-- method, which replaces the caller's ([MQTT-4.12.1-1]), and the caller's
-- data; the server's 0x18 asks the handler; the answer goes out as 0x18; the
-- server's 0x00 completes the request with 'Reauthenticated' and ends the
-- exchange.
reauthHappy :: Property
reauthHappy =
  once $
    let challenge = authOf 0x18 (Just "M") "s"
        final0 = authOf 0x00 (Just "M") "done"
        inputs =
          connectedAuth
            ++ [ reauth 7 (authOf 0x00 (Just "other") "first")
               , Received (AuthPacket challenge)
               , AuthAnswer (authOf 0x00 (Just "M") "second")
               , Received (AuthPacket final0)
               ]
        (steps, final) = runVersion MQTT50 inputs
        started = snd (runVersion MQTT50 (take 3 inputs))
     in counterexample (show (drop 2 steps)) $
          property
            ( steps !! 2 == [Send (AuthPacket (authOf 0x19 (Just "M") "first"))]
                && engineAuthExchange started == Exchange (Reauth (RequestId 7)) ServerTurn
                && steps !! 3 == [AuthChallenge challenge]
                && steps !! 4 == [Send (AuthPacket (authOf 0x18 (Just "M") "second"))]
                && steps !! 5 == [Complete (RequestId 7) (Reauthenticated final0)]
                && engineAuthExchange final == NoExchange
                && engineConnState final == Connected
            )

-- | A second request while an exchange runs fails with 'AuthInProgress' and
-- sends nothing; the first goes on.
reauthInProgress :: Property
reauthInProgress =
  once $
    let (steps, final) =
          runVersion
            MQTT50
            (connectedAuth ++ [reauth 7 (authOf 0x19 Nothing "a"), reauth 8 (authOf 0x19 Nothing "b")])
     in counterexample (show (last steps)) $
          property
            ( last steps == [Complete (RequestId 8) (LocalFailure AuthInProgress)]
                && engineAuthExchange final == Exchange (Reauth (RequestId 7)) ServerTurn
            )

-- | Other packets flow during the exchange, in both directions (v5 §4.12.1):
-- a server PUBLISH is delivered and a QoS 1 publish goes out, while the
-- handler is still answering.
reauthPacketsFlow :: Property
reauthPacketsFlow =
  once $
    let inputs =
          connectedAuth
            ++ [ reauth 7 (authOf 0x19 Nothing "a")
               , serverAuth 0x18 (Just "M") "s"
               , qos1Publish 3
               , publishN 9 AtLeastOnce 1
               , AuthAnswer (authOf 0x18 (Just "M") "c")
               , serverAuth 0x00 (Just "M") "ok"
               ]
        (steps, final) = runVersion MQTT50 inputs
     in counterexample (show (drop 2 steps)) $
          property
            ( [() | Deliver (Just (PacketId 3)) _ <- steps !! 4] == [()]
                && sentPublishes (steps !! 5) == [(pid 1, False)]
                && length (sentAuths (steps !! 6)) == 1
                && [() | Complete (RequestId 7) (Reauthenticated _) <- steps !! 7] == [()]
                && engineConnState final == Connected
            )

-- | The handler failed during a re-authentication: DISCONNECT 0x80,
-- Unspecified error (v5 Table 3-10; 0x87 is sent by the Server only), goes out, then the request fails with 'NotConnected' and the
-- connection closes with 'ClosedAuthFailed' ([MQTT-4.12.1-2]).
reauthFailed :: Property
reauthFailed =
  once $
    let outputs =
          lastOutputs50
            (connectedAuth ++ [reauth 7 (authOf 0x19 Nothing "a"), serverAuth 0x18 (Just "M") "s", AuthFailed "nope"])
     in outputs
          === [ Send (DisconnectPacket Disconnect {disconnectReason = ReasonCode 0x80, disconnectProperties = noDisconnectProperties})
              , Complete (RequestId 7) (LocalFailure NotConnected)
              , Close (ClosedAuthFailed "nope")
              ]

-- | A server AUTH that does not fit the re-authentication fails it: 0x19,
-- which only a client sends, another method, and a second 0x18 before the
-- handler has answered. Each sends DISCONNECT 0x82 and closes, and the
-- request fails with 'NotConnected' ([MQTT-4.12.1-2]).
reauthBadAuth :: Property
reauthBadAuth =
  once $
    let running = connectedAuth ++ [reauth 7 (authOf 0x19 Nothing "a")]
        bad extra =
          let outputs = lastOutputs50 (running ++ extra)
           in disconnectThenClose ReasonProtocolError outputs
                && Complete (RequestId 7) (LocalFailure NotConnected) `elem` outputs
     in property
          ( bad [serverAuth 0x19 (Just "M") "x"]
              && bad [serverAuth 0x18 (Just "N") "x"]
              && bad [serverAuth 0x18 (Just "M") "x", serverAuth 0x18 (Just "M") "y"]
          )

-- | After CONNACK, a server AUTH with no exchange running is a Protocol
-- Error: AUTH belongs only to the exchange before CONNACK and to a
-- re-authentication (v5 §4.12, §4.12.1).
authNoExchange :: Property
authNoExchange =
  once $
    let outputs = lastOutputs50 (connectedAuth ++ [serverAuth 0x18 (Just "M") "x"])
        done = lastOutputs50 (connectedAuth ++ [serverAuth 0x00 (Just "M") "x"])
     in counterexample (show (outputs, done)) $
          property
            ( disconnectThenClose ReasonProtocolError outputs
                && disconnectThenClose ReasonProtocolError done
            )

-- | A server DISCONNECT during the exchange closes as usual, with no
-- DISCONNECT back, and the request fails with 'NotConnected'.
reauthServerDisconnect :: Property
reauthServerDisconnect =
  once $
    let disconnect = Disconnect {disconnectReason = ReasonCode 0x87, disconnectProperties = noDisconnectProperties}
        outputs =
          lastOutputs50
            (connectedAuth ++ [reauth 7 (authOf 0x19 Nothing "a"), Received (DisconnectPacket disconnect)])
     in outputs
          === [ Complete (RequestId 7) (LocalFailure NotConnected)
              , Close (ClosedByServer disconnect)
              ]

-- Conformance review ----------------------------------------------------------

-- | A subscribe request for one plain filter, request identifier 7.
plainSubscribe :: Text -> Input
plainSubscribe f = subscribeWith (Subscription (PlainFilter (TopicFilter f)) (plainOptions AtMostOnce) :| []) noSubscribeProperties

-- | An unsubscribe request for one plain filter, request identifier 8.
plainUnsubscribe :: Text -> Input
plainUnsubscribe f = Command (CmdUnsubscribe (RequestId 8) (PlainFilter (TopicFilter f) :| []) noUnsubscribeProperties)

-- | On 5.0 the server reads a filter starting with @$share/@ as a shared
-- subscription (v5 §4.8.2, [MQTT-4.8.2-1]), so a 'PlainFilter' with that
-- prefix would bypass the shared rules. SUBSCRIBE and UNSUBSCRIBE with one
-- fail with 'SharePrefixInPlainFilter' and send nothing.
plainShareRefused :: Property
plainShareRefused =
  once $
    let refusal r = [Complete (RequestId r) (LocalFailure (InvalidRequest (SharePrefixInPlainFilter "$share/g/a")))]
        subscribed = lastOutputs50 (connected50 noConnAckProperties ++ [plainSubscribe "$share/g/a"])
        unsubscribed = lastOutputs50 (connected50 noConnAckProperties ++ [plainUnsubscribe "$share/g/a"])
     in counterexample (show (subscribed, unsubscribed)) $
          property (subscribed == refusal 7 && unsubscribed == refusal 8)

-- | MQTT 3.1.1 has no shared subscriptions, so @$share/g/a@ is an ordinary
-- filter there and SUBSCRIBE and UNSUBSCRIBE go out.
plainShare311 :: Property
plainShare311 =
  once $
    let subscribed = lastOutputs (connected ++ [plainSubscribe "$share/g/a"])
        unsubscribed = lastOutputs (connected ++ [plainUnsubscribe "$share/g/a"])
     in counterexample (show (subscribed, unsubscribed)) $
          property
            ( length (sentSubscribes subscribed) == 1
                && length [() | Send (UnsubscribePacket _) <- unsubscribed] == 1
            )

-- | CONNACK 0x00, Success, is the only Connect Reason Code that accepts the
-- connection (v5 §3.2.2.2, Table 3-1).
connAckSuccess :: Property
connAckSuccess =
  once $
    let (steps, engine) = runVersion MQTT50 [connect50 0 noConnectProperties, connAck50 0x00 noConnAckProperties]
     in counterexample (show steps) $
          property (engineConnState engine == Connected && not (any isSend (last steps)))

-- | CONNACK 0x18 is not a Connect Reason Code (v5 Table 3-1; the server must
-- use one, [MQTT-3.2.2-8]). It neither accepts nor refuses: it is a Protocol
-- Error, and since the CONNACK has arrived, DISCONNECT 0x82 goes out before
-- the close. The CONNECT request fails.
connAckReserved :: Property
connAckReserved =
  once $
    let inputs = [connect50 0 noConnectProperties, connAck50 0x18 noConnAckProperties]
        (steps, engine) = runVersion MQTT50 inputs
        outputs = last steps
     in counterexample (show outputs) $
          property
            ( disconnectThenClose ReasonProtocolError outputs
                && engineConnState engine == Idle
                && length [() | Complete (RequestId 0) (LocalFailure NotConnected) <- outputs] == 1
            )

-- | CONNACK 0x85 refuses the connection: it closes with 'ClosedRefused' and
-- nothing is sent (v5 [MQTT-3.2.2-7]).
connAckRefusal :: Property
connAckRefusal =
  once $
    let outputs = lastOutputs50 [connect50 0 noConnectProperties, connAck50 0x85 noConnAckProperties]
     in counterexample (show outputs) $
          property
            ( not (any isSend outputs)
                && length [() | Close (ClosedRefused _) <- outputs] == 1
            )

-- | The outputs of the last step on a 5.0 engine run with the given
-- configuration.
lastOutputsWith :: Config -> [Input] -> [Output]
lastOutputsWith config inputs =
  case snd (mapAccumL (flip (step config (MonoTime 0))) defaultEngine {engineVersion = MQTT50} inputs) of
    [] -> []
    steps -> last steps

-- | An inbound QoS 0 PUBLISH with Payload Format Indicator 1 and this payload.
utf8Publish :: ByteString.ByteString -> Input
utf8Publish payload =
  Received
    ( PublishPacket
        Publish
          { publishDup = False
          , publishPacketId = Nothing
          , publishMessage =
              Message
                { messageTopic = TopicName "t"
                , messagePayload = Payload payload
                , messageQoS = AtMostOnce
                , messageRetain = False
                , messageProperties = noPublishProperties {P.propPayloadFormatIndicator = True}
                }
          }
    )

-- | With 'configCheckPayloadFormat' on, a PUBLISH with Payload Format
-- Indicator 1 whose payload is not UTF-8 is not delivered: DISCONNECT 0x99,
-- then the close (v5 §3.3.2.3.2, a MAY for the receiver). A UTF-8 payload is
-- delivered.
payloadFormatChecked :: Property
payloadFormatChecked =
  once $
    let config = testConfig {configCheckPayloadFormat = True}
        bad = lastOutputsWith config (connected50 noConnAckProperties ++ [utf8Publish (ByteString.pack [0x61, 0xFF])])
        good = lastOutputsWith config (connected50 noConnAckProperties ++ [utf8Publish "caf\195\169"])
     in counterexample (show (bad, good)) $
          property
            ( disconnectThenClose ReasonPayloadFormatInvalid bad
                && null (delivered bad)
                && length (delivered good) == 1
            )

-- | With 'configCheckPayloadFormat' off, the default, the same PUBLISH is
-- delivered unchecked.
payloadFormatUnchecked :: Property
payloadFormatUnchecked =
  once $
    let config = testConfig {configCheckPayloadFormat = False}
        outputs = lastOutputsWith config (connected50 noConnAckProperties ++ [utf8Publish (ByteString.pack [0x61, 0xFF])])
     in counterexample (show outputs) $
          property (not (any isSend outputs) && length (delivered outputs) == 1)

-- | Keep Alive 1 and a server that never answers PINGREQ: PINGREQs keep
-- going out, no two packets more than the Keep Alive apart (v3
-- [MQTT-3.1.2-23]; v5 §3.1.2.10), until the ping timeout, counted from the
-- first unanswered PINGREQ, closes the connection with nothing more sent.
pingRepeatsUntilTimeout :: Property
pingRepeatsUntilTimeout =
  once $
    let inputs = at 0 [connect50 1 noConnectProperties, connAck50 0x00 noConnAckProperties] ++ ticksTo 6000
        (steps, _) = runTimed MQTT50 inputs
        pings = pingTimes inputs steps
        closes = pingTimeouts inputs steps
        second = 1000000000
        timeout = tdMag (configPingTimeout testConfig)
        lead = tdMag (configPingLead testConfig)
        gaps = zipWith (-) (drop 1 pings) pings
     in counterexample (show (pings, closes)) $
          case (pings, closes) of
            (firstPing : _, [closed]) ->
              property
                ( length pings >= 3
                    && firstPing <= second
                    && all (<= second) gaps
                    && closed - firstPing >= timeout
                    && closed - firstPing < timeout + lead
                    && all (< closed) pings
                )
            _ -> property False

-- | The ticks of 'ticksTo', each second one followed by these inputs: one
-- group every 500 ms.
ticksWith :: Word64 -> [Input] -> [Timed]
ticksWith end extra =
  concat (zipWith (\n tick -> if even n then tick : map (Timed (timedAt tick)) extra else [tick]) [0 :: Int ..] (ticksTo end))

-- | The times of the 'Tick' steps that close with a ping timeout.
pingTimeouts :: [Timed] -> [[Output]] -> [Word64]
pingTimeouts inputs steps = [t | (Timed (MonoTime t) Tick, outputs) <- zip inputs steps, Close ClosedPingTimeout <- outputs]

-- | Keep Alive 1, a QoS 0 publish every 500 ms and a server that sends
-- nothing after CONNACK. The publishes keep the time since the last packet
-- sent below the Keep Alive, so no PINGREQ is due for the server's sake; one
-- goes out because nothing was received for the interval, and with no
-- PINGRESP the ping timeout closes the connection.
pingSilentServer :: Property
pingSilentServer =
  once $
    let inputs =
          at 0 [connect50 1 noConnectProperties, connAck50 0x00 noConnAckProperties]
            ++ ticksWith 6000 [publishN 5 AtMostOnce 1]
        (steps, _) = runTimed MQTT50 inputs
        pings = pingTimes inputs steps
        closes = pingTimeouts inputs steps
        timeout = tdMag (configPingTimeout testConfig)
        lead = tdMag (configPingLead testConfig)
     in counterexample (show (pings, closes)) $
          case (pings, closes) of
            ([ping], [closed]) ->
              property (ping <= 1000000000 && closed - ping >= timeout && closed - ping < timeout + lead)
            _ -> property False

-- | The same with a QoS 0 PUBLISH from the server every 500 ms too: packets
-- go both ways within the interval, so no PINGREQ is sent and the connection
-- stays open.
noPingBothWays :: Property
noPingBothWays =
  once $
    let inbound =
          Received
            ( PublishPacket
                Publish
                  { publishDup = False
                  , publishPacketId = Nothing
                  , publishMessage =
                      Message
                        { messageTopic = TopicName "t"
                        , messagePayload = Payload "x"
                        , messageQoS = AtMostOnce
                        , messageRetain = False
                        , messageProperties = noPublishProperties
                        }
                  }
            )
        inputs =
          at 0 [connect50 1 noConnectProperties, connAck50 0x00 noConnAckProperties]
            ++ ticksWith 6000 [publishN 5 AtMostOnce 1, inbound]
        (steps, final) = runTimed MQTT50 inputs
     in counterexample (show (pingTimes inputs steps)) $
          property (null (pingTimes inputs steps) && engineConnState final == Connected)

-- | Keep Alive 1 and no PINGRESP, as in 'pingRepeatsUntilTimeout', but the
-- runtime says it stopped reading: the PINGREQs keep going out, and eight
-- seconds pass with no ping timeout, since a PINGRESP could not have been
-- read. Once the runtime reads again the timeout is counted from that point.
pausedNoPingTimeout :: Property
pausedNoPingTimeout =
  once $
    let paused = at 0 [connect50 1 noConnectProperties, connAck50 0x00 noConnAckProperties, Tick, ReadPaused] ++ drop 1 (ticksTo 8000)
        later = [tickAt t | t <- [8100, 8350 .. 12000]]
        inputs = paused ++ at 7850 [ReadResumed] ++ later
        (pausedSteps, stillPaused) = runTimed MQTT50 paused
        (steps, _) = runTimed MQTT50 inputs
        resumedAt = 7850000000
        timeout = tdMag (configPingTimeout testConfig)
        lead = tdMag (configPingLead testConfig)
     in counterexample (show (pingTimes inputs steps, pingTimeouts inputs steps)) $
          case pingTimeouts inputs steps of
            [closed] ->
              property
                ( length (pingTimes paused pausedSteps) >= 7
                    && engineConnState stillPaused == Connected
                    && closed - resumedAt >= timeout
                    && closed - resumedAt < timeout + lead
                )
            _ -> property False

-- | After the same pause, a PINGRESP read once the runtime reads again ends
-- that wait. The server then stays silent, so a later PINGREQ times out: the
-- close comes later than it would counted from the resume.
resumedPingResp :: Property
resumedPingResp =
  once $
    let inputs =
          at 0 [connect50 1 noConnectProperties, connAck50 0x00 noConnAckProperties, Tick, ReadPaused]
            ++ drop 1 (ticksTo 8000)
            ++ at 7850 [ReadResumed, Received PingRespPacket]
            ++ [tickAt t | t <- [8100, 8350 .. 13000]]
        (steps, _) = runTimed MQTT50 inputs
        resumedAt = 7850000000
     in counterexample (show (pingTimes inputs steps, pingTimeouts inputs steps)) $
          case pingTimeouts inputs steps of
            [closed] -> property (closed - resumedAt >= tdMag (configPingTimeout testConfig) + tdMag (configPingLead testConfig))
            _ -> property False

-- | On 5.0 the client sends only the DISCONNECT reason codes it may use (v5
-- [MQTT-3.14.2-1]). 0x87 belongs to the server: it is refused with nothing
-- sent and the connection still open. 0x04 is one the client may send, and
-- so is 0x9B, which v5 §3.3.4 has a client use.
disconnectReasonCheck :: Property
disconnectReasonCheck =
  once $
    let request code =
          Command (CmdDisconnect (RequestId 9) Disconnect {disconnectReason = ReasonCode code, disconnectProperties = noDisconnectProperties})
        (refusedSteps, refusedEngine) = runVersion MQTT50 (connected50 noConnAckProperties ++ [request 0x87])
        allowed code = lastOutputs50 (connected50 noConnAckProperties ++ [request code])
     in counterexample (show (last refusedSteps, allowed 0x04, allowed 0x9B)) $
          property
            ( last refusedSteps == [Complete (RequestId 9) (LocalFailure (InvalidDisconnectReason (ReasonCode 0x87)))]
                && engineConnState refusedEngine == Connected
                && sentDisconnects (allowed 0x04) == [ReasonCode 0x04]
                && sentDisconnects (allowed 0x9B) == [ReasonCode 0x9B]
            )

-- | A DISCONNECT request is checked against the server's Maximum Packet Size
-- like any other packet ([MQTT-3.2.2-15]): one above it fails with
-- 'PacketTooLarge', nothing is sent and the connection stays open. One that
-- fits goes out and the connection closes.
disconnectTooLarge :: Property
disconnectTooLarge =
  once $
    let limits = noConnAckProperties {CA.propMaximumPacketSize = PacketSize 10}
        before = snd (runVersion MQTT50 (connected50 limits))
        request d = Command (CmdDisconnect (RequestId 9) d)
        large = Disconnect {disconnectReason = ReasonCode 0x00, disconnectProperties = noDisconnectProperties {D.propReasonString = Just "far too long"}}
        small = Disconnect {disconnectReason = ReasonCode 0x00, disconnectProperties = noDisconnectProperties}
        (refusedSteps, refusedEngine) = runVersion MQTT50 (connected50 limits ++ [request large])
        sentOutputs = lastOutputs50 (connected50 limits ++ [request small])
     in counterexample (show (last refusedSteps, sentOutputs)) $
          property
            ( last refusedSteps == [Complete (RequestId 9) (LocalFailure PacketTooLarge)]
                && refusedEngine == before
                && sentDisconnects sentOutputs == [ReasonCode 0x00]
                && Close ClosedByUser `elem` sentOutputs
            )

-- Conformance review: delivery, acknowledgements, session, AUTH size ------------

-- | After the PUBACK for an inbound QoS 1 identifier has gone out, a PUBLISH
-- with the same identifier is a new message, whatever its DUP flag: it is
-- delivered and acknowledged again (v5 [MQTT-4.3.2-5]).
qos1AfterPuback :: Property
qos1AfterPuback =
  once $
    let again = case qos1Publish 7 of
          Received (PublishPacket p) -> Received (PublishPacket p {publishDup = True})
          other -> other
        (steps, _) = runVersion MQTT50 (connected50 noConnAckProperties ++ [qos1Publish 7, Enqueued (PacketId 7), again, Enqueued (PacketId 7)])
        pubacks outputs = [ackPacketId a | Send (PubAckPacket a) <- outputs]
     in counterexample (show (drop 2 steps)) $
          property
            ( length [() | Deliver (Just (PacketId 7)) _ <- steps !! 2] == 1
                && pubacks (steps !! 3) == [PacketId 7]
                && length [() | Deliver (Just (PacketId 7)) _ <- steps !! 4] == 1
                && pubacks (steps !! 5) == [PacketId 7]
            )

-- | After PUBREL and the PUBCOMP sent for it end an inbound QoS 2 flow, a
-- PUBLISH with the same identifier is a new message: it is delivered and gets
-- a new PUBREC (v5 [MQTT-4.3.3-12]).
qos2AfterPubcomp :: Property
qos2AfterPubcomp =
  once $
    let inputs =
          connected50 noConnAckProperties
            ++ [ qos2Publish 7
               , Enqueued (PacketId 7)
               , Received (PubRelPacket (ack 7))
               , qos2Publish 7
               , Enqueued (PacketId 7)
               ]
        (steps, _) = runVersion MQTT50 inputs
     in counterexample (show (drop 2 steps)) $
          property
            ( length [() | Deliver (Just (PacketId 7)) _ <- steps !! 2] == 1
                && [ackPacketId a | Send (PubCompPacket a) <- steps !! 4] == [PacketId 7]
                && length [() | Deliver (Just (PacketId 7)) _ <- steps !! 5] == 1
                && [ackPacketId a | Send (PubRecPacket a) <- steps !! 6] == [PacketId 7]
            )

-- | The PUBACK and PUBREC the client sends for inbound messages, and the
-- PUBREL it sends for an outbound QoS 2 message, carry reason 0x00, Success,
-- one of the codes their tables allow (v5 [MQTT-3.4.2-1], [MQTT-3.5.2-1],
-- [MQTT-3.6.2-1]). None carries a Reason String or User Property, so none can
-- grow past the server's Maximum Packet Size through them (v5 [MQTT-3.4.2-2],
-- [MQTT-3.4.2-3], [MQTT-3.5.2-2], [MQTT-3.5.2-3], [MQTT-3.6.2-2],
-- [MQTT-3.6.2-3]). On the wire each is the full form with Property Length 0.
acksSuccessNoProperties :: Property
acksSuccessNoProperties =
  once $
    let inputs =
          connected50 noConnAckProperties
            ++ [ qos1Publish 3
               , Enqueued (PacketId 3)
               , qos2Publish 4
               , Enqueued (PacketId 4)
               , publishN 5 ExactlyOnce 1
               , Received (PubRecPacket (ack 1))
               ]
        sent = [p | Send p <- concat (fst (runVersion MQTT50 inputs)), isAck p]
        isAck p = case p of
          PubAckPacket _ -> True
          PubRecPacket _ -> True
          PubRelPacket _ -> True
          _ -> False
        expected =
          [ (PubAckPacket (SomeAck (PacketId 3) (ReasonCode 0) noAckProperties), [0x40, 0x04, 0x00, 0x03, 0x00, 0x00])
          , (PubRecPacket (SomeAck (PacketId 4) (ReasonCode 0) noAckProperties), [0x50, 0x04, 0x00, 0x04, 0x00, 0x00])
          , (PubRelPacket (SomeAck (PacketId 1) (ReasonCode 0) noAckProperties), [0x62, 0x04, 0x00, 0x01, 0x00, 0x00])
          ]
     in counterexample (show sent) $
          sent === map fst expected
            .&&. map (encodePacket MQTT50) sent === map (Right . ByteString.pack . snd) expected

-- | The client keeps its session state while the connection is open (v5
-- [MQTT-4.1-1]): a QoS 1 message stays in flight with its identifier through
-- a SUBSCRIBE and SUBACK, an inbound QoS 0 PUBLISH and a PINGRESP; no request
-- fails with 'SessionDiscarded' or 'NotConnected'; and the PUBACK that
-- arrives afterwards completes it.
sessionKeptWhileOpen :: Property
sessionKeptWhileOpen =
  once $
    let inputs =
          connected50 noConnAckProperties
            ++ [ publishN 5 AtLeastOnce 1
               , subscribeN 6
               , subAck 2 (1 :| [])
               , Received (PublishPacket (Publish False Nothing (Message (TopicName "u") (Payload "y") AtMostOnce False noPublishProperties)))
               , Received PingRespPacket
               ]
        (steps, final) = runVersion MQTT50 inputs
        (ackSteps, _) = runVersion MQTT50 (inputs ++ [Received (PubAckPacket (ack 1))])
        dropped = [o | o@(Complete _ (LocalFailure e)) <- concat steps, e `elem` [SessionDiscarded, NotConnected]]
     in counterexample (show (drop 2 steps, dropped)) $
          property
            ( null dropped
                && [flightPacketId f | f <- toList (engineInFlight final), Published AwaitingAck _ _ <- [flightStage f]] == [PacketId 1]
                && sessionExists (engineSession final)
                && engineConnState final == Connected
                && Complete (RequestId 5) (PublishAcknowledged (ReasonCode 0)) `elem` last ackSteps
            )

-- | An AUTH that a Reason String or User Property would push above the
-- server's Maximum Packet Size is not sent (v5 [MQTT-3.15.2-2],
-- [MQTT-3.15.2-3]). A re-authentication request fails with 'PacketTooLarge'
-- and leaves the engine as it was; one that fits goes out. A handler answer
-- that is too large is treated as a failed handler: DISCONNECT 0x80, the
-- request fails with 'NotConnected', and the connection closes with
-- 'ClosedAuthFailed' (see 'stepAuthAnswer').
authTooLarge :: Property
authTooLarge =
  once $
    let conn = [connect50 0 (withMethod "M"), connAck50 0x00 (connAckWithMethod "M") {CA.propMaximumPacketSize = PacketSize 40}]
        long = Text.replicate 50 "r"
        small = authOf 0x19 Nothing "a"
        withReason a = a {authProperties = (authProperties a) {A.propReasonString = Just long}}
        withUser a = a {authProperties = (authProperties a) {A.propUserProperties = [("k", long)]}}
        before = snd (runVersion MQTT50 conn)
        (refusedSteps, refusedEngine) = runVersion MQTT50 (conn ++ [reauth 7 (withReason small)])
        fits = lastOutputs50 (conn ++ [reauth 7 small])
        answered =
          lastOutputs50
            (conn ++ [reauth 7 small, serverAuth 0x18 (Just "M") "s", AuthAnswer (withUser (authOf 0x18 (Just "M") "c"))])
     in counterexample (show (last refusedSteps, fits, answered)) $
          property
            ( last refusedSteps == [Complete (RequestId 7) (LocalFailure PacketTooLarge)]
                && refusedEngine == before
                && length (sentAuths fits) == 1
                && null (sentAuths answered)
                && sentDisconnects answered == [ReasonCode 0x80]
                && Complete (RequestId 7) (LocalFailure NotConnected) `elem` answered
                && length [() | Close (ClosedAuthFailed _) <- answered] == 1
            )
