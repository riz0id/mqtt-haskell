{-# LANGUAGE OverloadedStrings #-}

-- | The sans-IO protocol engine. 'step' is a pure function from one 'Input'
-- and the current 'Engine' to the next 'Engine' and the 'Output's the runtime
-- must carry out, in order.
--
-- This module implements the connection lifecycle (implementation plan §5.1):
-- CONNECT and CONNACK, the Session Present rules, keep-alive with PINGREQ and
-- PINGRESP, the ping timeout, and DISCONNECT; and publishing (implementation
-- plan §5.2): QoS 0, 1 and 2 in both directions, packet identifier
-- allocation, the DUP rules, and acknowledgement order through 'Enqueued';
-- and subscribing (implementation plan §5.3): SUBSCRIBE and UNSUBSCRIBE,
-- matched to SUBACK and UNSUBACK by packet identifier; and the 5.0 limits:
-- the send quota and our Receive Maximum (v5 §4.9, §3.3.4), the Maximum
-- Packet Size in both directions (v5 §3.1.2.11.4, §3.2.2.3.6), and Message
-- Expiry on outbound PUBLISH (v5 §3.3.2.3.3; see 'wirePublish'); and
-- enhanced authentication (v5 §4.12): the AUTH exchange before CONNACK and
-- re-authentication (see 'receiveAuth').
module Network.MQTT.Engine
  ( -- * Engine
    Engine (..),
    newEngine,
    step,
    -- * AuthExchange
    AuthExchange (..),
    -- * ConnState
    ConnState (..),
    -- * InFlight
    InFlight (..),
    -- * Negotiated
    Negotiated (..),
    -- * Session
    SavedFlow (..),
    savedFlows,
    restoredEngine,
    sessionOutlives,
    -- * PendingAck
    PendingAck (..),
    -- * SubRequest
    SubRequest (..),
    -- * Waiting
    Waiting (..)
  )
where

import qualified Data.ByteString as ByteString
import Data.Foldable (find, toList)
import Data.List.NonEmpty (NonEmpty)
import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe, isJust, isNothing, mapMaybe)
import Data.Sequence (Seq)
import qualified Data.Sequence as Seq
import Data.Set (Set)
import qualified Data.Set as Set
import Data.Text (Text)
import qualified Data.Text as Text
import qualified Data.Text.Encoding as Text
import Data.Word (Word16, Word32, Word64, Word8)

import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Codec (DecodeError (..), ErrorClass (..), encodePacket)
import Network.MQTT.Codec.Property (emptyProperties)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet
  ( Ack (..),
    Packet (..),
    SubAck (..),
    Subscribe (..),
    UnsubAck (..),
    Unsubscribe (..)
  )
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.ConnAckResult (ConnAckResult (..), ConnectReturnCode (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.PacketId (PacketId (..))
import Network.MQTT.Property (Properties (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))
import Network.MQTT.ReasonCode
  ( ReasonCode (..),
    clientDisconnectReason,
    reasonContinueAuthentication,
    reasonMalformedPacket,
    reasonPacketIdentifierNotFound,
    reasonPacketTooLarge,
    reasonPayloadFormatInvalid,
    reasonProtocolError,
    reasonReAuthenticate,
    reasonReceiveMaximumExceeded,
    reasonSuccess,
    reasonTopicAliasInvalid,
    reasonUnspecifiedError
  )
import Network.MQTT.Subscription (Subscription)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)
import Network.MQTT.TopicName (TopicName (..))

-- Engine ----------------------------------------------------------------------

-- | The protocol state of one connection.
data Engine = Engine
  { engineVersion :: ProtocolVersion
    -- ^ protocol version of this connection
  , engineConnState :: ConnState
    -- ^ where the connection is in its lifecycle
  , engineNegotiated :: Negotiated
    -- ^ limits and timers agreed during CONNECT and CONNACK
  , engineQuota :: Word16
    -- ^ the send quota (v5 §4.9): QoS 1 and 2 PUBLISHes still allowed on this
    -- connection before the server's Receive Maximum is reached
  , engineQuotaHeld :: Set PacketId
    -- ^ outbound packet identifiers whose QoS 1 or 2 PUBLISH was sent on this
    -- connection and has not been ended by PUBACK, PUBCOMP, or PUBREC with a
    -- reason of 0x80 or more; each holds one unit of the send quota
  , engineInUse :: Set PacketId
    -- ^ outbound packet identifiers in use
  , engineInFlight :: Seq InFlight
    -- ^ outbound QoS 1 and 2 messages, in send order; one whose PUBREC has
    -- arrived moves to the back, so those awaiting PUBCOMP are in PUBREC order
    -- (see 'receivePubRec')
  , engineSubRequests :: Seq SubRequest
    -- ^ SUBSCRIBEs and UNSUBSCRIBEs awaiting SUBACK or UNSUBACK, in send order
  , engineWaiting :: Seq Waiting
    -- ^ requests waiting for a packet identifier or the send quota, in request
    -- order; see 'drainQueue'
  , engineInboundQoS2 :: Set PacketId
    -- ^ QoS 2 PUBLISHes received, awaiting PUBREL
  , engineInboundUnacked :: Set PacketId
    -- ^ inbound QoS 1 and 2 PUBLISHes received on this connection and not yet
    -- answered with PUBACK or PUBCOMP; counted against our Receive Maximum
  , engineAckQueue :: Seq PendingAck
    -- ^ inbound messages awaiting enqueue, in receive order
  , engineAliasSend :: Map TopicName Word16
    -- ^ outbound topic aliases defined on this connection, assigned first
    -- come, first served from 1 up to the server's Topic Alias Maximum and
    -- never evicted (see 'wirePublish')
  , engineAliasReceive :: Map Word16 TopicName
    -- ^ inbound topic aliases the server defined on this connection (see
    -- 'resolveAlias')
  , engineLastSent :: Maybe MonoTime
    -- ^ when a packet was last written, for keep-alive
  , enginePingSent :: Maybe MonoTime
    -- ^ when the first PINGREQ not yet answered by PINGRESP was sent; the
    -- ping timeout runs from it. PINGREQs sent while it is set do not move it
  , engineConnectRequest :: Maybe RequestId
    -- ^ the CONNECT request awaiting CONNACK
  , engineCleanStart :: Bool
    -- ^ the Clean Start (3.1.1: CleanSession) flag of the last CONNECT sent
  , engineHasSession :: Bool
    -- ^ 'True' once this engine has had a CONNACK accept a connection, so
    -- that it holds local session state the server may share. A client with
    -- no session state must close on Session Present 1 (v5 §3.2.2.2,
    -- [MQTT-3.2.2-4]; v3 §3.2.2.2): it has no record of the session the
    -- server resumes, and would answer the server's resent QoS 2 messages
    -- wrongly. A close resets it only when the session does not outlive the
    -- connection (see 'endSession'); otherwise a reconnect on the same engine
    -- can resume the session; a fresh engine, as after a process restart,
    -- cannot (see 'receiveConnAck'). A CONNECT with Clean Start 1 resets it,
    -- since it discards the session state (see 'discardSession')
  , engineSessionClientId :: Maybe ClientId
    -- ^ the ClientId the session belongs to: the CONNECT's, or the one the
    -- server assigned in its CONNACK when the CONNECT gave none (v5
    -- [MQTT-3.1.3-2]). 'Nothing' when the session has no identifier yet
  , engineSessionExpiry :: Word32
    -- ^ how long the session outlives its connection, in seconds: the Session
    -- Expiry Interval of the CONNECT (v5 §3.1.2.11.2), or on 3.1.1 the largest
    -- value for CleanSession 0 and 0 for CleanSession 1 (see 'sessionExpiryOf').
    -- Zero means the session ends with the connection (see 'endSession')
  , engineAccepted :: Bool
    -- ^ whether the latest CONNECT was accepted by a CONNACK. It is kept after
    -- the connection closes, so the runtime can tell a connection that never
    -- ended the session from one that did (see 'Network.MQTT.Client' and
    -- 'engineSessionExpiry')
  , engineClock :: Maybe MonoTime
    -- ^ the time of the latest 'Tick'; stamps sends for keep-alive
  , engineAuthExchange :: AuthExchange
    -- ^ the enhanced authentication exchange in progress
  , engineAuthPending :: Bool
    -- ^ 'True' while an 'AuthChallenge' has been output and neither
    -- 'AuthAnswer' nor 'AuthFailed' has answered it; the engine sends nothing
    -- for the exchange meanwhile
  }
  deriving stock (Eq, Show)

-- | A fresh engine for the given protocol version: 'Idle', with no session
-- state. The 'Config' is not consulted yet; it is taken so that later work
-- packages can seed limits from it without changing the signature.
newEngine :: ProtocolVersion -> Config -> Engine
newEngine version _ =
  Engine
    { engineVersion = version
    , engineConnState = Idle
    , engineNegotiated = initialNegotiated
    , engineQuota = defaultReceiveMaximum
    , engineQuotaHeld = Set.empty
    , engineInUse = Set.empty
    , engineInFlight = Seq.empty
    , engineSubRequests = Seq.empty
    , engineWaiting = Seq.empty
    , engineInboundQoS2 = Set.empty
    , engineInboundUnacked = Set.empty
    , engineAckQueue = Seq.empty
    , engineAliasSend = Map.empty
    , engineAliasReceive = Map.empty
    , engineLastSent = Nothing
    , enginePingSent = Nothing
    , engineConnectRequest = Nothing
    , engineCleanStart = False
    , engineHasSession = False
    , engineSessionClientId = Nothing
    , engineSessionExpiry = 0
    , engineAccepted = False
    , engineClock = Nothing
    , engineAuthExchange = NoExchange
    , engineAuthPending = False
    }

-- | Advance the engine by one input. Pure: the runtime performs the returned
-- outputs in list order.
--
-- Commands and received packets carry no clock reading, so a send stamps
-- 'engineLastSent' with 'engineClock', the time of the latest 'Tick'. That
-- time is no later than the send, so a PINGREQ may go slightly early but never
-- late. Before the first 'Tick' there is no clock; the first 'Tick' then
-- stamps 'engineLastSent' with its own time.
step :: Config -> Input -> Engine -> (Engine, [Output])
step config input engine =
  case input of
    Command command -> stepCommand command engine
    Received packet -> stepReceived config packet engine
    Malformed err -> stepMalformed err engine
    Tick now -> stepTick config now engine {engineClock = Just now}
    TransportFailed err -> stepTransportFailed err engine
    Enqueued packetId -> stepEnqueued packetId engine
    AuthAnswer answer -> stepAuthAnswer answer engine
    AuthFailed detail -> stepAuthFailed detail engine
    Oversized -> stepOversized engine

-- | Handle an application request.
stepCommand :: Command -> Engine -> (Engine, [Output])
stepCommand command engine =
  case command of
    CmdConnect requestId connect ->
      case engineConnState engine of
        Idle -> startConnect requestId connect engine
        Disconnecting -> startConnect requestId connect engine
        -- CONNECT while a connection is open or opening fails at once with
        -- 'AlreadyConnected' and changes nothing (coordinator decision; not
        -- covered by plan §8), so the caller never waits forever.
        Connecting -> (engine, [Complete requestId (LocalFailure AlreadyConnected)])
        Connected -> (engine, [Complete requestId (LocalFailure AlreadyConnected)])
    CmdPublish requestId message -> startPublish requestId message engine
    CmdSubscribe requestId subscriptions properties ->
      startRequest
        requestId
        (subscribePacket subscriptions properties)
        (WaitingSubscribe requestId subscriptions properties)
        engine
    CmdUnsubscribe requestId filters properties ->
      startRequest
        requestId
        (unsubscribePacket filters properties)
        (WaitingUnsubscribe requestId filters properties)
        engine
    CmdReauthenticate requestId auth -> startReauth requestId auth engine
    CmdDisconnect requestId disconnect ->
      case engineConnState engine of
        -- After sending DISCONNECT the client closes and sends nothing else
        -- (v3 [MQTT-3.14.4-1], [MQTT-3.14.4-2]; plan §5.5).
        --
        -- The DISCONNECT is checked like every packet built from a request
        -- (see 'checkOutbound'): one above the server's Maximum Packet Size
        -- (v5 [MQTT-3.2.2-15]), or one the codec cannot encode, fails the
        -- request, sends nothing, and leaves the connection open. On 5.0 the
        -- reason code must be one the client may send (v5 [MQTT-3.14.2-1]);
        -- one only a server sends fails the request the same way.
        Connected
          | engineVersion engine == MQTT50
          , not (clientDisconnectReason (disconnectReason disconnect)) ->
              (engine, [Complete requestId (LocalFailure (InvalidDisconnectReason (disconnectReason disconnect)))])
          | Just err <- checkOutbound engine (DisconnectPacket disconnect) ->
              (engine, [Complete requestId (LocalFailure err)])
          | otherwise ->
              let (abandoned, failures) = abandonSubRequests engine
               in ( (resetTimers (endSession abandoned)) {engineConnState = Disconnecting}
                  , [ Send (DisconnectPacket disconnect)
                    , Complete requestId DisconnectDone
                    ]
                      ++ failures
                      ++ [Close ClosedByUser]
                  )
        -- DISCONNECT before CONNACK closes without sending DISCONNECT, since
        -- nothing but CONNECT is sent before CONNACK (plan §5.1; coordinator
        -- decision).
        Connecting ->
          let (closed, outputs) = closeWith ClosedByUser engine
           in (closed, Complete requestId DisconnectDone : outputs)
        -- DISCONNECT with no connection only answers the request
        -- (coordinator decision).
        Idle -> (engine, [Complete requestId DisconnectDone])
        Disconnecting -> (engine, [Complete requestId DisconnectDone])

-- | Send CONNECT and wait for CONNACK. The CONNECT is the first packet on the
-- connection (plan §5.1). Per-connection state is reset (plan §3). With Clean
-- Start 0 the session state (in-flight messages, packet identifiers, inbound
-- QoS 2 identifiers) is kept until CONNACK's Session Present flag decides its
-- fate. With Clean Start 1 it is discarded here, when the CONNECT is sent
-- (see 'discardSession'), so a refused CONNACK cannot keep it. The request is
-- answered when CONNACK arrives or the connection closes.
--
-- Acknowledgements still waiting for 'Enqueued' belong to the old connection
-- and are dropped (plan §3: per-connection state is reset on connect). A
-- server that resumes the session resends those PUBLISHes (v3 §4.4); a QoS 2
-- one is then answered without a second delivery, because its identifier is
-- still in 'engineInboundQoS2'. Publishes waiting for a packet identifier are
-- kept and go out after CONNACK.
--
-- Our own limits are recorded from the CONNECT's properties (v5 §3.1.2.11):
-- Maximum Packet Size (v5 §3.1.2.11.4), Topic Alias Maximum (absent means 0,
-- v5 §3.1.2.11.5), Receive Maximum (absent means 65,535, v5 §3.1.2.11.3) and
-- Authentication Method (v5 §3.1.2.11.9). A 3.1.1 CONNECT has no properties,
-- so the defaults apply.
--
-- The send quota and the count of inbound messages against our Receive
-- Maximum belong to the connection, not the session (v5 §4.9), so both start
-- again here.
--
-- A 5.0 CONNECT with an Authentication Method starts the enhanced
-- authentication exchange ('ConnectExchange'), which lasts until CONNACK (v5
-- §4.12; see 'receiveAuth'). A 3.1.1 CONNECT never carries one.
startConnect :: RequestId -> Connect -> Engine -> (Engine, [Output])
startConnect requestId connect engine =
  ( session
      { engineConnState = Connecting
      , engineConnectRequest = Just requestId
      , engineCleanStart = connectCleanStart connect
      , engineNegotiated =
          initialNegotiated
            { negotiatedKeepAlive = connectKeepAlive connect
            , negotiatedReceiveMaxPacket = propMaximumPacketSize properties
            , negotiatedReceiveAliasMax = fromMaybe 0 (propTopicAliasMaximum properties)
            , negotiatedReceiveQuota =
                fromMaybe defaultReceiveMaximum (propReceiveMaximum properties)
            , negotiatedAuthMethod = propAuthenticationMethod properties
            , negotiatedProblemInfoOff = propRequestProblemInformation properties == Just 0
            }
      , engineQuota = defaultReceiveMaximum
      , engineQuotaHeld = Set.empty
      , engineInboundUnacked = Set.empty
      , engineAliasSend = Map.empty
      , engineAliasReceive = Map.empty
      , engineAckQueue = Seq.empty
      , engineLastSent = engineClock engine
      , enginePingSent = Nothing
      , engineSessionClientId =
          if Text.null (getClientId (connectClientId connect))
            then Nothing
            else Just (connectClientId connect)
      , engineSessionExpiry = sessionExpiryOf connect
      , engineAccepted = False
      , engineAuthExchange = exchange
      , engineAuthPending = False
      }
  , [Send (ConnectPacket connect)]
  )
  where
    properties = connectProperties connect
    -- Clean Start 1 starts a new session (v5 [MQTT-3.1.2-4]); Clean Start 0
    -- keeps the session state for CONNACK to decide.
    session
      | connectCleanStart connect = discardSession engine
      | otherwise = engine
    exchange
      | engineVersion engine == MQTT50
      , isJust (propAuthenticationMethod properties) =
          ConnectExchange
      | otherwise = NoExchange

-- | Discard the local session state for a CONNECT with Clean Start 1: "If
-- CleanStart is set to 1, the Client and Server MUST discard any existing
-- Session and start a new Session" (v5 §3.1.2.4 [MQTT-3.1.2-4]; v3
-- [MQTT-3.1.2-6]). Dropped are the in-flight messages, the packet
-- identifiers of the publishes among them, the inbound QoS 2 identifiers,
-- the send quota held by in-flight messages (which is also all the resend
-- bookkeeping, since 'pendingResend' reads only these two), and both topic
-- alias tables. The session is new, so the engine holds no session state
-- the server could resume ('engineHasSession' is 'False').
--
-- Kept are the requests in 'engineWaiting': they were never sent, so they
-- are not session state, and they go out after CONNACK. Pending SUBSCRIBE
-- and UNSUBSCRIBE requests were abandoned, with their identifiers, when the
-- connection closed ('abandonSubRequests'), so only in-flight identifiers
-- are released here.
--
-- Nothing is completed: the callers of the dropped in-flight messages were
-- already answered with 'NotConnected' when the connection closed (see
-- 'Network.MQTT.Client.publish').
discardSession :: Engine -> Engine
discardSession engine =
  engine
    { engineInFlight = Seq.empty
    , engineInUse = foldr (Set.delete . inFlightPacketId) (engineInUse engine) (engineInFlight engine)
    , engineInboundQoS2 = Set.empty
    , engineQuotaHeld = Set.empty
    , engineAliasSend = Map.empty
    , engineAliasReceive = Map.empty
    , engineHasSession = False
    }

-- | The session at the end of a connection. An accepted connection whose
-- session does not outlive it ends the session: the local state goes, as
-- the server's ends (v5 [MQTT-3.1.2-23], [MQTT-4.1.0-1]), so a later Session
-- Present 1 has nothing to resume and closes the connection (v5
-- [MQTT-3.2.2-4]). A connection that was never accepted ends nothing, since
-- the server's session is not ended by a CONNECT it refused.
endSession :: Engine -> Engine
endSession engine
  | engineConnState engine == Connected && not (sessionOutlives engine) = discardSession engine
  | otherwise = engine

-- | Whether the session outlives its connection (see 'engineSessionExpiry').
sessionOutlives :: Engine -> Bool
sessionOutlives engine = engineSessionExpiry engine > 0

-- | How long the session of a CONNECT outlives its connection, in seconds. On
-- 5.0 that is the Session Expiry Interval, absent meaning 0 (v5 §3.1.2.11.2).
-- On 3.1.1 a CleanSession 1 session ends with its connection, and a
-- CleanSession 0 session has no end, so the largest value stands for it (v3
-- §3.1.2.4).
sessionExpiryOf :: Connect -> Word32
sessionExpiryOf connect
  | connectVersion connect == MQTT50 = fromMaybe 0 (propSessionExpiryInterval (connectProperties connect))
  | connectCleanStart connect = 0
  | otherwise = maxBound

-- | Apply a packet from the server. A Reason String or User Property that
-- Request Problem Information 0 forbids is a Protocol Error, answered with
-- DISCONNECT 0x82 on 5.0 (v5 §3.1.2.11.7, §4.13); anything else goes to
-- 'dispatchReceived'.
stepReceived :: Config -> Packet -> Engine -> (Engine, [Output])
stepReceived config packet engine
  | live engine && negotiatedProblemInfoOff (engineNegotiated engine) && carriesReasonText packet =
      protocolError "Reason String or User Property with Request Problem Information 0" engine
  | otherwise = dispatchReceived config packet engine

-- | Whether a packet carries a Reason String or User Property. Only PUBLISH,
-- CONNACK and DISCONNECT may carry one when Request Problem Information is 0
-- (v5 [MQTT-3.1.2-29]), so those three are not reported here.
carriesReasonText :: Packet -> Bool
carriesReasonText packet =
  case packet of
    PubAckPacket ack -> hasText (ackProperties ack)
    PubRecPacket ack -> hasText (ackProperties ack)
    PubRelPacket ack -> hasText (ackProperties ack)
    PubCompPacket ack -> hasText (ackProperties ack)
    SubAckPacket subAck -> hasText (subAckProperties subAck)
    UnsubAckPacket unsubAck -> hasText (unsubAckProperties unsubAck)
    AuthPacket auth -> hasText (authProperties auth)
    _ -> False
  where
    hasText properties =
      isJust (propReasonString properties) || not (null (propUserProperties properties))

-- | The state machine for a packet from the server, once 'stepReceived' has
-- let it through.
dispatchReceived :: Config -> Packet -> Engine -> (Engine, [Output])
dispatchReceived config packet engine =
  case engineConnState engine of
    -- A packet with no connection is ignored (coordinator decision).
    Idle -> (engine, [])
    -- DISCONNECT has been sent; nothing more is sent (v3 [MQTT-3.14.4-2]).
    Disconnecting -> (engine, [])
    Connecting ->
      case packet of
        -- Publishes waiting for a packet identifier go out after the
        -- resends, once the connection is accepted.
        ConnAckPacket connAck ->
          andThen drainWaiting (receiveConnAck connAck engine)
        -- With an Authentication Method in the CONNECT, the server may send
        -- AUTH before CONNACK (v5 §4.12); 'receiveAuth' checks it.
        AuthPacket auth -> receiveAuth auth engine
        -- The first packet from the server must be CONNACK (v3
        -- [MQTT-3.2.0-1]); anything else is a Protocol Error.
        _ -> protocolError "packet received before CONNACK" engine
    Connected ->
      case packet of
        -- PINGRESP answers the outstanding PINGREQ (v3 §3.13).
        PingRespPacket -> (engine {enginePingSent = Nothing}, [])
        DisconnectPacket disconnect ->
          closeWith (ClosedByServer disconnect) engine
        PublishPacket publish -> receivePublish config publish engine
        PubAckPacket ack -> receivePubAck ack engine
        PubRecPacket ack -> receivePubRec ack engine
        PubRelPacket ack -> receivePubRel ack engine
        PubCompPacket ack -> receivePubComp ack engine
        SubAckPacket subAck -> receiveSubAck subAck engine
        UnsubAckPacket unsubAck -> receiveUnsubAck unsubAck engine
        -- AUTH belongs to a re-authentication (v5 §4.12.1; see
        -- 'receiveAuth').
        AuthPacket auth -> receiveAuth auth engine
        -- A second CONNACK or a packet only a client sends is a Protocol
        -- Error, 0x82 (coordinator decision; not covered by plan §8).
        ConnAckPacket _ -> protocolError "second CONNACK" engine
        ConnectPacket _ -> protocolError "CONNECT from the server" engine
        SubscribePacket _ -> protocolError "SUBSCRIBE from the server" engine
        UnsubscribePacket _ -> protocolError "UNSUBSCRIBE from the server" engine
        PingReqPacket -> protocolError "PINGREQ from the server" engine

-- | Apply CONNACK (v3 §3.2; v5 §3.2; plan §5.1). The CONNECT request is
-- answered with the CONNACK in every case. On acceptance the server's limits
-- from the CONNACK properties go into 'Negotiated', and its Receive Maximum
-- into 'engineQuota' (v5 §3.2.2.3).
receiveConnAck :: ConnAck -> Engine -> (Engine, [Output])
receiveConnAck connAck engine
  -- A non-zero code closes the connection (plan §5.1; v3 [MQTT-3.2.2-5]). It
  -- forces Session Present to 0 (v3 [MQTT-3.2.2-4]), so the Session Present
  -- rules below do not apply and the local session state is kept
  -- (coordinator decision).
  | not (accepted (connAckResult connAck))
  , not (invalidConnAckCode (connAckResult connAck)) =
      answered (closeWith (ClosedRefused connAck) answering)
  -- A 5.0 Connect Reason Code from 0x01 to 0x7F is not in Table 3-1, which
  -- the server must use (v5 [MQTT-3.2.2-8]): 0x00 is the only success, and
  -- every refusal is 0x80 or more. Such a CONNACK is a Protocol Error; the
  -- CONNACK has arrived, so DISCONNECT 0x82 is sent (see
  -- 'closeConnAckError').
  | invalidConnAckCode (connAckResult connAck) =
      answered (closeConnAckError "CONNACK reason code from 0x01 to 0x7F" answering)
  -- A CONNACK property with a value the specification forbids is a Protocol
  -- Error (v5 §3.2.2.3). The codec already rejects these when decoding; the
  -- engine checks again so that it never applies such a value.
  | Just problem <- connAckPropertyError (connAckProperties connAck) =
      answered (closeConnAckError problem answering)
  -- With an Authentication Method in the CONNECT, a successful CONNACK must
  -- carry the same one (v5 [MQTT-4.12.0-5]); otherwise it is a Protocol
  -- Error. Checked only when the CONNECT had a method.
  | Just method <- negotiatedAuthMethod (engineNegotiated engine)
  , propAuthenticationMethod properties /= Just method =
      answered
        (closeConnAckError "CONNACK without the CONNECT's Authentication Method" answering)
  -- Without an Authentication Method in the CONNECT, the server must not
  -- send one in CONNACK (v5 [MQTT-4.12.0-6]). 'engineNegotiated' still holds
  -- the CONNECT's method here, set by 'startConnect' and not yet overwritten
  -- by this CONNACK, so Nothing means the CONNECT had none.
  | Nothing <- negotiatedAuthMethod (engineNegotiated engine)
  , Just _ <- propAuthenticationMethod properties =
      answered
        (closeConnAckError "CONNACK with an Authentication Method the CONNECT did not have" answering)
  -- Session Present = 1 when the client asked for a clean session: close as
  -- a Protocol Error (plan §8 and §5.1; v3 §3.2.2.2 [MQTT-3.2.2-1]; v5
  -- [MQTT-3.2.2-4]). Checked before the rule below: a clean CONNECT has
  -- discarded the session state ('discardSession'), so both apply, and the
  -- clean flag is the more specific reason.
  | connAckSessionPresent connAck && engineCleanStart engine =
      answered
        (closeConnAckError "Session Present 1 after a clean-session CONNECT" answering)
  -- Session Present = 1 when the client has no session state: close as a
  -- Protocol Error (v5 §3.2.2.2 [MQTT-3.2.2-4]; v3 §3.2.2.2 says the same).
  -- Only an engine that has had an accepted connection since its last Clean
  -- Start 1 CONNECT holds session state ('engineHasSession'), so a fresh
  -- engine never resumes a session the server kept, for example from before
  -- a process restart.
  | connAckSessionPresent connAck && not (engineHasSession engine) =
      answered
        (closeConnAckError "Session Present 1 but the client has no session state" answering)
  -- Session Present = 1 and the session is resumed: resend what is
  -- unacknowledged, in order, with the original packet identifiers (plan §5.1;
  -- v3 §4.4). Only PUBLISH and PUBREL are resent (v3 [MQTT-4.4.0-1]; plan
  -- §5.1, "No other retransmission, ever"), so SUBSCRIBE and UNSUBSCRIBE are
  -- not. None can be pending here anyway: they fail when the connection
  -- closes (see 'abandonSubRequests'). See 'resumeSession' for the send
  -- quota. The keep-alive clock is not restarted: CONNACK is received, not
  -- sent, so the interval still runs from the CONNECT (v3 [MQTT-3.1.2-23];
  -- v5 §3.1.2.10), and each resend stamps 'engineLastSent' itself.
  | connAckSessionPresent connAck =
      answered (resumeSession connected)
  -- Session Present = 0 with local state: discard that state (plan §5.1; v5
  -- [MQTT-3.2.2-5]; v3 §3.2.2.2). Each discarded request fails with
  -- 'SessionDiscarded' (coordinator decision).
  | otherwise =
      answered
        ( connected
            { engineInUse = Set.empty
            , engineInFlight = Seq.empty
            , engineInboundQoS2 = Set.empty
            }
        , [ Complete (inFlightRequest inFlight) (LocalFailure SessionDiscarded)
          | inFlight <- toList (engineInFlight engine)
          ]
        )
  where
    -- The pending CONNECT request, taken out of the engine so that a close
    -- does not answer it a second time.
    answering = engine {engineConnectRequest = Nothing}

    -- Answer the CONNECT request first, then the other outputs.
    answered (next, outputs) =
      ( next
      , [ Complete requestId (ConnectResult connAck)
        | Just requestId <- [engineConnectRequest engine]
        ]
          ++ outputs
      )

    properties = connAckProperties connAck

    -- The server's Receive Maximum becomes the initial send quota (v5
    -- §3.2.2.3.3, §4.9; [MQTT-4.9.0-1]); absent means 65,535, and 0 was
    -- refused above. No PUBLISH has been sent on this connection yet.
    serverReceiveMax = fromMaybe defaultReceiveMaximum (propReceiveMaximum properties)
    -- CONNACK ends the exchange that accompanied CONNECT (v5 §4.12). An
    -- answer to a challenge still pending is ignored when it arrives. The
    -- engine now holds session state ('engineHasSession').
    connected =
      answering
        { engineConnState = Connected
        , engineHasSession = True
        , engineAccepted = True
        , engineSessionClientId =
            maybe (engineSessionClientId answering) (Just . ClientId) (propAssignedClientIdentifier properties)
        , engineNegotiated = serverLimits (serverKeepAlive (engineNegotiated engine))
        , engineQuota = serverReceiveMax
        , engineQuotaHeld = Set.empty
        , engineAuthExchange = NoExchange
        , engineAuthPending = False
        }

    -- A keep-alive value in CONNACK overrides the client's (plan §5.1; v5
    -- [MQTT-3.1.2-21]). A 3.1.1 CONNACK has no properties, so this is a no-op
    -- there.
    serverKeepAlive negotiated =
      case propServerKeepAlive properties of
        Just keepAlive -> negotiated {negotiatedKeepAlive = keepAlive}
        Nothing -> negotiated

    -- The server's limits (v5 §3.2.2.3), each with the value the
    -- specification gives when the property is absent: no Maximum Packet
    -- Size limit (§3.2.2.3.6), Topic Alias Maximum 0 (§3.2.2.3.8), Maximum
    -- QoS 2 (§3.2.2.3.4), and retained messages, wildcard, shared and
    -- subscription-identifier subscriptions all available (§3.2.2.3.5,
    -- §3.2.2.3.11 to §3.2.2.3.13). A 3.1.1 CONNACK has no properties, so
    -- every default applies there.
    serverLimits negotiated =
      negotiated
        { negotiatedSendMaxPacket = propMaximumPacketSize properties
        , negotiatedSendAliasMax = fromMaybe 0 (propTopicAliasMaximum properties)
        , negotiatedMaxQoS = maybe ExactlyOnce maximumQoS (propMaximumQoS properties)
        , negotiatedRetainAvailable = available (propRetainAvailable properties)
        , negotiatedWildcardAvailable = available (propWildcardSubscriptionAvailable properties)
        , negotiatedSharedAvailable = available (propSharedSubscriptionAvailable properties)
        , negotiatedSubIdAvailable = available (propSubscriptionIdentifierAvailable properties)
        , negotiatedServerReceiveMax = serverReceiveMax
        }

    -- 'connAckPropertyError' has ruled out values other than 0 and 1.
    maximumQoS :: Word8 -> QoS
    maximumQoS 0 = AtMostOnce
    maximumQoS _ = AtLeastOnce

    available :: Maybe Word8 -> Bool
    available = (/= Just 0)

-- | The first CONNACK property whose value the specification makes a Protocol
-- Error, described: Receive Maximum 0 (v5 §3.2.2.3.3), Maximum QoS other than
-- 0 or 1 (v5 §3.2.2.3.4), Maximum Packet Size 0 (v5 §3.2.2.3.6), and Retain
-- Available or a subscription availability flag other than 0 or 1 (v5
-- §3.2.2.3.5, §3.2.2.3.11 to §3.2.2.3.13).
connAckPropertyError :: Properties -> Maybe Text
connAckPropertyError properties
  | propReceiveMaximum properties == Just 0 = Just "Receive Maximum 0 in CONNACK"
  | notFlag (propMaximumQoS properties) = Just "Maximum QoS other than 0 or 1 in CONNACK"
  | propMaximumPacketSize properties == Just 0 = Just "Maximum Packet Size 0 in CONNACK"
  | notFlag (propRetainAvailable properties) = Just "Retain Available other than 0 or 1 in CONNACK"
  | notFlag (propWildcardSubscriptionAvailable properties) =
      Just "Wildcard Subscription Available other than 0 or 1 in CONNACK"
  | notFlag (propSharedSubscriptionAvailable properties) =
      Just "Shared Subscription Available other than 0 or 1 in CONNACK"
  | notFlag (propSubscriptionIdentifierAvailable properties) =
      Just "Subscription Identifier Available other than 0 or 1 in CONNACK"
  | otherwise = Nothing
  where
    notFlag :: Maybe Word8 -> Bool
    notFlag = maybe False (> 1)

-- | Whether a CONNACK result accepts the connection: return code 0 in 3.1.1
-- (v3 §3.2.2.3), reason code 0x00, Success, in 5.0, the only Connect Reason
-- Code that accepts (v5 §3.2.2.2, Table 3-1).
accepted :: ConnAckResult -> Bool
accepted (ConnAckV311 ReturnAccepted) = True
accepted (ConnAckV311 _) = False
accepted (ConnAckV50 code) = getReasonCode code == 0x00

-- | Whether a CONNACK result is a 5.0 reason code from 0x01 to 0x7F, which is
-- neither success nor a refusal: Table 3-1 has no such Connect Reason Code,
-- and the server must use one from it (v5 §3.2.2.2, [MQTT-3.2.2-8]).
invalidConnAckCode :: ConnAckResult -> Bool
invalidConnAckCode (ConnAckV50 code) = getReasonCode code > 0x00 && getReasonCode code < 0x80
invalidConnAckCode (ConnAckV311 _) = False

-- | The application request an in-flight message belongs to.
inFlightRequest :: InFlight -> RequestId
inFlightRequest (AwaitingPuback requestId _ _ _) = requestId
inFlightRequest (AwaitingPubrec requestId _ _ _) = requestId
inFlightRequest (AwaitingPubcomp requestId _) = requestId

-- | The PUBLISH of an in-flight message whose PUBLISH may still be resent:
-- one awaiting PUBACK or PUBREC. 'Nothing' once PUBREL has been sent.
inFlightPublish :: InFlight -> Maybe Publish
inFlightPublish (AwaitingPuback _ _ publish _) = Just publish
inFlightPublish (AwaitingPubrec _ _ publish _) = Just publish
inFlightPublish (AwaitingPubcomp _ _) = Nothing

-- | Resend the unfinished outbound messages of a resumed session, walking
-- them in send order (plan §5.1; v3 §4.4; v5 [MQTT-4.6.0-1]).
--
-- A message awaiting PUBCOMP gets its PUBREL at once. PUBREL is not limited
-- by the send quota (v5 [MQTT-4.9.0-3], [MQTT-3.3.4-8]).
--
-- A message awaiting PUBACK or PUBREC gets its PUBLISH again, with DUP=1,
-- while the new connection's send quota lasts, because the quota is per
-- connection and a resend is a PUBLISH sent on it (v5 §4.9,
-- [MQTT-4.9.0-2]). The rest wait, in send order, and go out as the quota is
-- replenished (see 'drainWaiting'), ahead of every publish in
-- 'engineWaiting'. A PUBREL that follows a waiting PUBLISH in send order is
-- therefore sent before it. No rule orders PUBREL against PUBLISH: v5
-- [MQTT-4.6.0-1] orders PUBLISH resends among themselves, and v5
-- [MQTT-4.6.0-4] PUBRELs among themselves, and both orders hold.
--
-- Each resend stamps 'engineLastSent' for keep-alive (see 'stamp'); with
-- nothing to resend the clock keeps running from the CONNECT.
resumeSession :: Engine -> (Engine, [Output])
resumeSession engine = foldl resendOne (engine, []) (engineInFlight engine)
  where
    resendOne (e, outputs) inFlight =
      case inFlight of
        AwaitingPubcomp _ packetId -> (stamp e, outputs ++ [Send (PubRelPacket (successAck packetId))])
        _
          | engineQuota e > 0 -> andThen (resendPublish inFlight) (e, outputs)
          | otherwise -> (e, outputs)

-- | Resend the PUBLISH of an in-flight message with DUP=1 (v5 [MQTT-3.3.1-1])
-- and take a unit of the send quota for it (v5 [MQTT-4.9.0-2]). The caller
-- checks that the quota is not 0.
--
-- The new connection's Maximum Packet Size may be smaller than the old one's.
-- A PUBLISH it no longer allows is never sent (v5 [MQTT-3.2.2-15]): the
-- message leaves 'engineInFlight' and its request fails with
-- 'PacketTooLarge'. Its packet identifier stays in 'engineInUse' until the
-- session is discarded, because the server may hold the PUBLISH sent on the
-- earlier connection under it, and an identifier is reused only once its
-- flow is acknowledged (v5 [MQTT-2.2.1-3]). Not covered by the plan
-- (reported as a question).
--
-- The new CONNACK may allow less than the old one did, so a resend whose QoS
-- or Retain flag it no longer allows is refused the same way (v5
-- [MQTT-3.2.2-11], [MQTT-3.2.2-14]), and its identifier stays in use.
--
-- The in-flight PUBLISH carries no topic alias. The resend is aliased from
-- this connection's alias table (see 'wirePublish'), which starts empty on
-- each connection (v5 [MQTT-3.3.2-7]), so the first resend on a topic
-- defines its alias again.
--
-- Message Expiry (v5 §3.3.2.3.3) applies to a QoS 1 resend as to any
-- PUBLISH written (see 'wirePublish'). One that has expired is not sent: it
-- leaves 'engineInFlight' and its request fails with 'MessageExpired', and
-- its packet identifier stays in 'engineInUse' for the same reason as the
-- too-large resend above (v5 [MQTT-2.2.1-3]).
--
-- A QoS 2 message awaiting PUBREC never expires (v5 [MQTT-4.3.3-7]):
-- 'AwaitingPubrec' is entered only by 'sendTracked' in the step that writes
-- its PUBLISH, so every such message has had its PUBLISH sent. Its resend
-- carries the remaining interval, but never less than 1 second (see
-- 'remainingExpiry'); not covered by the plan (reported as a question).
resendPublish :: InFlight -> Engine -> (Engine, [Output])
resendPublish inFlight engine =
  case inFlight of
    AwaitingPuback _ _ publish requested -> resend requested publish
    AwaitingPubrec _ _ publish requested ->
      let message = publishMessage publish
          aged interval = withExpiry (max 1 (remainingExpiry engine requested interval)) message
       in resend
            (engineClock engine)
            publish {publishMessage = maybe message aged (expiryInterval message)}
    AwaitingPubcomp _ _ -> (engine, [])
  where
    packetId = inFlightPacketId inFlight

    -- 'requested' is the time 'wirePublish' measures expiry from. The QoS 2
    -- resend is aged above and passed as requested now, so it cannot expire.
    resend requested publish =
      case maybe (wirePublish engine requested resent) Left (limitRefusal engine (publishMessage resent)) of
        Left err ->
          ( engine
              { engineInFlight =
                  Seq.filter ((/= packetId) . inFlightPacketId) (engineInFlight engine)
              }
          , [Complete (inFlightRequest inFlight) (LocalFailure err)]
          )
        Right (wire, aliases) ->
          ( stamp (takeQuota packetId engine) {engineAliasSend = aliases}
          , [Send (PublishPacket wire)]
          )
      where
        resent = publish {publishDup = True}

-- | The first in-flight message, in send order, whose PUBLISH still has to be
-- resent on this connection: one awaiting PUBACK or PUBREC whose PUBLISH has
-- not been sent since the connection opened. Only a resumed session has one.
pendingResend :: Engine -> Maybe InFlight
pendingResend engine = find unsent (engineInFlight engine)
  where
    unsent inFlight =
      isJust (inFlightPublish inFlight)
        && not (Set.member (inFlightPacketId inFlight) (engineQuotaHeld engine))

-- | Take one unit of the send quota for a QoS 1 or 2 PUBLISH sent under this
-- packet identifier (v5 §4.9, [MQTT-4.9.0-2]).
takeQuota :: PacketId -> Engine -> Engine
takeQuota packetId engine =
  engine
    { engineQuota = if engineQuota engine == 0 then 0 else engineQuota engine - 1
    , engineQuotaHeld = Set.insert packetId (engineQuotaHeld engine)
    }

-- | Give back the unit of the send quota held by this packet identifier, on
-- PUBACK, PUBCOMP, or PUBREC with a reason of 0x80 or more (v5 §4.9). Never
-- above the initial quota ([MQTT-4.9.0-1]).
--
-- Only a PUBLISH sent on this connection holds a unit. A PUBCOMP that ends a
-- flow whose PUBLISH went out on an earlier connection, after a resumed
-- session resent only its PUBREL, gives nothing back. v5 §4.9 would
-- increment the quota there, capped at the initial value; not doing so keeps
-- the PUBLISHes sent on this connection and not yet acknowledged within the
-- server's Receive Maximum ([MQTT-3.3.4-7]).
releaseQuota :: PacketId -> Engine -> Engine
releaseQuota packetId engine
  | Set.member packetId (engineQuotaHeld engine) =
      engine
        { engineQuota =
            min (negotiatedServerReceiveMax (engineNegotiated engine)) (engineQuota engine + 1)
        , engineQuotaHeld = Set.delete packetId (engineQuotaHeld engine)
        }
  | otherwise = engine

-- | Whether a QoS 1 or 2 PUBLISH may go out now: the send quota is not 0
-- (v5 [MQTT-4.9.0-2]) and no resend of a resumed session is still waiting,
-- since resends go first (v5 [MQTT-4.6.0-1]).
publishOpen :: Engine -> Bool
publishOpen engine = engineQuota engine > 0 && isNothing (pendingResend engine)

-- | Why an outbound packet cannot be sent on this connection, if it cannot:
-- 'InvalidRequest' when the codec cannot encode it for the protocol version,
-- 'PacketTooLarge' when its encoded size, fixed header included (v5 §2.1.4),
-- is above the server's Maximum Packet Size (v5 §3.2.2.3.6,
-- [MQTT-3.2.2-15]).
--
-- This is the single size check for every packet the engine builds from a
-- request: PUBLISH, SUBSCRIBE and UNSUBSCRIBE when requested, when they leave
-- 'engineWaiting', and PUBLISH when resent; and the caller's DISCONNECT. A
-- placeholder packet identifier gives the same size as the real one, since
-- an identifier is always two bytes, and DUP does not change the size. A
-- PUBLISH is checked again with its topic alias when it is written, because
-- that is the packet on the wire (see 'wirePublish').
checkOutbound :: Engine -> Packet -> Maybe LocalError
checkOutbound engine packet =
  case encodePacket (engineVersion engine) packet of
    Left err -> Just (InvalidRequest err)
    Right bytes
      | Just limit <- negotiatedSendMaxPacket (engineNegotiated engine)
      , toInteger (ByteString.length bytes) > toInteger limit ->
          Just PacketTooLarge
      | otherwise -> Nothing

-- | Why a publish cannot be sent on this connection, if it cannot. A message
-- that carries a Topic Alias fails with 'TopicAliasNotAllowed', because the
-- engine assigns topic aliases itself (see 'wirePublish'). A QoS
-- above the server's Maximum QoS fails with 'QoSNotSupported' (v5
-- [MQTT-3.2.2-11]); Retain set while the server's Retain Available is 0 fails
-- with 'RetainNotSupported' (v5 [MQTT-3.2.2-14]); otherwise 'checkOutbound'
-- decides. On 3.1.1 neither limit exists. The PUBLISH is checked under a
-- placeholder identifier for QoS 1 and 2, because no encode error and no size
-- depends on the identifier's value.
--
-- The PUBLISH checked here carries no topic alias. 'wirePublish' checks the
-- aliased one again when it is written.
publishRefusal :: Engine -> Message -> Maybe LocalError
publishRefusal engine message
  | isJust (propTopicAlias (messageProperties message)) = Just TopicAliasNotAllowed
  | Just err <- limitRefusal engine message = Just err
  | otherwise =
      checkOutbound
        engine
        ( PublishPacket
            Publish
              { publishDup = False
              , publishPacketId =
                  if messageQoS message == AtMostOnce then Nothing else Just (PacketId 1)
              , publishMessage = message
              }
        )

-- | Why this connection's CONNACK forbids a message's QoS or Retain flag, if
-- it does. A QoS above the server's Maximum QoS fails with 'QoSNotSupported'
-- (v5 [MQTT-3.2.2-11]); Retain set while Retain Available is 0 fails with
-- 'RetainNotSupported' (v5 [MQTT-3.2.2-14]). Checked for a new publish and
-- for a resend, since a resumed session's CONNACK may allow less than the one
-- the PUBLISH was sent under. On 3.1.1 neither limit exists.
limitRefusal :: Engine -> Message -> Maybe LocalError
limitRefusal engine message
  | messageQoS message > negotiatedMaxQoS negotiated = Just QoSNotSupported
  | messageRetain message && not (negotiatedRetainAvailable negotiated) = Just RetainNotSupported
  | otherwise = Nothing
  where
    negotiated = engineNegotiated engine

-- | The PUBLISH to write for an alias-free one, with the outbound alias table
-- to keep once it is written, or why it cannot be written. The caller
-- commits the table only when it sends the PUBLISH, in the same step.
--
-- Topic aliases are assigned first come, first served, from 1 up to the
-- server's Topic Alias Maximum, and never evicted, so an alias is never 0
-- and never above that maximum (v5 [MQTT-3.3.2-8], [MQTT-3.3.2-9],
-- [MQTT-3.2.2-17]); with the maximum absent or 0, and on 3.1.1, no alias is
-- sent (v5 [MQTT-3.2.2-18]). The first PUBLISH on a topic that gets an alias
-- carries the topic and the alias, which defines the mapping; later ones
-- carry the alias and an empty topic (v5 §3.3.2.3.4). Once every alias is
-- taken, a new topic goes with its full name and no alias.
--
-- Each form is checked with 'checkOutbound', since the aliased PUBLISH is
-- the packet on the wire (v5 [MQTT-3.2.2-15]). The alias property makes a
-- PUBLISH larger, and for a short topic the alias-only form is larger too. A
-- form that does not fit falls back to the full topic with no alias, and no
-- new mapping; the fallback fails with 'checkOutbound''s error if it does
-- not fit either.
--
-- Message Expiry (v5 §3.3.2.3.3) is applied here too, since every outbound
-- PUBLISH is written through this function: when the request was made and
-- now, the message has been waiting on the client. The second argument is
-- the 'engineClock' when the request was made. A message with a Message
-- Expiry Interval is written with the interval minus the whole seconds
-- elapsed (see 'remainingExpiry'), as the server does when it forwards one
-- ([MQTT-3.3.2-6]). When nothing remains, the message has expired and is not
-- written: the result is 'MessageExpired'. A message with no interval never
-- expires. The caller keeps the message with its original interval.
wirePublish :: Engine -> Maybe MonoTime -> Publish -> Either LocalError (Publish, Map TopicName Word16)
wirePublish engine requested publish =
  case expiryInterval message of
    Nothing -> aliasFor engine publish
    Just interval
      | left <= 0 -> Left MessageExpired
      | otherwise -> aliasFor engine publish {publishMessage = withExpiry left message}
      where
        left = remainingExpiry engine requested interval
  where
    message = publishMessage publish

-- | The Message Expiry Interval of a message, if it has one.
expiryInterval :: Message -> Maybe Word32
expiryInterval = propMessageExpiryInterval . messageProperties

-- | The message with its Message Expiry Interval set to this many seconds.
-- The caller passes a value from 1 to the original interval.
withExpiry :: Integer -> Message -> Message
withExpiry seconds message =
  message
    { messageProperties =
        (messageProperties message) {propMessageExpiryInterval = Just (fromInteger seconds)}
    }

-- | The seconds left of a Message Expiry Interval for a request made at the
-- given time (v5 §3.3.2.3.3): the interval minus the whole seconds elapsed
-- since then, by 'engineClock'. Zero or less means the message has expired.
-- With no clock reading at either end, before the first 'Tick', the elapsed
-- time is 0 (plan Step 5). 'engineClock' is the time of the latest 'Tick',
-- so the elapsed time can be short by up to one tick interval.
remainingExpiry :: Engine -> Maybe MonoTime -> Word32 -> Integer
remainingExpiry engine requested interval =
  toInteger interval - toInteger (elapsedNanos `div` nanosPerSecond)
  where
    elapsedNanos =
      case (requested, engineClock engine) of
        (Just (MonoTime before), Just (MonoTime now)) | now >= before -> now - before
        _ -> 0

-- | The aliased form of a PUBLISH, as described for 'wirePublish'.
aliasFor :: Engine -> Publish -> Either LocalError (Publish, Map TopicName Word16)
aliasFor engine publish =
  case [candidate | candidate@(p, _) <- aliased, fits p] of
    candidate : _ -> Right candidate
    [] -> maybe (Right (publish, table)) Left (checkOutbound engine (PublishPacket publish))
  where
    table = engineAliasSend engine
    message = publishMessage publish
    topic = messageTopic message
    aliasMax = negotiatedSendAliasMax (engineNegotiated engine)
    next = Map.size table + 1

    aliased
      | engineVersion engine /= MQTT50 = []
      | Just alias <- Map.lookup topic table = [(withAlias alias (TopicName ""), table)]
      | next <= fromIntegral aliasMax =
          let alias = fromIntegral next
           in [(withAlias alias topic, Map.insert topic alias table)]
      | otherwise = []

    withAlias alias name =
      publish
        { publishMessage =
            message
              { messageTopic = name
              , messageProperties = (messageProperties message) {propTopicAlias = Just alias}
              }
        }

    fits p = isNothing (checkOutbound engine (PublishPacket p))

-- | Publish an application message (plan §5.2).
--
-- QoS 0 is written once with DUP=0 and no packet identifier, and the request
-- completes with 'PublishSent' (v3 [MQTT-4.3.1-1], [MQTT-2.3.1-5],
-- [MQTT-3.3.1-2]). QoS 1 and 2 take an unused packet identifier and are
-- written with DUP=0; the request completes when the flow ends (v3
-- [MQTT-4.3.2-1], [MQTT-4.3.3-1], [MQTT-2.3.1-2]).
--
-- A message the server said it cannot take is refused locally and nothing is
-- sent (see 'publishRefusal'): 'QoSNotSupported', 'RetainNotSupported',
-- 'PacketTooLarge', or 'InvalidRequest' for a PUBLISH the codec cannot
-- encode. So is one that carries its own Topic Alias, with
-- 'TopicAliasNotAllowed'. The PUBLISH written takes a topic alias when the
-- server allows them (see 'wirePublish').
--
-- A QoS 1 or 2 publish waits in 'engineWaiting' while the send quota is 0
-- (v5 [MQTT-4.9.0-2]), while an earlier publish or resend is still waiting,
-- so that publishes go out in request order (v5 [MQTT-4.6.0-1]), or while no
-- packet identifier is free. A waiting SUBSCRIBE or UNSUBSCRIBE does not hold
-- it back. QoS 0 is not limited by the quota and never waits.
--
-- Not covered by plan §8 (reported as a question): a publish while not
-- 'Connected' fails with 'NotConnected'.
--
-- The request is stamped with 'engineClock' for Message Expiry (see
-- 'wirePublish'). QoS 0 is written in this step, so its elapsed time is 0
-- and the interval goes out unchanged; the same rule as for QoS 1 and 2
-- makes an interval of 0 expire at once, with 'MessageExpired' and nothing
-- sent.
startPublish :: RequestId -> Message -> Engine -> (Engine, [Output])
startPublish requestId message engine
  | engineConnState engine /= Connected =
      (engine, [Complete requestId (LocalFailure NotConnected)])
  | Just err <- publishRefusal engine message =
      (engine, [Complete requestId (LocalFailure err)])
  | messageQoS message == AtMostOnce =
      case wirePublish engine requested Publish {publishDup = False, publishPacketId = Nothing, publishMessage = message} of
        Left err -> (engine, [Complete requestId (LocalFailure err)])
        Right (wire, aliases) ->
          ( stamp engine {engineAliasSend = aliases}
          , [Send (PublishPacket wire), Complete requestId PublishSent]
          )
  | publishOpen engine
  , not (any isWaitingPublish (engineWaiting engine))
  , Just packetId <- allocatePacketId engine =
      sendTracked requestId message requested packetId engine
  | otherwise =
      ( engine {engineWaiting = engineWaiting engine Seq.|> WaitingPublish requestId message requested}
      , []
      )
  where
    requested = engineClock engine

-- | Write a new QoS 1 or 2 PUBLISH under the given packet identifier and track
-- it in 'engineInFlight', in send order (v3 [MQTT-4.6.0-1]). DUP is 0 on the
-- first send; only the session-resume resend sets it (plan §5.2; v3
-- [MQTT-3.3.1-1], [MQTT-3.3.1-3]). The PUBLISH takes a unit of the send quota
-- (v5 [MQTT-4.9.0-2]).
--
-- The PUBLISH written may carry a topic alias (see 'wirePublish'); the one
-- kept in 'engineInFlight' does not, because aliases do not outlive the
-- connection (v5 [MQTT-3.3.2-7]) and a resend is aliased afresh. The caller
-- has checked the alias-free PUBLISH, and 'wirePublish' falls back to it, so
-- the error branch is reached only for a message that has expired (see
-- 'wirePublish'): it answers the request with 'MessageExpired', sends
-- nothing, and leaves the packet identifier free.
--
-- The 'MonoTime' is when the request was made; the in-flight message keeps
-- it, so that a resend after a resumed session is aged from the same time.
sendTracked :: RequestId -> Message -> Maybe MonoTime -> PacketId -> Engine -> (Engine, [Output])
sendTracked requestId message requested packetId engine =
  case wirePublish engine requested publish of
    Left err -> (engine, [Complete requestId (LocalFailure err)])
    Right (wire, aliases) ->
      ( stamp
          (takeQuota packetId engine)
            { engineInUse = Set.insert packetId (engineInUse engine)
            , engineInFlight = engineInFlight engine Seq.|> inFlight
            , engineAliasSend = aliases
            }
      , [Send (PublishPacket wire)]
      )
  where
    publish =
      Publish
        { publishDup = False
        , publishPacketId = Just packetId
        , publishMessage = message
        }
    inFlight =
      case messageQoS message of
        ExactlyOnce -> AwaitingPubrec requestId packetId publish requested
        _ -> AwaitingPuback requestId packetId publish requested

-- | Send what can go out now, while the engine is 'Connected': first the
-- resends of a resumed session that the send quota covers, in send order
-- (see 'resumeSession'), then the requests in 'engineWaiting'.
drainWaiting :: Engine -> (Engine, [Output])
drainWaiting engine
  | engineConnState engine == Connected = andThen drainQueue (drainResends engine)
  | otherwise = (engine, [])

-- | Resend the PUBLISHes of a resumed session that are still waiting, oldest
-- first, while the send quota is not 0 (v5 [MQTT-4.9.0-2], [MQTT-4.6.0-1]).
drainResends :: Engine -> (Engine, [Output])
drainResends engine
  | engineQuota engine > 0
  , Just inFlight <- pendingResend engine =
      andThen drainResends (resendPublish inFlight engine)
  | otherwise = (engine, [])

-- | Send the requests in 'engineWaiting' that may go out now, in request
-- order within each kind.
--
-- Publishes keep their order among themselves (v5 [MQTT-4.6.0-1]), and
-- SUBSCRIBEs and UNSUBSCRIBEs keep theirs, but neither kind holds back the
-- other: a publish waiting for the send quota does not delay a SUBSCRIBE (v5
-- [MQTT-4.9.0-3], [MQTT-3.3.4-8]). So the queue is walked from the front; a
-- request is skipped, and stays, when its kind is blocked, which for a
-- publish means the quota is 0, a resend is waiting, or an earlier publish
-- stayed; for a SUBSCRIBE or UNSUBSCRIBE, that an earlier one stayed. The
-- walk stops when no packet identifier is free.
--
-- A request is checked again against this connection's limits when it
-- leaves the queue, since it may have been queued on an earlier connection
-- whose CONNACK allowed more (see 'waitingRefusal'). One that fails the check
-- is answered with the error and nothing is sent.
--
-- A publish is aged when it leaves the queue (v5 §3.3.2.3.3; see
-- 'wirePublish'): one whose Message Expiry Interval has run out while it
-- waited is answered with 'MessageExpired' and dropped, nothing is sent, and
-- the packet identifier picked for it stays free. One still alive goes out
-- with the seconds it has left.
drainQueue :: Engine -> (Engine, [Output])
drainQueue engine = go Seq.empty (engineWaiting engine) False False engine
  where
    go :: Seq Waiting -> Seq Waiting -> Bool -> Bool -> Engine -> (Engine, [Output])
    go kept queue publishBlocked requestBlocked e =
      case queue of
        Seq.Empty -> (e {engineWaiting = kept}, [])
        request Seq.:<| rest
          | blocked ->
              go
                (kept Seq.|> request)
                rest
                (publishBlocked || isPublish)
                (requestBlocked || not isPublish)
                e
          | Just err <- waitingRefusal e request ->
              andThen
                (go kept rest publishBlocked requestBlocked)
                (e, [Complete (waitingRequestId request) (LocalFailure err)])
          | Just packetId <- allocatePacketId e ->
              andThen (go kept rest publishBlocked requestBlocked) (sendWaiting request packetId e)
          | otherwise -> (e {engineWaiting = kept Seq.>< queue}, [])
          where
            isPublish = isWaitingPublish request
            blocked
              | isPublish = publishBlocked || not (publishOpen e)
              | otherwise = requestBlocked

-- | Why a waiting request cannot be sent on this connection, if it cannot
-- (see 'publishRefusal' and 'checkOutbound').
waitingRefusal :: Engine -> Waiting -> Maybe LocalError
waitingRefusal engine request =
  case request of
    WaitingPublish _ message _ -> publishRefusal engine message
    _ -> checkOutbound engine (waitingPacket request (PacketId 1))

-- | The packet a waiting request is sent as, under the given identifier.
waitingPacket :: Waiting -> PacketId -> Packet
waitingPacket request packetId =
  case request of
    WaitingPublish _ message _ ->
      PublishPacket
        Publish
          { publishDup = False
          , publishPacketId = Just packetId
          , publishMessage = message
          }
    WaitingSubscribe _ subscriptions properties ->
      subscribePacket subscriptions properties packetId
    WaitingUnsubscribe _ filters properties ->
      unsubscribePacket filters properties packetId

-- | Whether a waiting request is a publish.
isWaitingPublish :: Waiting -> Bool
isWaitingPublish WaitingPublish {} = True
isWaitingPublish _ = False

-- | Send a waiting request under the given packet identifier.
sendWaiting :: Waiting -> PacketId -> Engine -> (Engine, [Output])
sendWaiting request packetId engine =
  case request of
    WaitingPublish requestId message requested -> sendTracked requestId message requested packetId engine
    WaitingSubscribe requestId subscriptions _ ->
      sendSubRequest
        (AwaitingSuback requestId packetId (length subscriptions))
        (waitingPacket request packetId)
        engine
    WaitingUnsubscribe requestId filters _ ->
      sendSubRequest
        (AwaitingUnsuback requestId packetId (length filters))
        (waitingPacket request packetId)
        engine

-- | Subscribe or unsubscribe (plan §5.3). The request takes an unused packet
-- identifier (v3 [MQTT-2.3.1-1], [MQTT-2.3.1-2]), the packet is written, and
-- the request waits in 'engineSubRequests' for SUBACK or UNSUBACK.
--
-- While not 'Connected' the request fails with 'NotConnected', as a publish
-- does. A packet the codec cannot encode for the connection's protocol
-- version, such as a 3.1.1 SUBSCRIBE with No Local, a 5.0 shared
-- subscription with No Local (v5 [MQTT-3.8.3-4]), or a Subscription
-- Identifier of 0, above 268,435,455 or given more than once (v5
-- §3.8.2.1.2), fails with 'InvalidRequest', and one above the server's
-- Maximum Packet Size with 'PacketTooLarge' (v5 [MQTT-3.2.2-15]); nothing is
-- sent (see 'checkOutbound').
--
-- The CONNACK's Wildcard Subscription Available, Subscription Identifiers
-- Available and Shared Subscription Available do not refuse anything here.
-- The specification puts no MUST NOT on the client for them: it makes such
-- a SUBSCRIBE a Protocol Error for the server, which answers with SUBACK or
-- DISCONNECT 0xA2, 0xA1 or 0x9E (v5 §3.2.2.3.11 to §3.2.2.3.13), so the
-- SUBSCRIBE is sent and the server decides (plan Step 4).
--
-- The send quota never delays a SUBSCRIBE or UNSUBSCRIBE (v5 [MQTT-4.9.0-3],
-- [MQTT-3.3.4-8]), and neither does a waiting publish. Not covered by plan §8
-- (reported as a question): with no free packet identifier, or with an
-- earlier SUBSCRIBE or UNSUBSCRIBE still waiting, the request waits in
-- 'engineWaiting'.
startRequest :: RequestId -> (PacketId -> Packet) -> Waiting -> Engine -> (Engine, [Output])
startRequest requestId build request engine
  | engineConnState engine /= Connected =
      (engine, [Complete requestId (LocalFailure NotConnected)])
  | Just err <- checkOutbound engine (build (PacketId 1)) =
      (engine, [Complete requestId (LocalFailure err)])
  | all isWaitingPublish (engineWaiting engine)
  , Just packetId <- allocatePacketId engine =
      sendWaiting request packetId engine
  | otherwise =
      (engine {engineWaiting = engineWaiting engine Seq.|> request}, [])

-- | Write a SUBSCRIBE or UNSUBSCRIBE and track it in 'engineSubRequests', in
-- send order. Its packet identifier stays in use until the acknowledgement
-- arrives (v3 [MQTT-2.3.1-3]).
sendSubRequest :: SubRequest -> Packet -> Engine -> (Engine, [Output])
sendSubRequest subRequest packet engine =
  ( stamp
      engine
        { engineInUse = Set.insert (subRequestPacketId subRequest) (engineInUse engine)
        , engineSubRequests = engineSubRequests engine Seq.|> subRequest
        }
  , [Send packet]
  )

-- | A SUBSCRIBE packet (v3 §3.8).
subscribePacket :: NonEmpty Subscription -> Properties -> PacketId -> Packet
subscribePacket subscriptions properties packetId =
  SubscribePacket
    Subscribe
      { subscribePacketId = packetId
      , subscribeProperties = properties
      , subscribeSubscriptions = subscriptions
      }

-- | An UNSUBSCRIBE packet (v3 §3.10).
unsubscribePacket :: NonEmpty SubscriptionFilter -> Properties -> PacketId -> Packet
unsubscribePacket filters properties packetId =
  UnsubscribePacket
    Unsubscribe
      { unsubscribePacketId = packetId
      , unsubscribeProperties = properties
      , unsubscribeFilters = filters
      }

-- | SUBACK answers the SUBSCRIBE with the same packet identifier (plan §5.3;
-- v3 [MQTT-3.8.4-2], [MQTT-2.3.1-7]) and frees that identifier. The request
-- completes with the SUBACK's reason codes, one per filter in the
-- SUBSCRIBE's order (v3 [MQTT-3.8.4-5], [MQTT-3.9.3-1]; v5 [MQTT-3.9.3-1],
-- [MQTT-3.9.3-2]). The codes pass through as received, failures such as
-- 0x8F (Topic Filter invalid) included.
--
-- A SUBACK whose number of reason codes differs from the number of filters
-- in the SUBSCRIBE is a Protocol Error (plan §5.3): on 5.0 DISCONNECT 0x82
-- goes first, on 3.1.1 the connection closes without a packet (see
-- 'closeProtocolError').
--
-- Not covered by plan §8 (reported as a question): a SUBACK that matches no
-- pending SUBSCRIBE, including one whose identifier belongs to a pending
-- UNSUBSCRIBE, is ignored.
receiveSubAck :: SubAck -> Engine -> (Engine, [Output])
receiveSubAck subAck engine =
  case findSubRequest (subAckPacketId subAck) engine of
    Just (index, AwaitingSuback requestId packetId filters)
      | length reasons /= filters ->
          protocolError (reasonCountDetail "SUBACK" filters reasons) engine
      | otherwise ->
          finishSubRequest index packetId requestId (SubscribeResult reasons) engine
    _ -> (engine, [])
  where
    reasons = subAckReasons subAck

-- | UNSUBACK answers the UNSUBSCRIBE with the same packet identifier (plan
-- §5.3; v3 [MQTT-3.10.4-4], [MQTT-2.3.1-7]; v5 [MQTT-3.10.4-4]) and frees
-- that identifier.
--
-- On 5.0 the request completes with one reason code per filter, in the
-- UNSUBSCRIBE's order (v5 [MQTT-3.11.3-1]), and a different number of codes is
-- a Protocol Error, answered with DISCONNECT 0x82 (plan §5.3). A 3.1.1
-- UNSUBACK has no payload (v3 §3.11.3), so the request completes with no
-- codes; one that carries codes, which the decoder never produces, is a
-- Protocol Error and closes without a packet.
--
-- Not covered by plan §8 (reported as a question): an UNSUBACK that matches
-- no pending UNSUBSCRIBE is ignored.
receiveUnsubAck :: UnsubAck -> Engine -> (Engine, [Output])
receiveUnsubAck unsubAck engine =
  case findSubRequest (unsubAckPacketId unsubAck) engine of
    Just (index, AwaitingUnsuback requestId packetId filters)
      | length reasons /= expected filters ->
          protocolError (reasonCountDetail "UNSUBACK" (expected filters) reasons) engine
      | otherwise ->
          finishSubRequest index packetId requestId (UnsubscribeResult reasons) engine
    _ -> (engine, [])
  where
    reasons = unsubAckReasons unsubAck
    expected filters = case engineVersion engine of
      MQTT311 -> 0
      MQTT50 -> filters

-- | The detail of a Protocol Error for an acknowledgement with the wrong
-- number of reason codes.
reasonCountDetail :: Text -> Int -> [ReasonCode] -> Text
reasonCountDetail packet expected reasons =
  packet
    <> " has "
    <> Text.pack (show (length reasons))
    <> " reason codes for "
    <> Text.pack (show expected)
    <> " Topic Filters"

-- | The pending SUBSCRIBE or UNSUBSCRIBE with this packet identifier, and its
-- index.
findSubRequest :: PacketId -> Engine -> Maybe (Int, SubRequest)
findSubRequest packetId engine = do
  index <- Seq.findIndexL ((== packetId) . subRequestPacketId) (engineSubRequests engine)
  subRequest <- Seq.lookup index (engineSubRequests engine)
  pure (index, subRequest)

-- | Drop an answered SUBSCRIBE or UNSUBSCRIBE, free its packet identifier,
-- answer its request, then send any requests that were waiting for an
-- identifier.
finishSubRequest :: Int -> PacketId -> RequestId -> Outcome -> Engine -> (Engine, [Output])
finishSubRequest index packetId requestId outcome engine =
  andThen
    drainWaiting
    ( engine
        { engineSubRequests = Seq.deleteAt index (engineSubRequests engine)
        , engineInUse = Set.delete packetId (engineInUse engine)
        }
    , [Complete requestId outcome]
    )

-- | Fail every SUBSCRIBE and UNSUBSCRIBE request, pending or waiting, with
-- 'NotConnected', in send order and then request order, and free their packet
-- identifiers. Called when the connection closes. Waiting publishes stay.
--
-- A re-authentication still running fails with 'NotConnected' too, after
-- them, and the exchange ends: it belongs to the connection (v5 §4.12.1).
--
-- Not covered by plan §8 (reported as a question). The reasoning: these
-- requests are not part of the client's session state (v3 §3.1.2.4), they are
-- never resent (plan §5.1; v3 [MQTT-4.4.0-1]), and the answer to one sent on
-- a closed connection cannot arrive on a later one.
abandonSubRequests :: Engine -> (Engine, [Output])
abandonSubRequests engine =
  ( engine
      { engineSubRequests = Seq.empty
      , engineInUse = foldr (Set.delete . subRequestPacketId) (engineInUse engine) pending
      , engineWaiting = publishes
      , engineAuthExchange = NoExchange
      , engineAuthPending = False
      }
  , [Complete (subRequestId r) (LocalFailure NotConnected) | r <- toList pending]
      ++ [Complete (waitingRequestId w) (LocalFailure NotConnected) | w <- toList others]
      ++ [ Complete requestId (LocalFailure NotConnected)
         | ReauthExchange requestId <- [engineAuthExchange engine]
         ]
  )
  where
    pending = engineSubRequests engine
    (publishes, others) = Seq.partition isWaitingPublish (engineWaiting engine)

-- | The application request a pending SUBSCRIBE or UNSUBSCRIBE belongs to.
subRequestId :: SubRequest -> RequestId
subRequestId (AwaitingSuback requestId _ _) = requestId
subRequestId (AwaitingUnsuback requestId _ _) = requestId

-- | The packet identifier of a pending SUBSCRIBE or UNSUBSCRIBE.
subRequestPacketId :: SubRequest -> PacketId
subRequestPacketId (AwaitingSuback _ packetId _) = packetId
subRequestPacketId (AwaitingUnsuback _ packetId _) = packetId

-- | The application request a waiting request belongs to.
waitingRequestId :: Waiting -> RequestId
waitingRequestId (WaitingPublish requestId _ _) = requestId
waitingRequestId (WaitingSubscribe requestId _ _) = requestId
waitingRequestId (WaitingUnsubscribe requestId _ _) = requestId

-- | The lowest packet identifier not in 'engineInUse'. Never 0 (v3
-- [MQTT-2.3.1-1]) and never one in use (v3 [MQTT-2.3.1-2]). 'Nothing' when
-- all 65,535 are in use.
allocatePacketId :: Engine -> Maybe PacketId
allocatePacketId engine = go 1 (map getPacketId (Set.toAscList (engineInUse engine)))
  where
    go :: Word16 -> [Word16] -> Maybe PacketId
    go candidate [] = Just (PacketId candidate)
    go candidate (used : rest)
      | used < candidate = go candidate rest
      | used > candidate = Just (PacketId candidate)
      | candidate == maxBound = Nothing
      | otherwise = go (candidate + 1) rest

-- | An inbound PUBLISH (v3 §3.3.4, §4.3; plan §5.2).
--
-- QoS 0 is delivered with no acknowledgement. QoS 1 and new QoS 2 messages
-- are delivered and their PUBACK or PUBREC waits in 'engineAckQueue' for
-- 'Enqueued', so acknowledgements go out in receive order (plan §5.2; v3
-- [MQTT-4.6.0-2], [MQTT-4.6.0-3]). A QoS 2 PUBLISH whose identifier is still
-- in 'engineInboundQoS2' gets PUBREC again, in its place in the queue, and is
-- not delivered a second time (plan §5.2; v3 [MQTT-4.3.3-2]). A QoS 1 PUBLISH
-- is always a new publication (v3 [MQTT-4.3.2-2]). The inbound DUP flag is
-- ignored (v3 §3.3.1.1).
--
-- Each QoS 1 and 2 PUBLISH counts against our Receive Maximum from its
-- arrival until its PUBACK or PUBCOMP is sent (v5 §3.3.4, [MQTT-3.3.4-9]);
-- a QoS 2 PUBLISH whose identifier already counts is not counted again. One
-- that would take the count above our Receive Maximum is not delivered: the
-- client sends DISCONNECT 0x93, Receive Maximum exceeded, and closes (v5
-- §4.13; see 'closeProtocolError'). The count is per connection (v5 §4.9).
-- On 3.1.1 our Receive Maximum is 65,535, as many as there are identifiers,
-- so it is never exceeded.
--
-- A topic alias is resolved first (see 'resolveAlias'). The message is
-- delivered with its topic and without the alias property; an invalid alias
-- closes the connection.
--
-- With 'configCheckPayloadFormat' on, a 5.0 PUBLISH whose Payload Format
-- Indicator is 1 and whose payload is not well-formed UTF-8 is not
-- delivered: the client sends DISCONNECT 0x99, Payload format invalid, and
-- closes (v5 §3.3.2.3.2, where the receiver MAY validate; v5 §4.13; see
-- 'closeProtocolError'). With it off, which is the default, the payload is
-- delivered unchecked. A 3.1.1 PUBLISH has no properties, so it is never
-- checked.
receivePublish :: Config -> Publish -> Engine -> (Engine, [Output])
receivePublish config publish engine
  | configCheckPayloadFormat config
  , engineVersion engine == MQTT50
  , propPayloadFormatIndicator (messageProperties message) == Just 1
  , Left _ <- Text.decodeUtf8' (getPayload (messagePayload message)) =
      closeProtocolError
        reasonPayloadFormatInvalid
        "PUBLISH with Payload Format Indicator 1 and a payload that is not UTF-8"
        engine
  | otherwise =
      case resolveAlias message engine of
        Left (code, detail) -> closeProtocolError code detail engine
        Right (resolved, engine') -> acceptPublish (publishPacketId publish) resolved engine'
  where
    message = publishMessage publish

-- | Resolve the topic alias of an inbound PUBLISH (v5 §3.3.2.3.4, §3.3.4):
-- the message to deliver, with its topic and without the Topic Alias
-- property, and the engine with the alias mapping updated; or the reason
-- code and detail to close with.
--
-- * An alias of 0, or above our Topic Alias Maximum from the CONNECT (0 when
--   absent), is Topic Alias invalid, 0x94 (v5 §3.3.4 rule 1; v5
--   [MQTT-3.3.2-8], [MQTT-3.1.2-26]). The codec already rejects an alias of 0
--   as a Protocol Error when decoding, so that case reaches the engine only
--   as 'Malformed'.
-- * An alias with an empty topic uses the topic it is mapped to; with no
--   mapping it is a Protocol Error, 0x82 (v5 §3.3.4 rules 2a and 3a).
-- * An alias with a topic defines or redefines the mapping and the topic is
--   used (v5 §3.3.4 rules 2b and 3b). Every alias from 1 to our maximum is
--   accepted (v5 [MQTT-3.3.2-10]).
-- * An empty topic with no alias is a Protocol Error, 0x82 (v5 §3.3.2.1). The
--   codec rejects it too.
--
-- Mappings are per connection: 'startConnect' clears them (v5
-- [MQTT-3.3.2-7]).
resolveAlias :: Message -> Engine -> Either (ReasonCode, Text) (Message, Engine)
resolveAlias message engine =
  case propTopicAlias properties of
    Nothing
      | emptyTopic -> Left (reasonProtocolError, "empty Topic Name without a Topic Alias")
      | otherwise -> Right (message, engine)
    Just alias
      | alias == 0 || alias > negotiatedReceiveAliasMax (engineNegotiated engine) ->
          Left (reasonTopicAliasInvalid, "Topic Alias 0 or above our Topic Alias Maximum")
      | emptyTopic ->
          case Map.lookup alias table of
            Nothing -> Left (reasonProtocolError, "unknown Topic Alias with an empty Topic Name")
            Just topic -> Right (resolved topic, engine)
      | otherwise ->
          Right
            ( resolved (messageTopic message)
            , engine {engineAliasReceive = Map.insert alias (messageTopic message) table}
            )
  where
    properties = messageProperties message
    table = engineAliasReceive engine
    emptyTopic = getTopicName (messageTopic message) == ""
    resolved topic =
      message
        { messageTopic = topic
        , messageProperties = properties {propTopicAlias = Nothing}
        }

-- | Deliver and acknowledge an inbound PUBLISH whose topic is resolved (see
-- 'receivePublish').
acceptPublish :: Maybe PacketId -> Message -> Engine -> (Engine, [Output])
acceptPublish publishId message engine =
  case (messageQoS message, publishId) of
    (AtMostOnce, Nothing) -> (engine, [Deliver Nothing message])
    -- The decoder never produces these two (v3 [MQTT-2.3.1-1],
    -- [MQTT-2.3.1-5]).
    (AtMostOnce, Just _) ->
      protocolError "QoS 0 PUBLISH with a packet identifier" engine
    (_, Nothing) ->
      protocolError "QoS 1 or 2 PUBLISH without a packet identifier" engine
    (qos, Just packetId)
      | Set.member packetId unacked -> accept qos packetId engine
      | Set.size unacked >= fromIntegral (negotiatedReceiveQuota (engineNegotiated engine)) ->
          closeProtocolError
            reasonReceiveMaximumExceeded
            "more QoS 1 and 2 PUBLISHes unacknowledged than our Receive Maximum"
            engine
      | otherwise ->
          accept qos packetId engine {engineInboundUnacked = Set.insert packetId unacked}
  where
    unacked = engineInboundUnacked engine

    accept qos packetId e =
      case qos of
        ExactlyOnce
          | Set.member packetId (engineInboundQoS2 e) ->
              flushAcks (pending packetId ExactlyOnce False e)
          | otherwise ->
              ( pending
                  packetId
                  ExactlyOnce
                  True
                  e {engineInboundQoS2 = Set.insert packetId (engineInboundQoS2 e)}
              , [Deliver (Just packetId) message]
              )
        _ -> (pending packetId AtLeastOnce True e, [Deliver (Just packetId) message])

    pending packetId qos awaiting e =
      e
        { engineAckQueue =
            engineAckQueue e
              Seq.|> PendingAck
                { pendingPacketId = packetId
                , pendingQoS = qos
                , pendingAwaiting = awaiting
                }
        }

-- | An inbound message reached the delivery queue. Its acknowledgement is now
-- allowed, and every acknowledgement at the head of 'engineAckQueue' that is
-- no longer waiting goes out, in receive order (plan §5.2). The first waiting
-- entry with this identifier is the one released, since deliveries are
-- enqueued in the order they were emitted.
--
-- Not covered by plan §8 (reported as questions): 'Enqueued' with no waiting
-- entry, or while not 'Connected', is ignored.
stepEnqueued :: PacketId -> Engine -> (Engine, [Output])
stepEnqueued packetId engine
  | engineConnState engine == Connected
  , Just index <- Seq.findIndexL waitingFor queue =
      flushAcks engine {engineAckQueue = Seq.adjust' release index queue}
  | otherwise = (engine, [])
  where
    queue = engineAckQueue engine
    waitingFor p = pendingAwaiting p && pendingPacketId p == packetId
    release p = p {pendingAwaiting = False}

-- | Send the acknowledgements at the head of 'engineAckQueue' that no longer
-- wait for 'Enqueued': PUBACK for QoS 1, PUBREC for QoS 2 (v3 [MQTT-3.3.4-1]).
-- Stops at the first entry still waiting, so the order is the receive order.
-- A PUBACK ends the message's count against our Receive Maximum (see
-- 'receivePublish').
flushAcks :: Engine -> (Engine, [Output])
flushAcks engine = go (engineAckQueue engine) []
  where
    go (p Seq.:<| rest) sent
      | not (pendingAwaiting p) = go rest (p : sent)
    go queue sent =
      ( (if null sent then id else stamp)
          engine
            { engineAckQueue = queue
            , engineInboundUnacked =
                foldr Set.delete (engineInboundUnacked engine) [pendingPacketId p | p <- sent, pendingQoS p /= ExactlyOnce]
            }
      , reverse [Send (ackFor p) | p <- sent]
      )

    ackFor p =
      case pendingQoS p of
        ExactlyOnce -> PubRecPacket (successAck (pendingPacketId p))
        _ -> PubAckPacket (successAck (pendingPacketId p))

-- | PUBACK ends a QoS 1 flow and frees its packet identifier (v3 §4.3.2,
-- [MQTT-2.3.1-3]). The request completes with 'PublishAcknowledged'.
--
-- Not covered by plan §8 (reported as a question): a PUBACK that matches no
-- message awaiting PUBACK is ignored.
receivePubAck :: Ack -> Engine -> (Engine, [Output])
receivePubAck ack engine =
  case findInFlight (ackPacketId ack) engine of
    Just (_, AwaitingPuback requestId packetId _ _) ->
      finishInFlight packetId requestId (PublishAcknowledged (ackReason ack)) engine
    _ -> (engine, [])

-- | PUBREC moves a QoS 2 flow to its second half: the message becomes
-- 'AwaitingPubcomp' and moves to the back of 'engineInFlight', and PUBREL goes
-- out at once. So the entries awaiting PUBCOMP stay in PUBREC receive order,
-- and a resume resends the PUBRELs in that order (v3 [MQTT-4.3.3-1];
-- v5 [MQTT-4.6.0-4]). The move reorders no PUBLISH awaiting PUBACK or PUBREC,
-- which keep their send order (v5 [MQTT-4.6.0-1]). From here a resume resends
-- only the PUBREL, never the
-- PUBLISH (plan §5.2; v3 [MQTT-4.3.3-1]). On 5.0 a PUBREC reason of 0x80 or
-- more ends the message with 'PublishRejected' and frees its identifier (plan
-- §5.2; v5 §4.3.3); a 3.1.1 PUBREC always carries 0x00.
--
-- Not covered by plan §8 (reported as a question): a PUBREC that matches no
-- message awaiting PUBREC, including a repeated one, is ignored.
receivePubRec :: Ack -> Engine -> (Engine, [Output])
receivePubRec ack engine =
  case findInFlight (ackPacketId ack) engine of
    Just (index, AwaitingPubrec requestId packetId _ _)
      | getReasonCode (ackReason ack) >= 0x80 ->
          finishInFlight packetId requestId (PublishRejected (ackReason ack)) engine
      | otherwise ->
          ( stamp
              engine
                { engineInFlight =
                    Seq.deleteAt index (engineInFlight engine) Seq.|> AwaitingPubcomp requestId packetId
                }
          , [Send (PubRelPacket (successAck packetId))]
          )
    _ -> (engine, [])

-- | PUBREL ends an inbound QoS 2 flow: the identifier leaves
-- 'engineInboundQoS2', so a later PUBLISH with it is a new publication, and
-- PUBCOMP goes out (v3 [MQTT-4.3.3-2]). An unknown identifier is answered with
-- PUBCOMP too (plan §8, "PUBREL for an unknown packet ID"; v5
-- [MQTT-4.3.3-11]): on 5.0 with reason 0x92, Packet Identifier not found (v5
-- §3.7.2.1), and on 3.1.1, which has no reason code, the plain PUBCOMP.
-- PUBCOMP is not held behind 'engineAckQueue': v3 §4.6 sets no order for it.
-- The PUBCOMP ends the message's count against our Receive Maximum (see
-- 'receivePublish').
receivePubRel :: Ack -> Engine -> (Engine, [Output])
receivePubRel ack engine =
  ( stamp
      engine
        { engineInboundQoS2 = Set.delete packetId (engineInboundQoS2 engine)
        , engineInboundUnacked = Set.delete packetId (engineInboundUnacked engine)
        }
  , [Send (PubCompPacket (successAck packetId) {ackReason = reason})]
  )
  where
    packetId = ackPacketId ack
    known = Set.member packetId (engineInboundQoS2 engine)
    reason
      | not known && engineVersion engine == MQTT50 = reasonPacketIdentifierNotFound
      | otherwise = reasonSuccess

-- | PUBCOMP ends an outbound QoS 2 flow and frees its packet identifier (v3
-- §4.3.3, [MQTT-2.3.1-3]). The request completes with 'PublishAcknowledged'.
--
-- Not covered by plan §8 (reported as a question): a PUBCOMP that matches no
-- message awaiting PUBCOMP is ignored.
receivePubComp :: Ack -> Engine -> (Engine, [Output])
receivePubComp ack engine =
  case findInFlight (ackPacketId ack) engine of
    Just (_, AwaitingPubcomp requestId packetId) ->
      finishInFlight packetId requestId (PublishAcknowledged (ackReason ack)) engine
    _ -> (engine, [])

-- | The in-flight message with this packet identifier, and its index.
findInFlight :: PacketId -> Engine -> Maybe (Int, InFlight)
findInFlight packetId engine = do
  index <- Seq.findIndexL ((== packetId) . inFlightPacketId) (engineInFlight engine)
  inFlight <- Seq.lookup index (engineInFlight engine)
  pure (index, inFlight)

-- | End an in-flight message (see 'endInFlight'), then send what was waiting
-- for its packet identifier or its unit of the send quota.
finishInFlight :: PacketId -> RequestId -> Outcome -> Engine -> (Engine, [Output])
finishInFlight packetId requestId outcome engine =
  andThen drainWaiting (endInFlight packetId requestId outcome engine)

-- | Drop an in-flight message, free its packet identifier, give back its unit
-- of the send quota if it holds one (see 'releaseQuota'), and answer its
-- request.
endInFlight :: PacketId -> RequestId -> Outcome -> Engine -> (Engine, [Output])
endInFlight packetId requestId outcome engine =
  ( (releaseQuota packetId engine)
      { engineInFlight = Seq.filter ((/= packetId) . inFlightPacketId) (engineInFlight engine)
      , engineInUse = Set.delete packetId (engineInUse engine)
      }
  , [Complete requestId outcome]
  )

-- | The packet identifier of an in-flight message.
inFlightPacketId :: InFlight -> PacketId
inFlightPacketId (AwaitingPuback _ packetId _ _) = packetId
inFlightPacketId (AwaitingPubrec _ packetId _ _) = packetId
inFlightPacketId (AwaitingPubcomp _ packetId) = packetId

-- | A PUBACK, PUBREC, PUBREL or PUBCOMP body with reason 0x00 and no
-- properties. The codec writes the full form on 5.0 (plan §8, short forms).
successAck :: PacketId -> Ack
successAck packetId =
  Ack
    { ackPacketId = packetId
    , ackReason = reasonSuccess
    , ackProperties = emptyProperties
    }

-- | Run a second step after a first, keeping the outputs in order.
andThen :: (Engine -> (Engine, [Output])) -> (Engine, [Output]) -> (Engine, [Output])
andThen next (engine, outputs) =
  let (engine', outputs') = next engine
   in (engine', outputs ++ outputs')

-- | Record a packet written now, for keep-alive: 'engineLastSent' takes the
-- latest 'Tick' time (see 'step').
stamp :: Engine -> Engine
stamp engine = engine {engineLastSent = engineClock engine}

-- | Bytes that could not be decoded close the connection with the reason code
-- of their error class: 0x81 for Malformed Packet, 0x82 for Protocol Error,
-- 0x94 for an invalid Topic Alias
-- (v3 §4.8; v5 §4.13; plan §5.5). On a connected 5.0 connection DISCONNECT
-- with that code goes first (see 'closeProtocolError').
stepMalformed :: DecodeError -> Engine -> (Engine, [Output])
stepMalformed err engine
  | live engine =
      closeProtocolError (classReason (decodeErrorClass err)) (decodeErrorDetail err) engine
  | otherwise = (engine, [])
  where
    classReason MalformedPacket = reasonMalformedPacket
    classReason ProtocolError = reasonProtocolError
    classReason TopicAliasInvalid = reasonTopicAliasInvalid

-- | The reader found an inbound packet larger than our Maximum Packet Size
-- (v5 §3.1.2.11.4) and did not decode it. That is a Protocol Error: the
-- client sends DISCONNECT 0x95, Packet too large, and closes (v5 §4.13; see
-- 'closeProtocolError', which sends the DISCONNECT only on a connected 5.0
-- connection). 3.1.1 has no Maximum Packet Size, so the runtime never posts
-- 'Oversized' there; if it did, the connection would close without a packet.
stepOversized :: Engine -> (Engine, [Output])
stepOversized engine
  | live engine =
      closeProtocolError
        reasonPacketTooLarge
        "inbound packet larger than our Maximum Packet Size"
        engine
  | otherwise = (engine, [])

-- | Start a re-authentication (v5 §4.12.1). The request fails at once, with
-- nothing sent, when the connection is not 'Connected' ('NotConnected'), when
-- the CONNECT carried no Authentication Method ('NotAuthenticated'; v5
-- [MQTT-4.12.0-7]), or when an exchange is already running
-- ('AuthInProgress'). A 3.1.1 CONNECT has no properties, so on 3.1.1 the
-- request always fails with 'NotAuthenticated' and AUTH is never sent.
--
-- Otherwise AUTH goes out with the caller's properties, reason 0x19
-- (Re-authenticate) and the CONNECT's Authentication Method, which replaces
-- whatever method the caller put there (v5 [MQTT-4.12.1-1],
-- [MQTT-3.15.2-1]), and the exchange runs until the server's AUTH 0x00 (see
-- 'receiveAuth'). An AUTH the codec cannot encode, or one above the server's
-- Maximum Packet Size, fails with the error of 'checkOutbound' and is not
-- sent (v5 [MQTT-3.15.2-2], [MQTT-3.15.2-3]).
startReauth :: RequestId -> Auth -> Engine -> (Engine, [Output])
startReauth requestId auth engine
  | engineConnState engine /= Connected = failed NotConnected
  | Nothing <- method = failed NotAuthenticated
  | engineAuthExchange engine /= NoExchange = failed AuthInProgress
  | Just err <- checkOutbound engine packet = failed err
  | otherwise =
      ( stamp engine {engineAuthExchange = ReauthExchange requestId, engineAuthPending = False}
      , [Send packet]
      )
  where
    method = negotiatedAuthMethod (engineNegotiated engine)
    packet = AuthPacket (authWith reasonReAuthenticate method auth)
    failed err = (engine, [Complete requestId (LocalFailure err)])

-- | The AUTH with this reason code and Authentication Method, and the other
-- properties of the given one.
authWith :: ReasonCode -> Maybe Text -> Auth -> Auth
authWith reason method auth =
  Auth
    { authReason = reason
    , authProperties = (authProperties auth) {propAuthenticationMethod = method}
    }

-- | An AUTH from the server (v5 §3.15, §4.12).
--
-- It is a Protocol Error, closed through 'protocolError' (DISCONNECT 0x82
-- first on a connected 5.0 connection, nothing before CONNACK), when:
--
-- * the CONNECT carried no Authentication Method (v5 [MQTT-4.12.0-6], §3.15);
--   this covers 3.1.1, whose CONNECT has no properties, though the codec
--   already rejects AUTH there;
-- * its Authentication Method differs from the CONNECT's, or is absent (v5
--   [MQTT-4.12.0-5]);
-- * no exchange is running: AUTH belongs only to the exchange before CONNACK
--   and to a re-authentication (v5 §4.12, §4.12.1);
-- * it does not fit the exchange: before CONNACK only 0x18 (Continue
--   authentication) may come (v5 [MQTT-4.12.0-2]); during a
--   re-authentication 0x18 or 0x00 (Success) (v5 §4.12.1); and none while the
--   handler is still answering the previous one, since the client replies to
--   each AUTH before the server sends the next (v5 §4.12). A failed
--   re-authentication closes the connection (v5 [MQTT-4.12.1-2]), and its
--   request fails with 'NotConnected' (see 'abandonSubRequests').
--
-- Otherwise AUTH 0x18 asks the runtime to run the authentication handler
-- ('AuthChallenge'); nothing is sent until 'AuthAnswer' or 'AuthFailed'
-- arrives. AUTH 0x00 ends a re-authentication: its request completes with
-- 'Reauthenticated' and the AUTH. Other packets flow as usual during the
-- exchange (v5 §4.12.1).
receiveAuth :: Auth -> Engine -> (Engine, [Output])
receiveAuth auth engine
  | Nothing <- method =
      protocolError "AUTH without an Authentication Method in CONNECT" engine
  | propAuthenticationMethod (authProperties auth) /= method =
      protocolError "AUTH with a different Authentication Method than CONNECT" engine
  | engineAuthPending engine =
      protocolError "AUTH while the previous one is still being answered" engine
  | otherwise =
      case (engineAuthExchange engine, getReasonCode (authReason auth)) of
        (NoExchange, _) ->
          protocolError "AUTH with no authentication exchange running" engine
        (_, 0x18) -> (engine {engineAuthPending = True}, [AuthChallenge auth])
        (ReauthExchange requestId, 0x00) ->
          ( engine {engineAuthExchange = NoExchange}
          , [Complete requestId (Reauthenticated auth)]
          )
        (ConnectExchange, _) ->
          protocolError "AUTH before CONNACK with a reason other than 0x18" engine
        (ReauthExchange _, _) ->
          protocolError "AUTH during re-authentication with a reason other than 0x00 or 0x18" engine
  where
    method = negotiatedAuthMethod (engineNegotiated engine)

-- | The authentication handler answered an 'AuthChallenge'. The answer goes
-- out as AUTH with reason 0x18, Continue authentication (v5 [MQTT-4.12.0-3]),
-- and the answer's properties.
--
-- The answer must carry the CONNECT's Authentication Method (v5
-- [MQTT-4.12.0-5]). One with another method, or none, is not sent: the
-- connection closes as a Protocol Error through 'protocolError' (0x82, with
-- DISCONNECT first on a connected 5.0 connection, nothing before CONNACK). An
-- answer the codec cannot encode, or one above the server's Maximum Packet
-- Size (v5 [MQTT-3.15.2-2], [MQTT-3.15.2-3]), cannot be sent either, and is
-- treated as a failed handler (see 'stepAuthFailed').
--
-- An answer with no challenge pending, after CONNACK has ended the exchange
-- or after the connection has closed, is ignored.
stepAuthAnswer :: Auth -> Engine -> (Engine, [Output])
stepAuthAnswer answer engine
  | not (awaitingAnswer engine) = (engine, [])
  | propAuthenticationMethod (authProperties answer) /= method =
      protocolError "authentication handler answered with a different Authentication Method" engine
  | Just err <- checkOutbound engine packet =
      stepAuthFailed ("authentication answer cannot be sent: " <> Text.pack (show err)) engine
  | otherwise = (stamp engine {engineAuthPending = False}, [Send packet])
  where
    method = negotiatedAuthMethod (engineNegotiated engine)
    packet = AuthPacket (authWith reasonContinueAuthentication method answer)

-- | The authentication handler failed. The connection closes with
-- 'ClosedAuthFailed'. The client may send DISCONNECT first (v5
-- [MQTT-4.12.0-4], [MQTT-4.12.1-2]): on a connected 5.0 connection, during a
-- re-authentication, it sends DISCONNECT with reason 0x80, Unspecified error (v5
-- §3.14.2.1, Table 3-10; 0x87, Not authorized, is sent by the Server only); before CONNACK it sends nothing, as nothing but
-- CONNECT and AUTH is sent there. The CONNECT or re-authentication request
-- fails with 'NotConnected' (see 'closeWith').
--
-- A failure with no challenge pending is ignored, as for 'stepAuthAnswer'.
stepAuthFailed :: Text -> Engine -> (Engine, [Output])
stepAuthFailed detail engine
  | not (awaitingAnswer engine) = (engine, [])
  | engineConnState engine == Connected =
      let (closed, outputs) = closeWith reason engine
       in (closed, Send (DisconnectPacket disconnect) : outputs)
  | otherwise = closeWith reason engine
  where
    reason = ClosedAuthFailed detail
    disconnect =
      Disconnect
        { disconnectReason = reasonUnspecifiedError
        , disconnectProperties = emptyProperties
        }

-- | Whether the engine waits for the authentication handler: an exchange is
-- running on an open connection and its 'AuthChallenge' is unanswered.
awaitingAnswer :: Engine -> Bool
awaitingAnswer engine =
  live engine
    && engineAuthExchange engine /= NoExchange
    && engineAuthPending engine

-- | Keep-alive (v3 §3.1.2.10; plan §5.1). Only a connected engine pings;
-- nothing but CONNECT is sent before CONNACK (plan §5.1). The CONNACK timeout
-- is enforced by the runtime ('Network.MQTT.Client.connect'), so a 'Tick'
-- while 'Connecting' only starts the keep-alive clock, when the CONNECT went
-- out before any 'Tick' (see 'tickKeepAlive').
--
-- First, in every state, each waiting publish whose Message Expiry Interval
-- has run out by this 'Tick' fails with 'MessageExpired' and leaves
-- 'engineWaiting' (see 'expireWaiting').
stepTick :: Config -> MonoTime -> Engine -> (Engine, [Output])
stepTick config now = andThen (tickKeepAlive config now) . expireWaiting

-- | Fail each waiting publish whose Message Expiry Interval has run out by
-- 'engineClock' (v5 §3.3.2.3.3; see 'remainingExpiry'), with 'MessageExpired',
-- in request order, and drop it from 'engineWaiting'. Without this, a publish
-- held back by the send quota would be answered only when the quota reopens
-- and it is drained. A publish with no time stamp (requested before the first
-- 'Tick') or no interval is kept. A waiting publish has no packet identifier,
-- so none is freed.
expireWaiting :: Engine -> (Engine, [Output])
expireWaiting engine =
  ( engine {engineWaiting = kept}
  , [Complete (waitingRequestId w) (LocalFailure MessageExpired) | w <- toList expired]
  )
  where
    (expired, kept) = Seq.partition hasExpired (engineWaiting engine)
    hasExpired (WaitingPublish _ message requested@(Just _))
      | Just interval <- expiryInterval message =
          remainingExpiry engine requested interval <= 0
    hasExpired _ = False

-- | The keep-alive part of 'stepTick'. PINGREQ goes out once the connection
-- has been silent for the Keep Alive less 'configPingLead', so that a 'Tick'
-- up to one lead late still sends it within the Keep Alive. This holds while
-- a PINGRESP is pending too: another PINGREQ goes out on the same schedule,
-- so the gap between packets sent never exceeds the Keep Alive, and the ping
-- timeout still runs from the first unanswered PINGREQ ('enginePingSent').
--
-- The clock starts with the first 'Tick' of the connection, whether it comes
-- while 'Connecting' or 'Connected'. A CONNECT sent before any 'Tick' has no
-- time stamp, so that first 'Tick' stamps 'engineLastSent'. The interval runs
-- from the CONNECT, not from the CONNACK: the interval between packets the
-- client sends must not exceed the Keep Alive (v3 [MQTT-3.1.2-23]; v5
-- §3.1.2.10), and the CONNECT is one of them. The ping timeout and PINGREQ
-- apply only once 'Connected', since nothing but CONNECT is sent before
-- CONNACK (plan §5.1).
tickKeepAlive :: Config -> MonoTime -> Engine -> (Engine, [Output])
tickKeepAlive config now engine
  -- A packet went out before the first 'Tick', so it has no time stamp;
  -- start the interval now, on any live connection.
  | live engine
  , isNothing (engineLastSent engine) =
      (engine {engineLastSent = Just now}, [])
  -- With an Authentication Method in the CONNECT, nothing but AUTH and
  -- DISCONNECT may be sent before CONNACK (v5 [MQTT-3.1.2-30]), so no PINGREQ
  -- can keep the interval. The connection is closed at the point a PINGREQ
  -- would have gone out, so the silence never reaches the Keep Alive (v5
  -- [MQTT-3.1.2-20]). A sent AUTH reply restarts the interval (see 'stamp').
  | not (live engine) = (engine, [])
  | engineConnState engine == Connecting
  , isJust (negotiatedAuthMethod (engineNegotiated engine)) =
      case engineLastSent engine of
        Just lastSent
          | interval > 0
          , elapsed lastSent >= due ->
              closeWith ClosedConnectSilence engine
        _ -> (engine, [])
  -- No PINGRESP within the configured timeout: close (v3 §3.1.2.10 SHOULD;
  -- plan §8, undefined PINGRESP timeout is configurable).
  | Just pingSent <- enginePingSent engine
  , elapsed pingSent >= configPingTimeout config =
      closeWith ClosedPingTimeout engine
  -- The interval between packets the client sends must not exceed the Keep
  -- Alive (v3 [MQTT-3.1.2-23]; v5 §3.1.2.10), so PINGREQ goes out
  -- 'configPingLead' before the interval ends: a 'Tick' comes at most one
  -- lead late, so it still falls within the interval. A value of 0 turns
  -- keep-alive off. While a PINGRESP is pending, PINGREQ goes out on the
  -- same schedule, since the rule does not pause for it; the ping timeout
  -- keeps the time of the first unanswered one.
  | Just lastSent <- engineLastSent engine
  , interval > 0
  , elapsed lastSent >= due =
      ( engine
          { engineLastSent = Just now
          , enginePingSent = Just (fromMaybe now (enginePingSent engine))
          }
      , [Send PingReqPacket]
      )
  | otherwise = (engine, [])
  where
    interval :: Word64
    interval = fromIntegral (negotiatedKeepAlive (engineNegotiated engine))

    -- Nanoseconds of silence after which PINGREQ is sent: the Keep Alive less
    -- the lead, or 0 when the lead is longer than the Keep Alive.
    due :: Word64
    due = period - min period (configPingLead config)
      where
        period = interval * nanosPerSecond

    elapsed :: MonoTime -> Word64
    elapsed (MonoTime before)
      | getMonoTime now >= before = getMonoTime now - before
      | otherwise = 0

-- | A transport failure closes the connection. The session state survives it
-- (v3 §4.8; plan §5.5).
stepTransportFailed :: IOError -> Engine -> (Engine, [Output])
stepTransportFailed err engine
  | live engine = closeWith (ClosedTransport err) engine
  | otherwise = (toIdle engine, [])

-- | Close as a Protocol Error, reason code 0x82 (see 'closeProtocolError').
protocolError :: Text -> Engine -> (Engine, [Output])
protocolError = closeProtocolError reasonProtocolError

-- | Close on a Malformed Packet or Protocol Error with the given reason code.
--
-- On a 5.0 connection that CONNACK has accepted, DISCONNECT with the same
-- reason code and no properties is sent first, in the same step, and then the
-- connection closes (v5 §4.13.1; plan §5.5). Nothing follows it: the engine is
-- 'Idle' afterwards, so it sends nothing more on this connection (v5
-- [MQTT-3.14.4-1], [MQTT-3.14.4-2]). Before CONNACK nothing but CONNECT is
-- sent (plan §5.1), so the connection closes without DISCONNECT. On MQTT
-- 3.1.1 the connection closes without a packet (v3 §4.8).
closeProtocolError :: ReasonCode -> Text -> Engine -> (Engine, [Output])
closeProtocolError code detail engine
  | engineVersion engine == MQTT50
  , engineConnState engine == Connected =
      let (closed, outputs) = closeWith reason engine
       in (closed, Send (DisconnectPacket disconnect) : outputs)
  | otherwise = closeWith reason engine
  where
    reason = ClosedProtocolError code detail
    disconnect =
      Disconnect
        { disconnectReason = code
        , disconnectProperties = emptyProperties
        }

-- | Close on a Protocol Error found in a CONNACK that has arrived. The CONNACK
-- is a packet, so on 5.0 the client SHOULD send DISCONNECT with reason 0x82
-- before closing (v5 §4.13.1). That is not sending before CONNACK, which plan
-- §5.1 forbids, because the CONNACK has arrived. On MQTT 3.1.1 the connection
-- closes without a packet (v3 §4.8).
closeConnAckError :: Text -> Engine -> (Engine, [Output])
closeConnAckError detail engine
  | engineVersion engine == MQTT50 =
      let (closed, outputs) = closeWith reason engine
       in (closed, Send (DisconnectPacket disconnect) : outputs)
  | otherwise = closeWith reason engine
  where
    code = reasonProtocolError
    reason = ClosedProtocolError code detail
    disconnect =
      Disconnect
        { disconnectReason = code
        , disconnectProperties = emptyProperties
        }

-- | Close the connection and return to 'Idle'. Session state is kept. A
-- CONNECT request still waiting for CONNACK fails with 'NotConnected', and so
-- does every SUBSCRIBE and UNSUBSCRIBE request (see 'abandonSubRequests').
closeWith :: CloseReason -> Engine -> (Engine, [Output])
closeWith reason engine =
  ( (toIdle (endSession abandoned)) {engineConnectRequest = Nothing}
  , [ Complete requestId (LocalFailure NotConnected)
    | Just requestId <- [engineConnectRequest engine]
    ]
      ++ failures
      ++ [Close reason]
  )
  where
    (abandoned, failures) = abandonSubRequests engine

-- | Return to 'Idle' with the keep-alive timers cleared.
toIdle :: Engine -> Engine
toIdle engine =
  (resetTimers engine)
    { engineConnState = Idle
    , engineAuthExchange = NoExchange
    , engineAuthPending = False
    }

-- | Clear the keep-alive timers.
resetTimers :: Engine -> Engine
resetTimers engine = engine {engineLastSent = Nothing, enginePingSent = Nothing}

-- | Whether a transport is open: 'Connecting' or 'Connected'.
live :: Engine -> Bool
live engine = engineConnState engine `elem` [Connecting, Connected]

-- | Limits before CONNECT: keep-alive off, no packet size limits, no topic
-- aliases, and the server's limits at their values for absent properties.
initialNegotiated :: Negotiated
initialNegotiated =
  Negotiated
    { negotiatedKeepAlive = 0
    , negotiatedSendMaxPacket = Nothing
    , negotiatedReceiveMaxPacket = Nothing
    , negotiatedSendAliasMax = 0
    , negotiatedReceiveAliasMax = 0
    , negotiatedMaxQoS = ExactlyOnce
    , negotiatedRetainAvailable = True
    , negotiatedWildcardAvailable = True
    , negotiatedSharedAvailable = True
    , negotiatedSubIdAvailable = True
    , negotiatedAuthMethod = Nothing
    , negotiatedReceiveQuota = defaultReceiveMaximum
    , negotiatedServerReceiveMax = defaultReceiveMaximum
    , negotiatedProblemInfoOff = False
    }

-- | Receive Maximum when the server sends none (v5 §3.2.2.3.3).
defaultReceiveMaximum :: Word16
defaultReceiveMaximum = 65535

-- | Nanoseconds in one second, for 'MonoTime' arithmetic.
nanosPerSecond :: Word64
nanosPerSecond = 1000000000

-- AuthExchange ----------------------------------------------------------------

-- | The enhanced authentication exchange in progress.
data AuthExchange
  = NoExchange
    -- ^ no exchange is running
  | ConnectExchange
    -- ^ the exchange that accompanies CONNECT
  | ReauthExchange RequestId
    -- ^ a re-authentication started by this request
  deriving stock (Eq, Show)

-- ConnState -------------------------------------------------------------------

-- | Connection lifecycle (plan §5.1).
data ConnState
  = Idle
    -- ^ no connection; a CONNECT request starts one
  | Connecting
    -- ^ CONNECT sent, CONNACK pending; nothing else is sent but AUTH during
    -- the enhanced authentication exchange (v5 [MQTT-3.1.2-30])
  | Connected
    -- ^ CONNACK accepted the connection
  | Disconnecting
    -- ^ DISCONNECT sent and the close requested; nothing more is sent
  deriving stock (Eq, Show)

-- InFlight --------------------------------------------------------------------

-- | An outbound QoS 1 or 2 message that has not finished. Kept in send order,
-- except that one awaiting PUBCOMP moves back when its PUBREC arrives (see
-- 'receivePubRec').
-- The 'Publish' kept is the one requested, with its original Message Expiry
-- Interval and no topic alias; the 'MonoTime' is the 'engineClock' when the
-- request was made, 'Nothing' before the first 'Tick' (see 'wirePublish').
data InFlight
  = AwaitingPuback RequestId PacketId Publish (Maybe MonoTime)
    -- ^ QoS 1: PUBLISH sent, PUBACK pending
  | AwaitingPubrec RequestId PacketId Publish (Maybe MonoTime)
    -- ^ QoS 2: PUBLISH sent, PUBREC pending
  | AwaitingPubcomp RequestId PacketId
    -- ^ QoS 2: PUBREL sent, PUBCOMP pending
  deriving stock (Eq, Show)

-- Negotiated ------------------------------------------------------------------

-- SessionSnapshot -------------------------------------------------------------

-- | An outbound message of a session as it is saved: a PUBLISH awaiting PUBACK
-- (the flag clear) or PUBREC (the flag set), with its packet identifier and
-- the seconds left of its Message Expiry Interval; or a PUBREL awaiting
-- PUBCOMP.
data SavedFlow
  = SavedPublish Bool PacketId Publish
  | SavedRelease PacketId
  deriving stock (Eq, Show)

-- | The outbound messages of the session in send order, as they are saved.
-- A PUBRELs' order is the PUBREC arrival order (see 'receivePubRec'). A
-- PUBLISH with a Message Expiry Interval carries the seconds left
-- ('remainingExpiry'), and one whose time has run out is left out. A QoS 2
-- message whose PUBLISH went out never expires, so it keeps at least one
-- second (v5 [MQTT-4.3.3-7]).
savedFlows :: Engine -> [SavedFlow]
savedFlows engine = mapMaybe saved (toList (engineInFlight engine))
  where
    saved inFlight =
      case inFlight of
        AwaitingPuback _ packetId publish requested -> publishFlow False packetId publish requested
        AwaitingPubrec _ packetId publish requested -> publishFlow True packetId publish requested
        AwaitingPubcomp _ packetId -> Just (SavedRelease packetId)

    publishFlow awaitingRec packetId publish requested =
      case expiryInterval (publishMessage publish) of
        Nothing -> Just (SavedPublish awaitingRec packetId publish)
        Just interval ->
          let left = remainingExpiry engine requested interval
              seconds = if awaitingRec then max 1 left else left
           in if seconds > 0
                then Just (SavedPublish awaitingRec packetId (aged seconds))
                else Nothing
      where
        aged seconds = publish {publishMessage = withExpiry seconds (publishMessage publish)}

-- | A fresh engine that holds a saved session: its in-flight messages and the
-- QoS 2 identifiers received, with the session's ClientId and expiry, and
-- session state present (see 'engineHasSession'). Each saved message takes
-- the request identifier at the same position in the given list, so the list
-- must be as long as the saved messages. The connection is not restored: the
-- next CONNECT starts one, and CONNACK decides whether the session resumes
-- (see 'receiveConnAck').
--
-- A restored PUBLISH counts its Message Expiry Interval from the given time,
-- the monotonic time at which the session was restored (see 'remainingExpiry'),
-- so the time it is held in this process is taken off it.
restoredEngine :: Config -> ProtocolVersion -> ClientId -> Word32 -> MonoTime -> [RequestId] -> [SavedFlow] -> [PacketId] -> Engine
restoredEngine config version clientId expiry restoredAt requests flows inbound =
  (newEngine version config)
    { engineInFlight = Seq.fromList (zipWith inFlightOf requests flows)
    , engineInUse = Set.fromList (map flowPacketId flows)
    , engineInboundQoS2 = Set.fromList inbound
    , engineSessionClientId = Just clientId
    , engineSessionExpiry = expiry
    , engineHasSession = True
    }
  where
    inFlightOf requestId flow =
      case flow of
        SavedPublish False packetId publish -> AwaitingPuback requestId packetId publish (Just restoredAt)
        SavedPublish True packetId publish -> AwaitingPubrec requestId packetId publish (Just restoredAt)
        SavedRelease packetId -> AwaitingPubcomp requestId packetId

    flowPacketId (SavedPublish _ packetId _) = packetId
    flowPacketId (SavedRelease packetId) = packetId

-- | Limits and timers agreed during CONNECT and CONNACK. Our own limits are
-- taken from the CONNECT sent ('startConnect'); the server's from an accepted
-- CONNACK ('receiveConnAck'). Until CONNACK, and on 3.1.1 throughout, the
-- server's limits keep the values the specification gives for absent
-- properties (v5 §3.2.2.3).
data Negotiated = Negotiated
  { negotiatedKeepAlive :: Word16
    -- ^ seconds; the server's Server Keep Alive overrides ours
  , negotiatedSendMaxPacket :: Maybe Word32
    -- ^ the server's Maximum Packet Size; 'Nothing' means no limit
  , negotiatedReceiveMaxPacket :: Maybe Word32
    -- ^ our Maximum Packet Size from the CONNECT; larger inbound packets close
    -- the connection
  , negotiatedSendAliasMax :: Word16
    -- ^ the server's Topic Alias Maximum; 0 when absent
  , negotiatedReceiveAliasMax :: Word16
    -- ^ our Topic Alias Maximum from the CONNECT; 0 when absent
  , negotiatedMaxQoS :: QoS
    -- ^ the server's Maximum QoS; QoS 2 when absent
  , negotiatedRetainAvailable :: Bool
    -- ^ whether the server supports retained messages; 'True' when absent
  , negotiatedWildcardAvailable :: Bool
    -- ^ whether the server supports wildcard subscriptions; 'True' when absent
  , negotiatedSharedAvailable :: Bool
    -- ^ whether the server supports shared subscriptions; 'True' when absent
  , negotiatedSubIdAvailable :: Bool
    -- ^ whether the server supports subscription identifiers; 'True' when
    -- absent
  , negotiatedAuthMethod :: Maybe Text
    -- ^ the Authentication Method of our CONNECT, if any; the enhanced
    -- authentication exchange uses it
  , negotiatedReceiveQuota :: Word16
    -- ^ our Receive Maximum from the CONNECT: how many inbound QoS 1 and 2
    -- messages the server may have unacknowledged; 65,535 when absent
  , negotiatedServerReceiveMax :: Word16
    -- ^ the server's Receive Maximum from CONNACK: the initial send quota, and
    -- the most the quota is replenished to (v5 §4.9); 65,535 when absent
  , negotiatedProblemInfoOff :: Bool
    -- ^ whether our CONNECT set Request Problem Information to 0, so the
    -- server may send a Reason String or User Property only on PUBLISH,
    -- CONNACK or DISCONNECT (v5 [MQTT-3.1.2-29])
  }
  deriving stock (Eq, Show)

-- PendingAck ------------------------------------------------------------------

-- | An inbound QoS 1 or 2 message that has arrived but not been enqueued yet.
-- The acknowledgement goes out after enqueueing, in receive order.
data PendingAck = PendingAck
  { pendingPacketId :: PacketId
    -- ^ identifier from the inbound PUBLISH
  , pendingQoS :: QoS
    -- ^ QoS 1 (acknowledged with PUBACK) or QoS 2 (acknowledged with PUBREC)
  , pendingAwaiting :: Bool
    -- ^ 'True' while the message's 'Enqueued' has not arrived; 'False' once it
    -- has, and for a QoS 2 duplicate, which is not delivered again
  }
  deriving stock (Eq, Show)

-- SubRequest ------------------------------------------------------------------

-- | A SUBSCRIBE or UNSUBSCRIBE that has been sent and not answered. Kept in
-- send order. Not session state (v3 §3.1.2.4): it fails when the connection
-- closes.
data SubRequest
  = AwaitingSuback RequestId PacketId Int
    -- ^ SUBSCRIBE sent, SUBACK pending; with the number of Topic Filters it
    -- carried
  | AwaitingUnsuback RequestId PacketId Int
    -- ^ UNSUBSCRIBE sent, UNSUBACK pending; with the number of Topic Filters
    -- it carried
  deriving stock (Eq, Show)

-- Waiting ---------------------------------------------------------------------

-- | A request that needs a packet identifier and has not been sent yet:
-- none was free, an earlier request of the same kind was still waiting, or,
-- for a publish, the send quota was 0 (v5 §4.9).
data Waiting
  = WaitingPublish RequestId Message (Maybe MonoTime)
    -- ^ a QoS 1 or 2 publish, with the 'engineClock' when it was requested
    -- ('Nothing' before the first 'Tick'), for Message Expiry (see
    -- 'wirePublish')
  | WaitingSubscribe RequestId (NonEmpty Subscription) Properties
    -- ^ a subscribe, with its subscriptions and properties
  | WaitingUnsubscribe RequestId (NonEmpty SubscriptionFilter) Properties
    -- ^ an unsubscribe, with its filters and properties
  deriving stock (Eq, Show)
