{-# LANGUAGE OverloadedStrings #-}

-- | Engine scenarios: a protocol version and a list of steps from the
-- application, the server and the runtime.
--
-- The generator never sees the engine. A step names what to do in each
-- connection state, and its references (an identifier the engine holds, the
-- session state, the Authentication Method, our Topic Alias Maximum, the
-- number of filters a SUBACK answers) are resolved against the live engine
-- when the scenario runs. Any subsequence of steps is a scenario, and an
-- acknowledgement still matches after shrinking, because it is resolved
-- again.
module Test.Gen.Engine
  ( -- * Scenario
    Scenario (..),
    genScenario,
    runScenario,
    renderScenario,
    -- * Handshakes
    genHandshake,
    genCloseReason,
    genDecodeError,
    withMethod,
    unlimited,
    -- * Steps
    Step (..),
    Action (..),
    ConnAckMove (..),
    InboundMove (..),
    InboundAlias (..),
    AliasTopic (..),
    AuthMove (..),
    Method (..),
    Pick (..),
    Skew (..),
    resolve,
  )
where

import Control.DeepSeq (NFData)
import Data.ByteString (ByteString)
import Data.Data (Data)
import Data.Default (def)
import Data.Foldable (toList)
import Data.List (mapAccumL)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NonEmpty
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16, Word64, Word8)
import GHC.Generics (Generic)
import Hedgehog (Gen)
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Language.Haskell.TH.Syntax (Lift)
import Nanotime (MonoTime (..))

import Network.MQTT.Codec (DecodeError (..), EncodeError (..))
import Network.MQTT.Core (ClientId (..), PacketId (..), ProtocolVersion (..),
                          QoS (..))
import Network.MQTT.Engine (AuthExchange (..), AuthTurn (..), ConnState (..),
                            Engine (..), InFlight (..), Negotiated (..),
                            PendingAck (..), PublishWait (..),
                            SessionState (..), Stage (..), Timers (..), step)
import Network.MQTT.Engine.Input (Command (..), Input)
import Network.MQTT.Engine.Input qualified as Input
import Network.MQTT.Engine.Outcome (LocalError (..))
import Network.MQTT.Engine.Output (AuthFailure (..), CloseReason (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Auth qualified as A
import Network.MQTT.Packet.ConnAck (ConnAckProperties)
import Network.MQTT.Packet.ConnAck qualified as CA
import Network.MQTT.Packet.Connect qualified as C
import Network.MQTT.Packet.Disconnect qualified as D
import Network.MQTT.Packet.Publish (PublishProperties, PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as P
import Network.MQTT.Packet.Subscribe (SubscribeProperties)
import Network.MQTT.Packet.Subscribe qualified as S
import Network.MQTT.Property (Authentication (..), KeepAlive (..),
                              MessageExpiryInterval (..), PacketSize (..),
                              ReceiveMaximum (..), SessionExpiryInterval (..),
                              SubscriptionIdentifier (..), TopicAlias (..),
                              TopicAliasMaximum (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (RetainHandling (..), SharedFilter (..),
                                  SubscribeOptions (..), Subscription (..),
                                  SubscriptionFilter (..))
import Network.MQTT.Topic (Topic (..), mkTopicFilter, mkTopicName)
import Test.Engine (Trace (..), acceptFor, fresh, renderTraces, testConfig)
import Test.Gen.Core (enumerated, genSmallText, genVersion)
import Test.Gen.Packet qualified as Packet
import Test.Gen.Property (genConnAckProperties, genDisconnectProperties,
                          genReasonCode, genReturnCode)

-- Scenario --------------------------------------------------------------------

-- | The connection's protocol version and the steps, in order. In a dense
-- scenario time moves in steps of at most the ping lead of 'testConfig', and
-- ticks are common, as the runtime's are.
data Scenario = Scenario
  { scenarioVersion :: ProtocolVersion,
    scenarioDense   :: Bool,
    scenarioSteps   :: [Step]
  }
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | Up to 200 steps. Half the scenarios are dense.
genScenario :: Gen Scenario
genScenario = do
  version <- genVersion
  dense <- Gen.bool
  Scenario version dense <$> Gen.list (Range.linear 0 200) (genStep version dense)

-- | Run the scenario through a fresh engine. Step @i@ is request @i + 1@.
runScenario :: Scenario -> [Trace]
runScenario (Scenario version _ steps) = snd (mapAccumL go (fresh version, 0) (zip [1 ..] steps))
  where
    go :: (Engine, Word64) -> (Word64, Step) -> ((Engine, Word64), Trace)
    go (engine, ms) (r, s) = ((engine', now), Trace time input engine outputs engine')
      where
        now :: Word64
        now = ms + stepGap s

        time :: MonoTime
        time = MonoTime (now * 1000000)

        input :: Input
        input = resolve version engine (RequestId r) s

        (engine', outputs) = step testConfig time input engine

renderScenario :: Scenario -> String
renderScenario scenario = show (scenarioVersion scenario) <> dense <> "\n" <> renderTraces (runScenario scenario)
  where
    dense :: String
    dense = if scenarioDense scenario then " dense" else ""

-- Handshakes ------------------------------------------------------------------

-- | A CONNECT valid for the version, and the CONNACK that accepts it with
-- Session Present 0: on 5.0 with any limits and the CONNECT's
-- Authentication Method (v5 [MQTT-4.12.0-5]).
genHandshake :: ProtocolVersion -> Gen (C.Connect, CA.ConnAck)
genHandshake version = do
  connect <- Packet.genConnect version
  limits <- case version of
    MQTT311 -> pure def
    MQTT50  -> genConnAckProperties
  pure (connect, (acceptFor connect) {CA.connAckProperties = limits {CA.propAuthentication = (CA.propAuthentication limits) {propAuthenticationMethod = connectMethod connect}}})
  where
    connectMethod :: C.Connect -> Text
    connectMethod = propAuthenticationMethod . C.propAuthentication . C.connectProperties

-- | The handshake with this Authentication Method in the CONNECT and its
-- CONNACK, which on 5.0 starts an AUTH exchange (v5 §4.12).
withMethod :: Text -> (C.Connect, CA.ConnAck) -> (C.Connect, CA.ConnAck)
withMethod m (connect, accepted) =
  ( connect {C.connectProperties = (C.connectProperties connect) {C.propAuthentication = Authentication {propAuthenticationData = authData, propAuthenticationMethod = m}}},
    accepted {CA.connAckProperties = limits {CA.propAuthentication = (CA.propAuthentication limits) {propAuthenticationMethod = m}}}
  )
  where
    limits :: ConnAckProperties
    limits = CA.connAckProperties accepted

    -- Authentication Data goes only with a method (v5 §3.1.2.11.10).
    authData :: ByteString
    authData = if m == "" then "" else propAuthenticationData (C.propAuthentication (C.connectProperties connect))

-- | The handshake with no Maximum Packet Size, so the server's limit
-- refuses nothing.
unlimited :: (C.Connect, CA.ConnAck) -> (C.Connect, CA.ConnAck)
unlimited (connect, accepted) =
  (connect, accepted {CA.connAckProperties = (CA.connAckProperties accepted) {CA.propMaximumPacketSize = PacketSizeUnspecified}})

-- Steps -----------------------------------------------------------------------

-- | What to do at a step, by the engine's state when it comes. Each state
-- has its own action, drawn with that state's weights. A running AUTH
-- exchange overrides all three, and on an open connection the server's
-- answer to what it owes overrides the action.
data Step = Step
  { stepGap        :: Word64,
    -- ^ milliseconds before the step; time moves on any input
    stepAction     :: Action,
    -- ^ on an open connection
    stepIdle       :: Action,
    -- ^ when no connection is open or opening
    stepConnecting :: Action,
    -- ^ while the CONNACK is awaited
    stepAnswer     :: Maybe (Int, Skew),
    -- ^ on an open connection, the server answers the nth thing it owes
    -- (see 'serverAnswer')
    stepExchange   :: Maybe AuthMove
    -- ^ the next move of a running AUTH exchange, by turn; on an open
    -- connection with an Authentication Method and no exchange, a
    -- re-authentication
  }
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

data Action
  = Tick
  | Publish (Message Topic PublishProperties)
  | Subscribe (NonEmpty Subscription) SubscribeProperties
  | Unsubscribe (NonEmpty SubscriptionFilter)
  | Disconnect D.Disconnect
  | Connect C.Connect
  | Reauthenticate AuthMove
  | ServerPublish InboundMove
  | PubAck Pick
  | PubRec Pick ReasonCode
  | PubComp Pick
  | PubRel Pick
  | SubAck Pick Skew (NonEmpty ReasonCode)
  | UnsubAck Pick Skew (NonEmpty ReasonCode)
  | PingResp
  | ConnAck ConnAckMove
  | ServerDisconnect D.Disconnect
  | ServerAuth AuthMove
  | Enqueued Pick
  | TransportFailed
  | EncodeFailed
  | Malformed DecodeError
  | Oversized
  | ReadToggle
    -- ^ the reader stops, or starts again when stopped
  | AuthAnswer AuthMove
  | AuthFailed
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | An identifier the engine holds now (the nth of the candidates, round
-- robin), or a stray one.
data Pick
  = Held Int
  | Stray Word16
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | The number of reason codes against the number of filters answered.
data Skew
  = Exact
  | Fewer
  | More
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | A CONNACK: accepted, or refused with this code; Session Present agreeing
-- with the client's session state or not; the CONNECT's Authentication
-- Method echoed or left out; the server's limits.
data ConnAckMove = ConnAckMove
  { connAckRefusal :: Maybe Word8,
    connAckAgrees  :: Bool,
    connAckEchoes  :: Bool,
    connAckLimits  :: ConnAckProperties
  }
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | A PUBLISH from the server: the message, its Topic Alias, the topic an
-- aliased one carries, DUP, and its identifier.
data InboundMove = InboundMove (Message Topic PublishProperties) InboundAlias AliasTopic Bool Pick
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | No alias, one within our Topic Alias Maximum (the nth, round robin; none
-- when the maximum is 0), or one above it.
data InboundAlias
  = NoAlias
  | InRange Word16
  | AboveMax
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | An aliased PUBLISH carries its topic, leaves it empty when the server
-- has defined the alias, or leaves it empty in any case.
data AliasTopic
  = WithTopic
  | Reused
  | Empty
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | An AUTH with this Authentication Method and reason code.
data AuthMove = AuthMove Method Word8
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | The CONNECT's Authentication Method (@M@ when it had none), another one,
-- or none. A handler whose turn it is fails instead of answering with none.
data Method
  = Own
  | Other
  | NoMethod
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | The input for a step, against the engine as it is now.
resolve :: ProtocolVersion -> Engine -> RequestId -> Step -> Input
resolve version engine r s =
  case (engineConnState engine, engineAuthExchange engine, stepExchange s) of
    (_, Exchange _ ServerTurn, Just move) -> Input.Received (AuthPacket (serverAuth engine move))
    (_, Exchange _ HandlerTurn, Just (AuthMove NoMethod _)) -> Input.AuthFailed (AuthHandlerFailed "handler failed")
    (_, Exchange _ HandlerTurn, Just move) -> Input.AuthAnswer (authWith 0x18 (method engine move))
    (Connected, NoExchange, Just move)
      | negotiatedAuthMethod (engineNegotiated engine) /= "" -> Input.Command (CmdReauthenticate r (reauth engine move))
    (Idle, _, _) -> action version engine r (stepIdle s)
    (Connecting, _, _) -> action version engine r (stepConnecting s)
    (Connected, _, _)
      | Just (n, skew) <- stepAnswer s, Just input <- serverAnswer version engine n skew -> input
      | otherwise -> action version engine r (stepAction s)

-- | The server's answer to the nth thing it owes on an open connection,
-- round robin: the acknowledgement a flight waits for, with one reason code
-- per filter (or as skewed) for a SUBACK or UNSUBACK, or the application
-- taking a delivered message. Nothing when nothing is owed.
serverAnswer :: ProtocolVersion -> Engine -> Int -> Skew -> Maybe Input
serverAnswer version engine n skew
  | null owed = Nothing
  | otherwise = Just (owed !! (n `mod` length owed))
  where
    owed :: [Input]
    owed =
      [Input.Received (answerFor (flightPacketId f) (flightStage f)) | f <- toList (engineInFlight engine)]
        ++ [Input.Enqueued (pendingPacketId q) | q <- toList (engineAckQueue engine), pendingAwaiting q]

    answerFor :: PacketId -> Stage -> Packet
    answerFor p stage = case stage of
      Published AwaitingAck _ _ -> PubAckPacket (ack p 0x00)
      Published AwaitingRec _ _ -> PubRecPacket (ack p 0x00)
      AwaitingPubcomp -> PubCompPacket (ack p 0x00)
      AwaitingSuback k -> SubAckPacket (codes p (skewed skew k) (drop (n `mod` 4) (cycle [0x00, 0x01, 0x02, 0x80])))
      AwaitingUnsuback k
        | version == MQTT311 -> UnsubAckPacket (codes p 1 [0x00])
        | otherwise -> UnsubAckPacket (codes p (skewed skew k) (repeat 0x00))

    codes :: PacketId -> Int -> [Word8] -> SomeAck (NonEmpty ReasonCode)
    codes p k rcs = SomeAck {ackPacketId = p, ackReason = NonEmpty.fromList (map ReasonCode (take k rcs)), ackProperties = def}

action :: ProtocolVersion -> Engine -> RequestId -> Action -> Input
action version engine r a =
  case a of
    Tick -> Input.Tick
    Publish m -> Input.Command (CmdPublish r m)
    Subscribe subs props -> Input.Command (CmdSubscribe r subs props)
    Unsubscribe filters -> Input.Command (CmdUnsubscribe r filters def)
    Disconnect d -> Input.Command (CmdDisconnect r d)
    Connect c -> Input.Command (CmdConnect r c {C.connectVersion = version})
    Reauthenticate move -> Input.Command (CmdReauthenticate r (reauth engine move))
    ServerPublish move -> Input.Received (inbound engine move)
    PubAck p -> Input.Received (PubAckPacket (ack (pickId (awaiting isPuback) p) 0x00))
    PubRec p rc -> Input.Received (PubRecPacket (ack (pickId (awaiting isPubrec) p) (getReasonCode rc)))
    PubComp p -> Input.Received (PubCompPacket (ack (pickId (awaiting (== AwaitingPubcomp)) p) 0x00))
    PubRel p -> Input.Received (PubRelPacket (ack (pickId (toList (engineInboundQoS2 engine)) p) 0x00))
    SubAck p skew codes -> Input.Received (SubAckPacket (subAckFor (requests isSuback) p skew codes))
    UnsubAck p skew codes -> Input.Received (UnsubAckPacket (unsubAck p skew codes))
    PingResp -> Input.Received PingRespPacket
    ConnAck move -> Input.Received (connAck version engine move)
    ServerDisconnect d -> Input.Received (DisconnectPacket d)
    ServerAuth move -> Input.Received (AuthPacket (serverAuth engine move))
    Enqueued p -> Input.Enqueued (pickId [pendingPacketId q | q <- toList (engineAckQueue engine), pendingAwaiting q] p)
    TransportFailed -> Input.TransportFailed (userError "transport")
    EncodeFailed -> Input.EncodeFailed DupWithQoS0
    Malformed err -> Input.Malformed err
    Oversized -> Input.Oversized
    ReadToggle
      | any timersReadPaused (engineTimers engine) -> Input.ReadResumed
      | otherwise -> Input.ReadPaused
    AuthAnswer move -> Input.AuthAnswer (authWith 0x18 (method engine move))
    AuthFailed -> Input.AuthFailed (AuthHandlerFailed "handler failed")
  where
    flights :: [InFlight]
    flights = toList (engineInFlight engine)

    awaiting :: (Stage -> Bool) -> [PacketId]
    awaiting wanted = [flightPacketId f | f <- flights, wanted (flightStage f)]

    requests :: (Stage -> Maybe Int) -> [(PacketId, Int)]
    requests count = [(flightPacketId f, n) | f <- flights, Just n <- [count (flightStage f)]]

    isPuback, isPubrec :: Stage -> Bool
    isPuback (Published AwaitingAck _ _) = True
    isPuback _                           = False
    isPubrec (Published AwaitingRec _ _) = True
    isPubrec _                           = False

    isSuback, isUnsuback :: Stage -> Maybe Int
    isSuback (AwaitingSuback n) = Just n
    isSuback _                  = Nothing
    isUnsuback (AwaitingUnsuback n) = Just n
    isUnsuback _                    = Nothing

    -- A 3.1.1 UNSUBACK has no reason codes; the codec decodes it with a
    -- single 0x00 (v3 §3.11.3).
    unsubAck :: Pick -> Skew -> NonEmpty ReasonCode -> SomeAck (NonEmpty ReasonCode)
    unsubAck p skew codes = case version of
      MQTT311 -> (subAckFor (requests isUnsuback) p skew codes) {ackReason = ReasonCode 0 :| []}
      MQTT50 -> subAckFor (requests isUnsuback) p skew codes

-- | A SUBACK or UNSUBACK for the picked request, with one reason code per
-- filter, one fewer (never none) or one more. A stray one answers as many
-- filters as it has codes.
subAckFor :: [(PacketId, Int)] -> Pick -> Skew -> NonEmpty ReasonCode -> SomeAck (NonEmpty ReasonCode)
subAckFor candidates p skew codes =
  SomeAck {ackPacketId = packetId, ackReason = NonEmpty.fromList (take count (cycle (toList codes))), ackProperties = def}
  where
    packetId :: PacketId
    filters :: Int
    (packetId, filters) = either (\w -> (PacketId w, length codes)) id (pick candidates p)

    count :: Int
    count = skewed skew filters

-- | This many reason codes, one fewer (never none) or one more.
skewed :: Skew -> Int -> Int
skewed Exact n = n
skewed Fewer n = max 1 (n - 1)
skewed More n  = n + 1

pick :: [a] -> Pick -> Either Word16 a
pick [] (Held n)         = Left (fromIntegral (n `mod` 4) + 1)
pick candidates (Held n) = Right (candidates !! (n `mod` length candidates))
pick _ (Stray w)         = Left w

pickId :: [PacketId] -> Pick -> PacketId
pickId candidates p = either PacketId id (pick candidates p)

ack :: PacketId -> Word8 -> SomeAck ReasonCode
ack p rc = SomeAck {ackPacketId = p, ackReason = ReasonCode rc, ackProperties = def}

-- | The CONNACK of a move. Session Present is the client's session state,
-- or its opposite; a refusal on 3.1.1 is Server unavailable, and 5.0 limits
-- are left out.
connAck :: ProtocolVersion -> Engine -> ConnAckMove -> Packet
connAck version engine move =
  ConnAckPacket
    CA.ConnAck
      { CA.connAckSessionPresent = accepted && present,
        CA.connAckResult = result,
        CA.connAckProperties = properties
      }
  where
    accepted :: Bool
    accepted = null (connAckRefusal move)

    present :: Bool
    present = sessionExists (engineSession engine) == connAckAgrees move

    result :: CA.ConnAckResult
    result = case (version, connAckRefusal move) of
      (MQTT311, Nothing) -> CA.ConnAckV311 CA.ReturnAccepted
      (MQTT311, Just _)  -> CA.ConnAckV311 CA.ReturnServerUnavailable
      (MQTT50, refusal)  -> CA.ConnAckV50 (ReasonCode (fromMaybe 0x00 refusal))

    properties :: ConnAckProperties
    properties = case version of
      MQTT311 -> def
      MQTT50 ->
        (connAckLimits move)
          { CA.propAuthentication =
              (CA.propAuthentication (connAckLimits move))
                { propAuthenticationMethod =
                    if connAckEchoes move then negotiatedAuthMethod (engineNegotiated engine) else ""
                }
          }

-- | The PUBLISH of a move. An alias in range is the nth of 1 to our Topic
-- Alias Maximum; a reused one leaves the topic empty only when the server
-- has defined it. The identifier is mostly one of a QoS 2 message not yet
-- released, so duplicates occur. DUP is random: the engine must not copy it.
inbound :: Engine -> InboundMove -> Packet
inbound engine (InboundMove plain alias topic dup p) =
  PublishPacket
    P.Publish
      { P.publishDup = dup && qos /= AtMostOnce,
        P.publishPacketId = if qos == AtMostOnce then Nothing else Just (pickId (toList (engineInboundQoS2 engine)) p),
        P.publishMessage = aliased
      }
  where
    qos :: QoS
    qos = messageQoS plain

    ourMax :: Word16
    ourMax = negotiatedReceiveAliasMax (engineNegotiated engine)

    aliased :: Message PublishTopic PublishProperties
    aliased = case alias of
      NoAlias -> plain {messageTopic = Named (messageTopic plain)}
      InRange _ | ourMax == 0 -> plain {messageTopic = Named (messageTopic plain)}
      InRange n -> withAlias (n `mod` ourMax + 1)
      AboveMax -> withAlias (ourMax + 1)

    withAlias :: Word16 -> Message PublishTopic PublishProperties
    withAlias a =
      plain
        { messageTopic =
            if empty a
              then AliasOnly (TopicAlias a)
              else NamedWithAlias (messageTopic plain) (TopicAlias a)
        }

    empty :: Word16 -> Bool
    empty a = case topic of
      WithTopic -> False
      Reused    -> Map.member (TopicAlias a) (engineAliasReceive engine)
      Empty     -> True

method :: Engine -> AuthMove -> Maybe Text
method engine (AuthMove m _) = case m of
  Own      -> Just (negotiatedAuthMethod (engineNegotiated engine))
  Other    -> Just "N"
  NoMethod -> Nothing

-- | The server's AUTH; with its own method @M@ when the CONNECT had none.
serverAuth :: Engine -> AuthMove -> A.Auth
serverAuth engine move@(AuthMove _ rc) = authWith rc (fmap own (method engine move))
  where
    own :: Text -> Text
    own "" = "M"
    own t  = t

-- | A re-authentication request. Its method is any, since the engine puts
-- the CONNECT's in its place (v5 [MQTT-4.12.1-1]).
reauth :: Engine -> AuthMove -> A.Auth
reauth engine move = authWith 0x19 (method engine move)

authWith :: Word8 -> Maybe Text -> A.Auth
authWith rc m =
  A.Auth
    { A.authReason = ReasonCode rc,
      A.authProperties = def {A.propAuthentication = Authentication {propAuthenticationData = "d", propAuthenticationMethod = fromMaybe "" m}}
    }

-- Generators ------------------------------------------------------------------

genStep :: ProtocolVersion -> Bool -> Gen Step
genStep version dense =
  Step
    <$> genGap dense
    <*> genAction version dense
    <*> genIdle version
    <*> genConnecting version
    <*> Gen.frequency [(4, pure Nothing), (1, Just <$> ((,) <$> Gen.int (Range.constant 0 7) <*> answerSkew))]
    <*> Gen.frequency [(2, pure Nothing), (1, Just <$> genAuthMove)]

-- | A server answering what it owes mostly gets the reason count right.
answerSkew :: Gen Skew
answerSkew = Gen.frequency [(10, pure Exact), (1, pure Fewer), (1, pure More)]

-- | Mostly no time at all. Otherwise up to 1.5 seconds, sometimes up to 6,
-- so Message Expiry Intervals of a few seconds run out while a publish waits
-- (v5 §3.3.2.3.3); in a dense scenario at most 125 ms, so two steps between
-- ticks stay within the ping lead.
genGap :: Bool -> Gen Word64
genGap dense
  | dense = Gen.frequency [(1, pure 0), (3, Gen.word64 (Range.linear 0 125))]
  | otherwise =
      Gen.frequency
        [ (12, pure 0),
          (3, Gen.word64 (Range.linear 0 1500)),
          (1, Gen.word64 (Range.linear 1500 6000))
        ]

-- | On an open connection. The flows a scenario is about are common; what
-- ends the connection is rare, so flows get far enough to finish. A dense
-- scenario mostly ticks, so silences long enough for a PINGREQ occur.
genAction :: ProtocolVersion -> Bool -> Gen Action
genAction version dense =
  Gen.frequency
    [ (if dense then 800 else 24, pure Tick),
      (48, Publish <$> genPublish),
      (12, genSubscribe version),
      (12, Unsubscribe <$> genFilters version),
      (3, Disconnect <$> genDisconnect version),
      (4, Connect <$> genConnect version),
      (36, ServerPublish <$> genInbound version),
      (8, PubAck <$> genPick),
      (8, PubRec <$> genPick <*> genPubRecReason version),
      (8, PubComp <$> genPick),
      (18, PubRel <$> genPick),
      (8, SubAck <$> genPick <*> genSkew <*> genCodes [0x00, 0x01, 0x02, 0x80, 0x87, 0x8F, 0x9E, 0xA1, 0xA2]),
      (8, UnsubAck <$> genPick <*> genSkew <*> genCodes [0x00, 0x11, 0x80, 0x87, 0x8F]),
      (4, pure PingResp),
      (1, ConnAck <$> genConnAck version),
      (v5 2, ServerDisconnect <$> genServerDisconnect),
      (v5 1, ServerAuth <$> genAuthMove),
      (36, Enqueued <$> genPick),
      (4, pure TransportFailed),
      (1, pure EncodeFailed),
      (1, Malformed <$> genDecodeError),
      (1, pure Oversized),
      (8, pure ReadToggle),
      (4, Reauthenticate <$> genAuthMove),
      (4, AuthAnswer <$> genAuthMove),
      (1, pure AuthFailed)
    ]
  where
    -- The server's DISCONNECT and AUTH exist only on 5.0.
    v5 :: Int -> Int
    v5 n = if version == MQTT50 then n else 0

-- | With no connection: mostly a CONNECT.
genIdle :: ProtocolVersion -> Gen Action
genIdle version =
  Gen.frequency
    [ (2, pure Tick),
      (10, Connect <$> genConnect version),
      (2, Publish <$> genPublish),
      (1, genSubscribe version),
      (1, Disconnect <$> genDisconnect version),
      (1, ConnAck <$> genConnAck version),
      (1, ServerPublish <$> genInbound version),
      (1, Enqueued <$> genPick),
      (1, pure TransportFailed),
      (1, AuthAnswer <$> genAuthMove),
      (1, Reauthenticate <$> genAuthMove)
    ]

-- | While the CONNACK is awaited: mostly the CONNACK; sometimes a packet the
-- server may not send yet, or a request the engine refuses.
genConnecting :: ProtocolVersion -> Gen Action
genConnecting version =
  Gen.frequency
    [ (14, pure Tick),
      (20, ConnAck <$> genConnAck version),
      (v5 2, ServerAuth <$> genAuthMove),
      (1, AuthAnswer <$> genAuthMove),
      (1, pure AuthFailed),
      (1, Reauthenticate <$> genAuthMove),
      (1, ServerPublish <$> genInbound version),
      (1, PubAck <$> genPick),
      (2, Publish <$> genPublish),
      (1, genSubscribe version),
      (1, Disconnect <$> genDisconnect version),
      (1, Connect <$> genConnect version),
      (1, pure TransportFailed),
      (1, Malformed <$> genDecodeError),
      (1, pure Oversized)
    ]
  where
    v5 :: Int -> Int
    v5 n = if version == MQTT50 then n else 0

genPick :: Gen Pick
genPick = Gen.frequency [(4, Held <$> Gen.int (Range.constant 0 7)), (1, Stray <$> Gen.word16 (Range.constant 1 4))]

genSkew :: Gen Skew
genSkew = Gen.frequency [(4, pure Exact), (1, pure Fewer), (1, pure More)]

-- | One to three reason codes, mixing grants and failures (v5 §3.9.3,
-- §3.11.3).
genCodes :: [Word8] -> Gen (NonEmpty ReasonCode)
genCodes codes = (:|) <$> code <*> Gen.list (Range.linear 0 2) code
  where
    code :: Gen ReasonCode
    code = ReasonCode <$> Gen.element codes

-- | On 5.0 a PUBREC with a reason of 0x80 or more ends the message (v5
-- §4.3.3); a 3.1.1 PUBREC has no reason code.
genPubRecReason :: ProtocolVersion -> Gen ReasonCode
genPubRecReason MQTT311 = pure (ReasonCode 0x00)
genPubRecReason MQTT50 = ReasonCode <$> Gen.frequency [(5, pure 0x00), (1, pure 0x80)]

-- | CONNECT, clean or not. A 5.0 CONNECT sometimes carries our own Receive
-- Maximum (1 to 4, v5 §3.1.2.11.3), Maximum Packet Size (v5 §3.1.2.11.4),
-- Topic Alias Maximum (0 to 3, v5 §3.1.2.11.5), and the Authentication Method
-- @M@, which starts the AUTH exchange (v5 §4.12). Mostly its session outlives
-- the connection, so resumes are common.
genConnect :: ProtocolVersion -> Gen C.Connect
genConnect version = do
  clean <- Gen.frequency [(3, pure False), (1, pure True)]
  keepAlive <- KeepAlive <$> Gen.frequency [(1, pure 0), (2, pure 1), (1, pure 2)]
  properties <- case version of
    MQTT311 -> pure def
    MQTT50 -> do
      receiveMaximum <- Gen.frequency [(2, pure (C.propReceiveMaximum def)), (1, ReceiveMaximum <$> Gen.word16 (Range.constant 1 4))]
      maximumPacketSize <- Gen.frequency [(2, pure PacketSizeUnspecified), (1, PacketSize <$> Gen.word32 (Range.constant 16 4096))]
      topicAliasMaximum <- Gen.frequency [(1, pure 0), (2, Gen.word16 (Range.constant 0 3))]
      authMethod <- Gen.element ["", "M"]
      sessionExpiry <- Gen.frequency [(4, SessionExpiryInterval <$> Gen.word32 (Range.constant 1 600)), (1, pure SessionEndsOnClose)]
      pure
        def
          { C.propReceiveMaximum = receiveMaximum,
            C.propMaximumPacketSize = maximumPacketSize,
            C.propTopicAliasMaximum = TopicAliasMaximum topicAliasMaximum,
            C.propAuthentication = def {propAuthenticationMethod = authMethod},
            C.propSessionExpiryInterval = sessionExpiry
          }
  pure
    C.Connect
      { C.connectVersion = version,
        C.connectCleanStart = clean,
        C.connectKeepAlive = keepAlive,
        C.connectClientId = ClientId "c",
        C.connectWill = Nothing,
        C.connectUserName = Nothing,
        C.connectPassword = Nothing,
        C.connectProperties = properties
      }

-- | A CONNACK, mostly accepting; a refused 5.0 one is sometimes 0x01 to
-- 0x7F, which closes as a Protocol Error ([MQTT-3.2.2-8]). Session Present
-- mostly agrees with the session state and the method is mostly echoed, so
-- the closes on a mismatch ([MQTT-3.2.2-4], [MQTT-4.12.0-5]) occur while
-- most scenarios get a connection open.
genConnAck :: ProtocolVersion -> Gen ConnAckMove
genConnAck version =
  ConnAckMove
    <$> Gen.frequency [(24, pure Nothing), (2, pure (Just 0x88)), (1, Just <$> Gen.word8 (Range.constant 0x01 0x7F))]
    <*> Gen.frequency [(8, pure True), (1, pure False)]
    <*> Gen.frequency [(6, pure True), (1, pure False)]
    <*> case version of
      MQTT311 -> pure def
      MQTT50  -> Gen.frequency [(1, pure def), (3, genServerLimits)]

-- | CONNACK properties with each limit present about half the time, with
-- values the specification allows. Receive Maximum is small, so the send
-- quota runs out; Maximum Packet Size is sometimes small enough to refuse
-- some PUBLISH and SUBSCRIBE packets, but never below the 6 bytes of the
-- largest acknowledgement or DISCONNECT the engine sends. Maximum QoS is 0
-- or 1 when present (v5 §3.2.2.3.4). A Session Expiry Interval replaces the
-- CONNECT's (v5 §3.2.2.3.2), and a Server Keep Alive may be 0.
genServerLimits :: Gen ConnAckProperties
genServerLimits = do
  receiveMaximum <- Gen.frequency [(1, pure (CA.propReceiveMaximum def)), (3, ReceiveMaximum <$> Gen.word16 (Range.constant 1 3))]
  maximumQoS <- orAbsent ExactlyOnce (Gen.element [AtMostOnce, AtLeastOnce])
  retainAvailable <- orAbsent True Gen.bool
  keepAlive <- orAbsent Nothing (Just . KeepAlive <$> Gen.element [0, 1, 2])
  sessionExpiry <- Gen.frequency [(3, pure Nothing), (1, Just <$> Gen.element [SessionEndsOnClose, SessionExpiryInterval 600])]
  topicAliasMaximum <- orAbsent 0 (Gen.word16 (Range.constant 1 4))
  maximumPacketSize <-
    orAbsent PacketSizeUnspecified (PacketSize <$> Gen.choice [Gen.word32 (Range.constant 8 12), Gen.word32 (Range.constant 64 4096)])
  wildcardAvailable <- orAbsent True Gen.bool
  subIdAvailable <- orAbsent True Gen.bool
  sharedAvailable <- orAbsent True Gen.bool
  pure
    def
      { CA.propReceiveMaximum = receiveMaximum,
        CA.propMaximumQoS = maximumQoS,
        CA.propRetainAvailable = retainAvailable,
        CA.propServerKeepAlive = keepAlive,
        CA.propSessionExpiryInterval = sessionExpiry,
        CA.propTopicAliasMaximum = TopicAliasMaximum topicAliasMaximum,
        CA.propMaximumPacketSize = maximumPacketSize,
        CA.propWildcardSubscriptionAvailable = wildcardAvailable,
        CA.propSubscriptionIdentifierAvailable = subIdAvailable,
        CA.propSharedSubscriptionAvailable = sharedAvailable
      }
  where
    -- The property's default, which the codec decodes an absent one to, or
    -- a value from the generator.
    orAbsent :: a -> Gen a -> Gen a
    orAbsent absent gen = Gen.choice [pure absent, gen]

-- | A message on one of three topics, so that a small Topic Alias Maximum
-- runs out of aliases.
genMessage :: Gen (Message Topic PublishProperties)
genMessage = do
  qos <- enumerated
  topic <- Gen.element ["a", "b/c", "d/e/f"]
  retain <- Gen.frequency [(5, pure False), (1, pure True)]
  pure
    Message
      { messageTopic = either (error . show) id (mkTopicName topic),
        messagePayload = Payload "",
        messageQoS = qos,
        messageRetain = retain,
        messageProperties = def
      }

-- | A publish request. A third carry a Message Expiry Interval of 0 to 5
-- seconds (v5 §3.3.2.3.3), short enough to run out.
genPublish :: Gen (Message Topic PublishProperties)
genPublish = do
  m <- genMessage
  expiry <- Gen.frequency [(2, pure Nothing), (1, Just <$> Gen.word32 (Range.constant 0 5))]
  pure m {messageProperties = def {P.propMessageExpiryInterval = maybe NoMessageExpiryInterval MessageExpiryInterval expiry}}

-- | One to three filters. On 5.0 the options are random (v5 §3.8.3.1), a
-- filter is sometimes shared, and the properties sometimes carry a
-- Subscription Identifier. On 3.1.1 No Local is rarely set, and refused.
genSubscribe :: ProtocolVersion -> Gen Action
genSubscribe version = Subscribe <$> nonEmpty subscription <*> properties
  where
    subscription :: Gen Subscription
    subscription = do
      f <- genFilter version
      qos <- enumerated
      options <- case version of
        MQTT311 -> do
          noLocal <- Gen.frequency [(15, pure False), (1, pure True)]
          pure (SubscribeOptions qos noLocal False SendRetainedOnSubscribe)
        MQTT50 -> do
          noLocal <- Gen.frequency [(3, pure False), (1, pure True)]
          SubscribeOptions qos noLocal <$> Gen.bool <*> enumerated
      pure (Subscription f options)

    properties :: Gen SubscribeProperties
    properties = case version of
      MQTT311 -> pure def
      MQTT50 -> do
        subId <- Gen.frequency [(3, pure NoSubscriptionIdentifier), (2, SubscriptionIdentifier <$> Gen.word32 (Range.constant 1 268435455))]
        pure def {S.propSubscriptionIdentifier = subId}

genFilters :: ProtocolVersion -> Gen (NonEmpty SubscriptionFilter)
genFilters version = nonEmpty (genFilter version)

-- | Plain filters with and without wildcards, and on 5.0 a shared
-- subscription (v5 §4.8.2).
genFilter :: ProtocolVersion -> Gen SubscriptionFilter
genFilter version =
  Gen.frequency
    [ (3, Gen.element (map (PlainFilter . either (error . show) id . mkTopicFilter) ["a/b", "a/#", "+"])),
      (if version == MQTT50 then 1 else 0, pure (SharedSubscription (SharedFilter "g" "a/#")))
    ]

nonEmpty :: Gen a -> Gen (NonEmpty a)
nonEmpty g = (:|) <$> g <*> Gen.list (Range.linear 0 2) g

-- | Our DISCONNECT. On 5.0 it sometimes sets a Session Expiry Interval,
-- which the engine refuses after a CONNECT with 0 (v5 §3.14.2.2.2).
genDisconnect :: ProtocolVersion -> Gen D.Disconnect
genDisconnect version = do
  interval <- case version of
    MQTT311 -> pure Nothing
    MQTT50 -> Gen.element [Nothing, Just SessionEndsOnClose, Just (SessionExpiryInterval 600)]
  pure D.Disconnect {D.disconnectReason = ReasonCode 0, D.disconnectProperties = def {D.propSessionExpiryInterval = interval}}

-- | A PUBLISH from the server at any QoS. On 5.0 about half carry a Topic
-- Alias (v5 §3.3.2.3.4): mostly within our Topic Alias Maximum, sometimes one
-- above it, and half the time with an empty topic, so it uses a mapping the
-- server may or may not have defined.
genInbound :: ProtocolVersion -> Gen InboundMove
genInbound version =
  InboundMove
    <$> genMessage
    <*> case version of
      MQTT311 -> pure NoAlias
      MQTT50 -> Gen.frequency [(4, pure NoAlias), (4, InRange <$> Gen.word16 (Range.constant 0 3)), (1, pure AboveMax)]
    <*> Gen.frequency [(2, pure WithTopic), (3, pure Reused), (1, pure Empty)]
    <*> Gen.bool
    <*> genPick

-- | A DISCONNECT from the server: normal, Session taken over, or a
-- redirection, sometimes with a Server Reference (v5 §4.11).
genServerDisconnect :: Gen D.Disconnect
genServerDisconnect = do
  rc <- Gen.element [0x00, 0x8E, 0x9C, 0x9D]
  reference <- Gen.element ["", "other:1883"]
  pure
    D.Disconnect
      { D.disconnectReason = ReasonCode rc,
        D.disconnectProperties = if rc >= 0x9C then def {D.propServerReference = reference} else def
      }

-- | Mostly the CONNECT's method, sometimes another or none; for the server,
-- mostly Continue authentication, sometimes Success, rarely Re-authenticate,
-- which only a client sends (v5 §3.15.2.1).
genAuthMove :: Gen AuthMove
genAuthMove =
  AuthMove
    <$> Gen.frequency [(10, pure Own), (1, pure Other), (1, pure NoMethod)]
    <*> Gen.frequency [(8, pure 0x18), (2, pure 0x00), (1, pure 0x19)]

-- | A packet that does not decode: a Malformed Packet, or any Protocol Error.
genDecodeError :: Gen DecodeError
genDecodeError = Gen.choice [pure (MalformedPacket "generated"), ProtocolViolation <$> enumerated]

-- | Any reason a connection closes, with any packet or text it carries.
-- Shrinks towards 'ClosedByUser'.
genCloseReason :: Gen CloseReason
genCloseReason =
  Gen.choice
    [ pure ClosedByUser,
      ClosedByServer <$> (D.Disconnect <$> genReasonCode <*> genDisconnectProperties),
      ClosedRefused <$> (CA.ConnAck <$> Gen.bool <*> Gen.choice [CA.ConnAckV311 <$> genReturnCode, CA.ConnAckV50 <$> genReasonCode] <*> genConnAckProperties),
      ClosedMalformedPacket <$> genSmallText,
      ClosedProtocolError <$> enumerated,
      ClosedAuthFailed <$> Gen.choice [AuthHandlerFailed <$> genSmallText, pure AuthHandlerMissing, pure (AuthAnswerRefused PacketTooLarge)],
      pure (ClosedEncodeFailed DupWithQoS0),
      pure ClosedPingTimeout,
      pure ClosedConnectSilence,
      ClosedTransport . userError . Text.unpack <$> genSmallText
    ]
