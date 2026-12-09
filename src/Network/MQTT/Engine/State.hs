{-# LANGUAGE DisambiguateRecordFields #-}

module Network.MQTT.Engine.State
  ( -- * Engine
    Engine (..),
    -- ** Basic Operations
    defaultEngine,
    -- * ConnState
    ConnState (..),
    -- ** Basic Operations
    defaultConnState,
    -- * AuthExchange
    AuthExchange (..),
    -- ** Basic Operations
    defaultAuthExchange,
    -- * AuthKind
    AuthKind (..),
    -- * AuthTurn
    AuthTurn (..),
    -- * Negotiated
    Negotiated (..),
    -- ** Basic Operations
    defaultNegotiated,
    -- * essionState
    SessionState (..),
    -- ** Basic Operations
    defaultSession,
    -- * InFlight
    InFlight (..),
    Stage (..),
    StageKind (..),
    stageKind,
    quotaLeft,
    Waiting (..),
    waitingRequestId,
    isWaitingPublish,
    PendingAck (..),
    Transition,
    complete,
    send,
    update,
    live,
    toIdle,
    resetTimers,
    stamp,
    checkOutbound,
    forgetFlows,
    disconnectWith,
    successAck,
    textToMaybe,
    nanosPerSecond
  )
where

import Control.Monad.Trans.RWS.Strict (RWS, get, put, tell)
import Data.Foldable (toList)
import Data.List.NonEmpty (NonEmpty)
import Data.Map.Strict (Map)
import Data.Sequence (Seq)
import Data.Set (Set)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16, Word32, Word64)

import Network.MQTT.ClientId (ClientId)
import Network.MQTT.Codec (encodedLength)
import Network.MQTT.Engine.Config (Config)
import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome)
import Network.MQTT.Engine.Output (Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (AckProperties (..), SomeAck (..))
import Network.MQTT.Packet.Disconnect (Disconnect (..), DisconnectProperties (..))
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.Packet.Subscribe (SubscribeProperties)
import Network.MQTT.Packet.Unsubscribe (UnsubscribeProperties)
import Network.MQTT.PacketId (PacketId (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))
import Network.MQTT.ReasonCode (ReasonCode, reasonSuccess)
import Network.MQTT.Subscription (Subscription)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)
import Network.MQTT.TopicName (TopicName)
import Data.Default (Default (..))

-- Engine ----------------------------------------------------------------------

data Engine = Engine
  { engineVersion :: ProtocolVersion
  , engineConnState :: ConnState
  , engineNegotiated :: Negotiated
  , engineInFlight :: Seq InFlight
  , engineWaiting :: Seq Waiting
  , engineInboundQoS2 :: Set PacketId
  , engineInboundUnacked :: Set PacketId
  , engineAckQueue :: Seq PendingAck
  , engineAliasSend :: Map TopicName Word16
  , engineAliasReceive :: Map Word16 TopicName
  , engineLastSent :: Maybe MonoTime
  , enginePingSent :: Maybe MonoTime
  , engineConnectRequest :: Maybe RequestId
  , engineSession :: SessionState
  , engineClock :: Maybe MonoTime
  , engineAuthExchange :: AuthExchange
  }
  deriving stock (Eq, Ord, Show)

--
-- | Implemented via 'defaultEngine'.
--
-- @since 1.0.0
instance Default Engine where
  def = defaultEngine

-- Engine - Basic Operations ---------------------------------------------------

defaultEngine :: Engine
defaultEngine =
  Engine
    { engineVersion = def
    , engineConnState = def
    , engineNegotiated = def
    , engineInFlight = mempty
    , engineWaiting = mempty
    , engineInboundQoS2 = mempty
    , engineInboundUnacked = mempty
    , engineAckQueue = mempty
    , engineAliasSend = mempty
    , engineAliasReceive = mempty
    , engineLastSent = def
    , enginePingSent = def
    , engineConnectRequest = def
    , engineSession = def
    , engineClock = def
    , engineAuthExchange = def
    }

-- ConnState -------------------------------------------------------------------

data ConnState
  = Idle
  | Connecting
  | Connected
  | Disconnecting
  deriving stock (Bounded, Enum, Eq, Ord, Show)

-- | Implemented via 'defaultConnState'.
--
-- @since 1.0.0
instance Default ConnState where
  def = defaultConnState

-- ConnState - Basic Operations ------------------------------------------------

defaultConnState :: ConnState
defaultConnState = Idle

-- AuthExchange ----------------------------------------------------------------

data AuthExchange
  = NoExchange
  | Exchange AuthKind AuthTurn
  deriving stock (Eq, Ord, Show)

-- | Implemented via 'defaultAuthExchange'.
--
-- @since 1.0.0
instance Default AuthExchange where
  def = defaultAuthExchange

-- AuthExchange - Basic Operations ---------------------------------------------

defaultAuthExchange :: AuthExchange
defaultAuthExchange = NoExchange

-- AuthKind --------------------------------------------------------------------

data AuthKind
  = ConnectAuth
  | Reauth RequestId
  deriving stock (Eq, Ord, Show)

-- AuthTurn --------------------------------------------------------------------

-- | Who acts next in an exchange: the server, or the handler answering the
-- server's AUTH.
data AuthTurn
  = ServerTurn
  | HandlerTurn
  deriving stock (Bounded, Enum, Eq, Ord, Show)

-- Negotiated ------------------------------------------------------------------

data Negotiated = Negotiated
  { negotiatedKeepAlive :: Word16
  , negotiatedSendMaxPacket :: Maybe Word32
  , negotiatedReceiveMaxPacket :: Maybe Word32
  , negotiatedSendAliasMax :: Word16
  , negotiatedReceiveAliasMax :: Word16
  , negotiatedMaxQoS :: QoS
  , negotiatedRetainAvailable :: Bool
  , negotiatedWildcardAvailable :: Bool
  , negotiatedSharedAvailable :: Bool
  , negotiatedSubIdAvailable :: Bool
  , negotiatedAuthMethod :: Maybe Text
  , negotiatedReceiveQuota :: Word16
  , negotiatedServerReceiveMax :: Word16
  , negotiatedProblemInfoOff :: Bool
  }
  deriving stock (Eq, Ord, Show)

-- | Implemented via 'defaultSession'.
--
-- @since 1.0.0
instance Default Negotiated where
  def = defaultNegotiated

-- Negotiated - Basic Operations ----------------------------------------------

defaultNegotiated :: Negotiated
defaultNegotiated =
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
    , negotiatedReceiveQuota = maxBound
    , negotiatedServerReceiveMax = maxBound
    , negotiatedProblemInfoOff = False
    }

-- SessionState ----------------------------------------------------------------

-- | The session the engine holds, and the CONNECT that last opened or resumed
-- it.
data SessionState = SessionState
  { sessionCleanStart :: Bool
  , sessionExists :: Bool
  , sessionClientId :: Maybe ClientId
  , sessionExpiry :: Word32
  , sessionAccepted :: Bool
  }
  deriving stock (Eq, Ord, Show)

-- | Implemented via 'defaultSession'.
--
-- @since 1.0.0
instance Default SessionState where
  def = defaultSession

-- SessionState - Basic Operations ---------------------------------------------

defaultSession :: SessionState
defaultSession =
  SessionState
    { sessionCleanStart = False
    , sessionExists = False
    , sessionClientId = Nothing
    , sessionExpiry = 0
    , sessionAccepted = False
    }

-- InFlight --------------------------------------------------------------------

-- | A packet identifier in use. A publish dropped when its session resumed
-- has no request: its caller is answered, and it holds the identifier until
-- the server's acknowledgements end it.
data InFlight = InFlight
  { flightRequestId :: Maybe RequestId
  , flightPacketId :: PacketId
  , flightStage :: Stage
  , flightHoldsQuota :: Bool
  }
  deriving stock (Eq, Ord, Show)

-- StageKind -------------------------------------------------------------------

data StageKind
  = PubackStage
  | PubrecStage
  | PubcompStage
  | SubackStage
  | UnsubackStage
  deriving stock (Bounded, Enum, Eq, Ord, Show)

-- Stage -----------------------------------------------------------------------

-- | What an in-flight request waits for. A publish keeps its message as
-- requested and the time the message expires, if it does.
data Stage
  = AwaitingPuback (Message PublishProperties) (Maybe MonoTime)
  | AwaitingPubrec (Message PublishProperties) (Maybe MonoTime)
  | AwaitingPubcomp
  | AwaitingSuback Int
  | AwaitingUnsuback Int
  deriving stock (Eq, Ord, Show)

-- Stage - Basic Operations ----------------------------------------------------

stageKind :: Stage -> StageKind
stageKind AwaitingPuback {} = PubackStage
stageKind AwaitingPubrec {} = PubrecStage
stageKind AwaitingPubcomp = PubcompStage
stageKind AwaitingSuback {} = SubackStage
stageKind AwaitingUnsuback {} = UnsubackStage

-- | The publishes the server will still accept: its Receive Maximum less the
-- in-flight publishes holding quota.
quotaLeft :: Engine -> Word16
quotaLeft engine
  | held >= limit = 0
  | otherwise = limit - held
  where
    limit :: Word16
    limit = negotiatedServerReceiveMax (engineNegotiated engine)

    held :: Word16
    held = fromIntegral (length (filter flightHoldsQuota (toList (engineInFlight engine))))

-- | A request not yet sent. A publish keeps the time its message expires, if
-- it does.
data Waiting
  = WaitingPublish RequestId (Message PublishProperties) (Maybe MonoTime)
  | WaitingSubscribe RequestId (NonEmpty Subscription) SubscribeProperties
  | WaitingUnsubscribe RequestId (NonEmpty SubscriptionFilter) UnsubscribeProperties
  deriving stock (Eq, Ord, Show)

waitingRequestId :: Waiting -> RequestId
waitingRequestId (WaitingPublish requestId _ _) = requestId
waitingRequestId (WaitingSubscribe requestId _ _) = requestId
waitingRequestId (WaitingUnsubscribe requestId _ _) = requestId

isWaitingPublish :: Waiting -> Bool
isWaitingPublish WaitingPublish {} = True
isWaitingPublish _ = False

data PendingAck = PendingAck
  { pendingPacketId :: PacketId
  , pendingQoS :: QoS
  , pendingAwaiting :: Bool
  }
  deriving stock (Eq, Ord, Show)

live :: Engine -> Bool
live engine = engineConnState engine `elem` [Connecting, Connected]

toIdle :: Engine -> Engine
toIdle engine =
  (resetTimers engine)
    { engineConnState = Idle
    , engineAuthExchange = NoExchange
    }

resetTimers :: Engine -> Engine
resetTimers engine = engine {engineLastSent = Nothing, enginePingSent = Nothing}

stamp :: Engine -> Engine
stamp engine = engine {engineLastSent = engineClock engine}

checkOutbound :: Engine -> Packet -> Maybe LocalError
checkOutbound engine packet =
  case encodedLength (engineVersion engine) packet of
    Left err -> Just (InvalidRequest err)
    Right size
      | Just limit <- negotiatedSendMaxPacket (engineNegotiated engine)
      , toInteger size > toInteger limit ->
          Just PacketTooLarge
      | otherwise -> Nothing

forgetFlows :: Engine -> Engine
forgetFlows engine =
  engine
    { engineInFlight = mempty
    , engineInboundQoS2 = mempty
    }

disconnectWith :: ReasonCode -> Disconnect
disconnectWith reason =
  Disconnect
    { disconnectReason = reason
    , disconnectProperties =
        DisconnectProperties
          { propSessionExpiryInterval = 0
          , propServerReference = Text.empty
          , propReasonString = Nothing
          , propUserProperties = []
          }
    }

successAck :: PacketId -> SomeAck ReasonCode
successAck packetId =
  SomeAck
    { ackPacketId = packetId
    , ackReason = reasonSuccess
    , ackProperties = AckProperties {propReasonString = Nothing, propUserProperties = []}
    }

textToMaybe :: Text -> Maybe Text
textToMaybe text
  | Text.null text = Nothing
  | otherwise = Just text

nanosPerSecond :: Word64
nanosPerSecond = 1000000000

-- | A transition reads the configuration, reads and changes the engine, and
-- emits the outputs for the runtime, in order.
type Transition = RWS Config [Output] Engine

-- | Complete a request, with the outcome the caller is waiting for.
complete :: RequestId -> Outcome -> Transition ()
complete requestId outcome = tell [Complete requestId outcome]

-- | Send a packet to the server.
send :: Packet -> Transition ()
send packet = tell [Send packet]

-- | Change the engine, forcing the new state.
update :: (Engine -> Engine) -> Transition ()
update f = do
  engine <- get
  put $! f engine