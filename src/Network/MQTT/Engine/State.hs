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
    -- * SessionState
    SessionState (..),
    -- ** Basic Operations
    defaultSession,
    -- * InFlight
    InFlight (..),
    unsent,
    Hold (..),
    Stage (..),
    PublishWait (..),
    -- * FlightTotals
    FlightTotals (..),
    -- ** Basic Operations
    flightTotals,
    setFlights,
    addFlight,
    findInFlight,
    removeFlight,
    adjustFlight,
    quotaLeft,
    WaitingPublish (..),
    waitingPublishId,
    WaitingRequest (..),
    waitingRequestId,
    PendingAck (..),
    Transition,
    complete,
    send,
    update,
    live,
    toIdle,
    Timers (..),
    startTimers,
    adjustTimers,
    stamp,
    heard,
    resumeReading,
    checkOutbound,
    checkOutboundWith,
    outboundSize,
    withinSendLimit,
    forgetFlows,
    disconnectWith,
    successAck,
    textToMaybe,
    nanosPerSecond,
    seconds
  )
where

import Control.DeepSeq (NFData)
import Control.Monad.Trans.RWS.Strict (RWS, get, put, tell)
import Data.Data (Data)
import Data.IntMap.Strict (IntMap)
import Data.IntMap.Strict qualified as IntMap
import Data.List.NonEmpty (NonEmpty)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe)
import Data.Sequence (Seq)
import Data.Set (Set)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16, Word64)
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Nanotime (MonoTime (..), TimeDelta, timeDeltaFromNanos)

import Data.Default (Default (..))
import Network.MQTT.Codec (PayloadCheck (..), encodedLengthWith)
import Network.MQTT.Core (ClientId, PacketId (..), ProtocolVersion (..),
                          QoS (..))
import Network.MQTT.Engine.Config (Config)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome)
import Network.MQTT.Engine.Output (Output (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Orphans ()
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.Packet.Subscribe (SubscribeProperties)
import Network.MQTT.Packet.Unsubscribe (UnsubscribeProperties)
import Network.MQTT.Property (KeepAlive (..), PacketSize, ReceiveMaximum (..),
                              SessionExpiryInterval (..), TopicAlias,
                              word32ToPacketSize)
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (Subscription, SubscriptionFilter)
import Network.MQTT.Topic (Topic)

-- Engine ----------------------------------------------------------------------

data Engine = Engine
  { engineVersion          :: !ProtocolVersion
  , engineConnState        :: !ConnState
  , engineNegotiated       :: !Negotiated
  , engineInFlight         :: !(IntMap InFlight)
    -- ^ the flights, keyed in the order they were sent
  , engineFlightTotals     :: !FlightTotals
  , engineWaitingPublishes :: !(Seq WaitingPublish)
  , engineWaitingRequests  :: !(Seq WaitingRequest)
  , engineInboundQoS2      :: !(Set PacketId)
  , engineInboundUnacked   :: !(Set PacketId)
  , engineAckQueue         :: !(Seq PendingAck)
  , engineAliasSend        :: !(Map Topic TopicAlias)
  , engineAliasReceive     :: !(Map TopicAlias Topic)
  , engineTimers           :: !(Maybe Timers)
    -- ^ the keep-alive times of the connection, while one is open or opening
  , engineConnectRequest   :: !(Maybe RequestId)
  , engineSession          :: !SessionState
  , engineClock            :: !MonoTime
    -- ^ the time of the step under way
  , engineAuthExchange     :: !AuthExchange
  }
  deriving stock (Eq, Generic, Ord, Show)
  deriving anyclass (NFData)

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
    , engineFlightTotals = flightTotals mempty
    , engineWaitingPublishes = mempty
    , engineWaitingRequests = mempty
    , engineInboundQoS2 = mempty
    , engineInboundUnacked = mempty
    , engineAckQueue = mempty
    , engineAliasSend = mempty
    , engineAliasReceive = mempty
    , engineTimers = Nothing
    , engineConnectRequest = def
    , engineSession = def
    , engineClock = MonoTime 0
    , engineAuthExchange = def
    }

-- ConnState -------------------------------------------------------------------

data ConnState
  = Idle
  | Connecting
  | Connected
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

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
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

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
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- AuthTurn --------------------------------------------------------------------

-- | Who acts next in an exchange: the server, or the handler answering the
-- server's AUTH.
data AuthTurn
  = ServerTurn
  | HandlerTurn
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- Negotiated ------------------------------------------------------------------

data Negotiated = Negotiated
  { negotiatedKeepAlive         :: {-# UNPACK #-} !KeepAlive
  , negotiatedSendMaxPacket     :: {-# UNPACK #-} !PacketSize
  , negotiatedReceiveMaxPacket  :: {-# UNPACK #-} !PacketSize
  , negotiatedSendAliasMax      :: {-# UNPACK #-} !Word16
  , negotiatedReceiveAliasMax   :: {-# UNPACK #-} !Word16
  , negotiatedMaxQoS            :: QoS
  , negotiatedRetainAvailable   :: Bool
  , negotiatedWildcardAvailable :: Bool
  , negotiatedSharedAvailable   :: Bool
  , negotiatedSubIdAvailable    :: Bool
  , negotiatedAuthMethod        :: {-# UNPACK #-} !Text
    -- ^ the Authentication Method of the CONNECT; empty when it had none
  , negotiatedReceiveQuota      :: {-# UNPACK #-} !ReceiveMaximum
  , negotiatedServerReceiveMax  :: {-# UNPACK #-} !ReceiveMaximum
  , negotiatedProblemInfoOff    :: Bool
  , negotiatedConnectExpiry     :: {-# UNPACK #-} !SessionExpiryInterval
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | Implemented via 'defaultNegotiated'.
--
-- @since 1.0.0
instance Default Negotiated where
  def = defaultNegotiated

-- Negotiated - Basic Operations ----------------------------------------------

defaultNegotiated :: Negotiated
defaultNegotiated =
  Negotiated
    { negotiatedKeepAlive = def
    , negotiatedSendMaxPacket = def
    , negotiatedReceiveMaxPacket = def
    , negotiatedSendAliasMax = 0
    , negotiatedReceiveAliasMax = 0
    , negotiatedMaxQoS = ExactlyOnce
    , negotiatedRetainAvailable = True
    , negotiatedWildcardAvailable = True
    , negotiatedSharedAvailable = True
    , negotiatedSubIdAvailable = True
    , negotiatedAuthMethod = Text.empty
    , negotiatedReceiveQuota = def
    , negotiatedServerReceiveMax = def
    , negotiatedProblemInfoOff = False
    , negotiatedConnectExpiry = def
    }

-- SessionState ----------------------------------------------------------------

-- | The session the engine holds, and the CONNECT that last opened or resumed
-- it.
data SessionState = SessionState
  { sessionExists   :: Bool
  , sessionClientId :: Maybe ClientId
  , sessionExpiry   :: SessionExpiryInterval
  , sessionAccepted :: Bool
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | Implemented via 'defaultSession'.
--
-- @since 1.0.0
instance Default SessionState where
  def = defaultSession

-- SessionState - Basic Operations ---------------------------------------------

defaultSession :: SessionState
defaultSession =
  SessionState
    { sessionExists = False
    , sessionClientId = Nothing
    , sessionExpiry = def
    , sessionAccepted = False
    }

-- InFlight --------------------------------------------------------------------

-- | A packet identifier in use.
data InFlight = InFlight
  { flightRequestId :: !(Maybe RequestId)
    -- ^ the request to answer. A publish restored from a store has none.
  , flightPacketId  :: !PacketId
  , flightStage     :: !Stage
  , flightHold      :: !Hold
  }
  deriving stock (Eq, Generic, Ord, Show)
  deriving anyclass (NFData)

-- | Whether the flight is a publish of a resumed session that has not been
-- sent again on this connection.
unsent :: InFlight -> Bool
unsent InFlight {flightStage = Published {}, flightHold = NotHolding} = True
unsent _                                                              = False

-- Hold ------------------------------------------------------------------------

-- | What a flight holds of the send quota on this connection.
data Hold
  = Holding
    -- ^ a publish sent on this connection, holding a unit of the quota until
    -- its flow ends
  | NotHolding
    -- ^ nothing: a SUBSCRIBE or UNSUBSCRIBE, or a flow of a resumed session.
    -- A publish among them is still to be sent again.
  | Dropped
    -- ^ nothing: a publish not sent again when its session resumed. It keeps
    -- its identifier until the server's acknowledgements end it.
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- Stage -----------------------------------------------------------------------

-- | What an in-flight request waits for. A publish keeps its message as
-- requested and the time the message expires, if it does.
data Stage
  = Published PublishWait (Message Topic PublishProperties) (Maybe MonoTime)
  | AwaitingPubcomp
  | AwaitingSuback Int
  | AwaitingUnsuback Int
  deriving stock (Eq, Generic, Ord, Show)
  deriving anyclass (NFData)

-- PublishWait -----------------------------------------------------------------

-- | The acknowledgement a PUBLISH waits for: PUBACK at QoS 1, PUBREC at
-- QoS 2.
data PublishWait
  = AwaitingAck
  | AwaitingRec
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- FlightTotals ----------------------------------------------------------------

-- | Totals over 'engineInFlight', kept in step with it so that a publish does
-- not walk every flight. 'engineInFlight' is changed only through
-- 'setFlights', 'addFlight', 'removeFlight' and 'adjustFlight'.
data FlightTotals = FlightTotals
  { totalsInUse  :: !(Map PacketId Int)
    -- ^ the packet identifiers of the flights, each with its key in
    -- 'engineInFlight'
  , totalsHeld   :: !Int
    -- ^ the flights holding a unit of the send quota
  , totalsUnsent :: !Int
    -- ^ the flights that are 'unsent'
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- FlightTotals - Basic Operations ---------------------------------------------

-- | The totals of these flights.
flightTotals :: IntMap InFlight -> FlightTotals
flightTotals = IntMap.foldrWithKey counted FlightTotals {totalsInUse = mempty, totalsHeld = 0, totalsUnsent = 0}

counted :: Int -> InFlight -> FlightTotals -> FlightTotals
counted key flight totals =
  FlightTotals
    { totalsInUse = Map.insert (flightPacketId flight) key (totalsInUse totals)
    , totalsHeld = totalsHeld totals + fromEnum (flightHold flight == Holding)
    , totalsUnsent = totalsUnsent totals + fromEnum (unsent flight)
    }

uncounted :: InFlight -> FlightTotals -> FlightTotals
uncounted flight totals =
  FlightTotals
    { totalsInUse = Map.delete (flightPacketId flight) (totalsInUse totals)
    , totalsHeld = totalsHeld totals - fromEnum (flightHold flight == Holding)
    , totalsUnsent = totalsUnsent totals - fromEnum (unsent flight)
    }

-- | Replace the flights.
setFlights :: IntMap InFlight -> Engine -> Engine
setFlights flights engine = engine {engineInFlight = flights, engineFlightTotals = flightTotals flights}

-- | Add a flight after the others.
addFlight :: InFlight -> Engine -> Engine
addFlight flight engine =
  engine
    { engineInFlight = IntMap.insert key flight (engineInFlight engine)
    , engineFlightTotals = counted key flight (engineFlightTotals engine)
    }
  where
    key :: Int
    key = maybe 0 (succ . fst) (IntMap.lookupMax (engineInFlight engine))

-- | The key of the flight with this packet identifier, which no two flights
-- share.
flightKey :: PacketId -> Engine -> Maybe Int
flightKey packetId engine = Map.lookup packetId (totalsInUse (engineFlightTotals engine))

-- | The flight with this packet identifier, if there is one.
findInFlight :: PacketId -> Engine -> Maybe InFlight
findInFlight packetId engine = do
  key <- flightKey packetId engine
  IntMap.lookup key (engineInFlight engine)

-- | Take out the flight with this packet identifier, if there is one.
removeFlight :: PacketId -> Engine -> Engine
removeFlight packetId engine = fromMaybe engine do
  key <- flightKey packetId engine
  flight <- IntMap.lookup key (engineInFlight engine)
  pure
    engine
      { engineInFlight = IntMap.delete key (engineInFlight engine)
      , engineFlightTotals = uncounted flight (engineFlightTotals engine)
      }

-- | Change the flight with this packet identifier, if there is one.
adjustFlight :: (InFlight -> InFlight) -> PacketId -> Engine -> Engine
adjustFlight change packetId engine = fromMaybe engine do
  key <- flightKey packetId engine
  flight <- IntMap.lookup key (engineInFlight engine)
  pure
    engine
      { engineInFlight = IntMap.insert key (change flight) (engineInFlight engine)
      , engineFlightTotals = counted key (change flight) (uncounted flight (engineFlightTotals engine))
      }

-- | The publishes the server will still accept: its Receive Maximum less the
-- in-flight publishes holding quota.
quotaLeft :: Engine -> Word16
quotaLeft engine = limit - fromIntegral (min (fromIntegral limit) held)
  where
    limit :: Word16
    limit = getReceiveMaximum (negotiatedServerReceiveMax (engineNegotiated engine))

    held :: Int
    held = totalsHeld (engineFlightTotals engine)

-- | A publish not yet sent, with the time its message expires, if it does,
-- and the size its PUBLISH was checked at.
data WaitingPublish = WaitingPublish RequestId (Message Topic PublishProperties) (Maybe MonoTime) Int
  deriving stock (Eq, Generic, Ord, Show)
  deriving anyclass (NFData)

waitingPublishId :: WaitingPublish -> RequestId
waitingPublishId (WaitingPublish requestId _ _ _) = requestId

-- | A SUBSCRIBE or UNSUBSCRIBE not yet sent.
data WaitingRequest
  = WaitingSubscribe RequestId (NonEmpty Subscription) SubscribeProperties
  | WaitingUnsubscribe RequestId (NonEmpty SubscriptionFilter) UnsubscribeProperties
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

waitingRequestId :: WaitingRequest -> RequestId
waitingRequestId (WaitingSubscribe requestId _ _)   = requestId
waitingRequestId (WaitingUnsubscribe requestId _ _) = requestId

data PendingAck = PendingAck
  { pendingPacketId :: PacketId
  , pendingQoS      :: QoS
  , pendingAwaiting :: Bool
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

live :: Engine -> Bool
live engine = engineConnState engine /= Idle

toIdle :: Engine -> Engine
toIdle engine =
  engine
    { engineConnState = Idle
    , engineAuthExchange = NoExchange
    , engineTimers = Nothing
    }

-- Timers ----------------------------------------------------------------------

-- | The keep-alive times of a connection.
data Timers = Timers
  { timersLastSent     :: !MonoTime
    -- ^ when the last packet was sent
  , timersLastReceived :: !MonoTime
    -- ^ when the last packet was received
  , timersPingSent     :: !(Maybe MonoTime)
    -- ^ when the PINGREQ still awaiting its PINGRESP was sent
  , timersReadPaused   :: !Bool
    -- ^ the runtime is not reading, so no PINGRESP can arrive
  }
  deriving stock (Eq, Generic, Ord, Show)
  deriving anyclass (NFData)

-- | Start the timers of a connection opening now.
startTimers :: Engine -> Engine
startTimers engine =
  engine
    { engineTimers =
        Just
          Timers
            { timersLastSent = engineClock engine
            , timersLastReceived = engineClock engine
            , timersPingSent = Nothing
            , timersReadPaused = False
            }
    }

-- | Change the timers, when a connection has them.
adjustTimers :: (Timers -> Timers) -> Engine -> Engine
adjustTimers change engine = case engineTimers engine of
  Nothing     -> engine
  Just timers -> engine {engineTimers = Just $! change timers}

stamp :: Engine -> Engine
stamp engine = adjustTimers (\timers -> timers {timersLastSent = engineClock engine}) engine

heard :: Engine -> Engine
heard engine = adjustTimers (\timers -> timers {timersLastReceived = engineClock engine}) engine

-- | The runtime reads again. What it did not read while paused is not held
-- against the server: the wait for PINGRESP starts over.
resumeReading :: Engine -> Engine
resumeReading engine = adjustTimers resumed engine
  where
    now :: MonoTime
    !now = engineClock engine

    resumed :: Timers -> Timers
    resumed timers =
      timers
        { timersReadPaused = False
        , timersLastReceived = now
        , timersPingSent = now <$ timersPingSent timers
        }

checkOutbound :: Engine -> Packet -> Maybe LocalError
checkOutbound = checkOutboundWith CheckPayload

-- | 'checkOutbound', with or without the check of a UTF-8 payload.
checkOutboundWith :: PayloadCheck -> Engine -> Packet -> Maybe LocalError
checkOutboundWith check engine = either Just (const Nothing) . outboundSize check engine

-- | The encoded size of a packet that may be sent.
outboundSize :: PayloadCheck -> Engine -> Packet -> Either LocalError Int
outboundSize check engine packet =
  case encodedLengthWith check (engineVersion engine) packet of
    Left err -> Left (InvalidRequest err)
    Right size
      | withinSendLimit engine size -> Right size
      | otherwise -> Left PacketTooLarge

-- | Whether a packet of this size is within the server's Maximum Packet Size.
-- 'PacketSizeUnspecified' is above every size.
withinSendLimit :: Engine -> Int -> Bool
withinSendLimit engine size =
  word32ToPacketSize (fromIntegral size) <= negotiatedSendMaxPacket (engineNegotiated engine)

forgetFlows :: Engine -> Engine
forgetFlows engine = (setFlights mempty engine) {engineInboundQoS2 = mempty}

disconnectWith :: ReasonCode -> Disconnect
disconnectWith reason =
  Disconnect
    { disconnectReason = reason
    , disconnectProperties = def
    }

successAck :: PacketId -> SomeAck ReasonCode
successAck packetId =
  SomeAck
    { ackPacketId = packetId
    , ackReason = ReasonSuccess
    , ackProperties = def
    }

textToMaybe :: Text -> Maybe Text
textToMaybe text
  | Text.null text = Nothing
  | otherwise = Just text

nanosPerSecond :: Word64
nanosPerSecond = 1000000000

-- | This many seconds.
seconds :: Integral a => a -> TimeDelta
seconds n = timeDeltaFromNanos (toInteger n * toInteger nanosPerSecond)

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
