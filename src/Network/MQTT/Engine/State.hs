{-# LANGUAGE DisambiguateRecordFields #-}

module Network.MQTT.Engine.State
  (
    Engine (..),
    newEngine,
    ConnState (..),
    AuthExchange (..),
    Negotiated (..),
    initialNegotiated,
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
    defaultReceiveMaximum,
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

data Engine = Engine
  { engineVersion :: ProtocolVersion
  , engineConnState :: ConnState
  , engineNegotiated :: Negotiated
  , engineReserved :: Set PacketId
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
  , engineCleanStart :: Bool
  , engineHasSession :: Bool
  , engineSessionClientId :: Maybe ClientId
  , engineSessionExpiry :: Word32
  , engineAccepted :: Bool
  , engineClock :: Maybe MonoTime
  , engineAuthExchange :: AuthExchange
  , engineAuthPending :: Bool
  }
  deriving stock (Eq, Show)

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

newEngine :: ProtocolVersion -> Engine
newEngine version =
  Engine
    { engineVersion = version
    , engineConnState = Idle
    , engineNegotiated = initialNegotiated
    , engineReserved = mempty
    , engineInFlight = mempty
    , engineWaiting = mempty
    , engineInboundQoS2 = mempty
    , engineInboundUnacked = mempty
    , engineAckQueue = mempty
    , engineAliasSend = mempty
    , engineAliasReceive = mempty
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

data ConnState
  = Idle
  | Connecting
  | Connected
  | Disconnecting
  deriving stock (Eq, Show)

data AuthExchange
  = NoExchange
  | ConnectExchange
  | ReauthExchange RequestId
  deriving stock (Eq, Show)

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
  deriving stock (Eq, Show)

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

data InFlight = InFlight
  { flightRequestId :: RequestId
  , flightPacketId :: PacketId
  , flightStage :: Stage
  , flightHoldsQuota :: Bool
  }
  deriving stock (Eq, Show)

data Stage
  = AwaitingPuback (Message PublishProperties) (Maybe MonoTime)
  | AwaitingPubrec (Message PublishProperties) (Maybe MonoTime)
  | AwaitingPubcomp
  | AwaitingSuback Int
  | AwaitingUnsuback Int
  deriving stock (Eq, Show)

data StageKind
  = PubackStage
  | PubrecStage
  | PubcompStage
  | SubackStage
  | UnsubackStage
  deriving stock (Bounded, Enum, Eq, Show)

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

data Waiting
  = WaitingPublish RequestId (Message PublishProperties) (Maybe MonoTime)
  | WaitingSubscribe RequestId (NonEmpty Subscription) SubscribeProperties
  | WaitingUnsubscribe RequestId (NonEmpty SubscriptionFilter) UnsubscribeProperties
  deriving stock (Eq, Show)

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
  deriving stock (Eq, Show)

live :: Engine -> Bool
live engine = engineConnState engine `elem` [Connecting, Connected]

toIdle :: Engine -> Engine
toIdle engine =
  (resetTimers engine)
    { engineConnState = Idle
    , engineAuthExchange = NoExchange
    , engineAuthPending = False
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
forgetFlows engine = engine {engineInFlight = mempty, engineInboundQoS2 = mempty, engineReserved = mempty}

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

defaultReceiveMaximum :: Word16
defaultReceiveMaximum = 65535

nanosPerSecond :: Word64
nanosPerSecond = 1000000000
