{-# LANGUAGE MultiWayIf #-}

module Network.MQTT.Engine.Outbound
  (
    startPublish,
    startRequest,
    draftPublish,
    subscribePacket,
    unsubscribePacket,
    drainWaiting,
    resumeSession,
    receivePubAck,
    receivePubRec,
    receivePubComp,
    receiveSubAck,
    receiveUnsubAck
  )
where

import Control.Applicative (Alternative (..))
import Control.Monad (forM_, when)
import Control.Monad.Trans.RWS.Strict (get)
import Data.Foldable (find, toList)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isNothing)
import Data.Sequence qualified as Seq
import Nanotime (MonoTime)

import Network.MQTT.Codec (PayloadCheck (..))
import Network.MQTT.Codec.Primitive (maxVarInt)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..),
                          integralToPacketId)
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Engine.Close (protocolError)
import Network.MQTT.Engine.Expiry (ageMessage, ageSent, expiryDeadline,
                                   remainingExpiry)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.State
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (Ack, SomeAck (..), SubAck, UnsubAck)
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties (..),
                                    PublishTopic (..))
import Network.MQTT.Packet.Subscribe (Subscribe (..), SubscribeProperties)
import Network.MQTT.Packet.Subscribe qualified as Subscribe
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..), UnsubscribeProperties)
import Network.MQTT.Property (SubscriptionIdentifier (NoSubscriptionIdentifier),
                              TopicAlias (..))
import Network.MQTT.ReasonCode (ReasonCode, reasonIsFailure)
import Network.MQTT.Subscription (Subscription (..), SubscriptionFilter,
                                  hasWildcard, isShared)
import Network.MQTT.Topic (Topic (..))

startPublish :: RequestId -> Message Topic PublishProperties -> Transition ()
startPublish requestId message = do
  engine <- get

  let deadline :: Maybe MonoTime
      deadline = expiryDeadline (engineClock engine) message

  let publish :: Publish
      publish = publishWith Nothing message

  case publishRefusal engine message of
    _ | engineConnState engine /= Connected -> complete requestId (LocalFailure NotConnected)
    Left err -> complete requestId (LocalFailure err)
    Right size
      | messageQoS message == AtMostOnce ->
          case wirePublish engine deadline (Just size) publish of
            Left err -> complete requestId (LocalFailure err)
            Right (wire, aliases) -> do
              update (\e -> stamp e {engineAliasSend = aliases})
              send (PublishPacket wire)
              complete requestId PublishSent
      | otherwise -> do
          update (\e -> e {engineWaitingPublishes = engineWaitingPublishes e Seq.|> WaitingPublish requestId message deadline size})
          drainPublishes

publishWith :: Maybe PacketId -> Message Topic PublishProperties -> Publish
publishWith packetId message =
  Publish
    { publishDup = False
    , publishPacketId = packetId
    , publishMessage = message {messageTopic = Named (messageTopic message)}
    }

sendTracked :: RequestId -> Message Topic PublishProperties -> Maybe MonoTime -> Int -> PacketId -> Transition ()
sendTracked requestId message deadline size packetId = do
  engine <- get
  case wirePublish engine deadline (Just size) publish of
    Left err -> complete requestId (LocalFailure err)
    Right (wire, aliases) -> do
      update (\e -> stamp (addFlight inFlight e) {engineAliasSend = aliases})
      send (PublishPacket wire)
  where
    publish :: Publish
    publish = publishWith (Just packetId) message

    inFlight :: InFlight
    inFlight =
      InFlight
        { flightRequestId = Just requestId,
          flightPacketId = packetId,
          flightStage = Published wait message deadline,
          flightHold = Holding
        }

    wait :: PublishWait
    wait =
      case messageQoS message of
        ExactlyOnce -> AwaitingRec
        _           -> AwaitingAck

-- | Why a publish is refused, or the size of its PUBLISH.
publishRefusal :: Engine -> Message Topic PublishProperties -> Either LocalError Int
publishRefusal engine message
  | not (null (propSubscriptionIdentifiers (messageProperties message))) = Left SubscriptionIdentifierNotAllowed
  | Just err <- limitRefusal engine message = Left err
  | otherwise = outboundSize CheckPayload engine (draftPublish message)

-- | The PUBLISH of a message before its packet identifier is chosen, with a
-- placeholder where it will have one.
draftPublish :: Message Topic PublishProperties -> Packet
draftPublish message =
  PublishPacket (publishWith (if messageQoS message == AtMostOnce then Nothing else Just (PacketId 1)) message)

limitRefusal :: Engine -> Message Topic PublishProperties -> Maybe LocalError
limitRefusal engine message
  | messageQoS message > negotiatedMaxQoS negotiated = Just QoSNotSupported
  | messageRetain message && not (negotiatedRetainAvailable negotiated) = Just RetainNotSupported
  | otherwise = Nothing
  where
    negotiated = engineNegotiated engine

-- | The PUBLISH with its message as this ages it, unless the message has
-- expired.
agedPublish ::
  (Message PublishTopic PublishProperties -> Maybe (Message PublishTopic PublishProperties)) -> Publish -> Either LocalError Publish
agedPublish age publish =
  maybe (Left MessageExpired) (\aged -> Right publish {publishMessage = aged}) (age (publishMessage publish))

-- | The PUBLISH as it first goes on the wire: with the seconds its message
-- has left, and a topic alias where one fits. The caller has checked that it
-- can be sent without one, at this size when it gives one.
wirePublish :: Engine -> Maybe MonoTime -> Maybe Int -> Publish -> Either LocalError (Publish, Map Topic TopicAlias)
wirePublish engine deadline size publish =
  aliasFor engine size <$> agedPublish (ageMessage (remainingExpiry engine deadline)) publish

aliasFor :: Engine -> Maybe Int -> Publish -> (Publish, Map Topic TopicAlias)
aliasFor engine size publish = fromMaybe (publish, engineAliasSend engine) (aliased engine size publish)

-- | The most bytes a topic alias adds to a PUBLISH: three of the property,
-- and one more in each of the Property Length and the Remaining Length.
aliasGrowth :: Int
aliasGrowth = 5

-- | The PUBLISH with a topic alias, when the connection has one to give and
-- the aliased packet can be sent. With the size of the PUBLISH as it is, an
-- aliased packet that must fit is not encoded to check it.
aliased :: Engine -> Maybe Int -> Publish -> Maybe (Publish, Map Topic TopicAlias)
aliased engine size publish = find (fits . fst) candidates
  where
    table = engineAliasSend engine
    message = publishMessage publish
    aliasMax = negotiatedSendAliasMax (engineNegotiated engine)
    next = Map.size table + 1

    candidates
      | engineVersion engine /= MQTT50 = []
      | Named topic <- messageTopic message =
          case Map.lookup topic table of
            Just alias -> [(withTopic (AliasOnly alias), table)]
            Nothing
              | next <= fromIntegral aliasMax ->
                  let alias = TopicAlias (fromIntegral next)
                   in [(withTopic (NamedWithAlias topic alias), Map.insert topic alias table)]
              | otherwise -> []
      | otherwise = []

    withTopic :: PublishTopic -> Publish
    withTopic topic = publish {publishMessage = message {messageTopic = topic}}

    -- The payload was checked before the alias was chosen.
    fits p = any roomy size || isNothing (checkOutboundWith TrustPayload engine (PublishPacket p))

    roomy :: Int -> Bool
    roomy n = n + aliasGrowth <= maxVarInt && withinSendLimit engine (n + aliasGrowth)

-- | The lowest packet identifier not in use. The identifiers in use, in
-- order, hold @i + 1@ at index @i@ up to the first gap, which bisection finds.
allocatePacketId :: Engine -> Maybe PacketId
allocatePacketId engine = integralToPacketId (search 0 (Map.size used) + 1)
  where
    used :: Map PacketId Int
    used = totalsInUse (engineFlightTotals engine)

    search :: Int -> Int -> Int
    search low high
      | low >= high = low
      | getPacketId (fst (Map.elemAt middle used)) == fromIntegral (middle + 1) = search (middle + 1) high
      | otherwise = search low middle
      where
        middle :: Int
        middle = (low + high) `div` 2

publishOpen :: Engine -> Bool
publishOpen engine = quotaLeft engine > 0 && isNothing (pendingResend engine)

startRequest :: WaitingRequest -> Transition ()
startRequest request = do
  engine <- get
  if
    | engineConnState engine /= Connected -> refuse NotConnected
    | Just err <- requestRefusal engine request -> refuse err
    | otherwise -> do
        update (\e -> e {engineWaitingRequests = engineWaitingRequests e Seq.|> request})
        drainRequests
  where
    refuse :: LocalError -> Transition ()
    refuse err = complete (waitingRequestId request) (LocalFailure err)

sendRequest :: WaitingRequest -> PacketId -> Transition ()
sendRequest request packetId = do
  update (stamp . addFlight flight)
  send (requestPacket request packetId)
  where
    flight :: InFlight
    flight =
      InFlight
        { flightRequestId = Just (waitingRequestId request),
          flightPacketId = packetId,
          flightStage = requestStage request,
          flightHold = NotHolding
        }

-- | The SUBSCRIBE or UNSUBSCRIBE of a request, with this packet identifier.
requestPacket :: WaitingRequest -> PacketId -> Packet
requestPacket (WaitingSubscribe _ subscriptions properties) = subscribePacket subscriptions properties
requestPacket (WaitingUnsubscribe _ filters properties) = unsubscribePacket filters properties

requestStage :: WaitingRequest -> Stage
requestStage (WaitingSubscribe _ subscriptions _) = AwaitingSuback (length subscriptions)
requestStage (WaitingUnsubscribe _ filters _) = AwaitingUnsuback (length filters)

subscribePacket :: NonEmpty Subscription -> SubscribeProperties -> PacketId -> Packet
subscribePacket subscriptions properties packetId =
  SubscribePacket
    Subscribe
      { subscribePacketId = packetId
      , subscribeProperties = properties
      , subscribeSubscriptions = subscriptions
      }

unsubscribePacket :: NonEmpty SubscriptionFilter -> UnsubscribeProperties -> PacketId -> Packet
unsubscribePacket filters properties packetId =
  UnsubscribePacket
    Unsubscribe
      { unsubscribePacketId = packetId
      , unsubscribeProperties = properties
      , unsubscribeFilters = filters
      }

-- | Once connected, resend the unacknowledged publishes and then send the
-- queued requests, as far as the quota and the packet identifiers allow.
drainWaiting :: Transition ()
drainWaiting = do
  engine <- get
  when (engineConnState engine == Connected) $ do
    drainResends
    drainQueue

drainResends :: Transition ()
drainResends = do
  engine <- get
  case pendingResend engine of
    Just packetId
      | quotaLeft engine > 0 -> do
        resendPublish packetId
        drainResends
    _ -> pure ()

-- | The subscribes and unsubscribes go first: they wait only for a packet
-- identifier, and a publish waits for the quota too.
drainQueue :: Transition ()
drainQueue = do
  drainRequests
  drainPublishes

drainRequests :: Transition ()
drainRequests = do
  engine <- get
  case (engineWaitingRequests engine, allocatePacketId engine) of
    (request Seq.:<| rest, Just packetId) -> do
      update (\e -> e {engineWaitingRequests = rest})
      sendRequest request packetId
      drainRequests
    _ -> pure ()

drainPublishes :: Transition ()
drainPublishes = do
  engine <- get
  case (engineWaitingPublishes engine, allocatePacketId engine) of
    (WaitingPublish requestId message deadline size Seq.:<| rest, Just packetId)
      | publishOpen engine -> do
          update (\e -> e {engineWaitingPublishes = rest})
          sendTracked requestId message deadline size packetId
          drainPublishes
    _ -> pure ()

requestRefusal :: Engine -> WaitingRequest -> Maybe LocalError
requestRefusal engine request =
  case request of
    WaitingSubscribe _ subscriptions properties
      | Just err <- subscribeRefusal engine subscriptions properties -> Just err
    _ -> checkOutbound engine (requestPacket request (PacketId 1))

-- | A SUBSCRIBE the server said it does not support is a Protocol Error there
-- (v5 §3.2.2.3.11 to §3.2.2.3.13), so it is refused here.
subscribeRefusal :: Engine -> NonEmpty Subscription -> SubscribeProperties -> Maybe LocalError
subscribeRefusal engine subscriptions properties
  | any isShared filters && not (negotiatedSharedAvailable negotiated) = Just SharedNotSupported
  | any hasWildcard filters && not (negotiatedWildcardAvailable negotiated) = Just WildcardNotSupported
  | Subscribe.propSubscriptionIdentifier properties /= NoSubscriptionIdentifier && not (negotiatedSubIdAvailable negotiated) =
      Just SubscriptionIdentifierNotSupported
  | otherwise = Nothing
  where
    negotiated :: Negotiated
    negotiated = engineNegotiated engine

    filters :: NonEmpty SubscriptionFilter
    filters = fmap subscriptionFilter subscriptions

-- | The packet identifier of the first publish not yet sent again.
pendingResend :: Alternative m => Engine -> m PacketId
pendingResend engine
  | totalsUnsent (engineFlightTotals engine) == 0 = empty
  | otherwise = maybe empty (pure . flightPacketId) (find unsent (engineInFlight engine))

-- | On a resumed session, resend the releases of the publishes awaiting
-- PUBCOMP, in flight order. 'drainWaiting' resends the publishes.
resumeSession :: Transition ()
resumeSession = do
  engine <- get
  forM_ (engineInFlight engine) \flight ->
    when (flightStage flight == AwaitingPubcomp) do
      update stamp
      send (PubRelPacket (successAck (flightPacketId flight)))

-- | Send the publish with this packet identifier again, unless it was
-- dropped.
resendPublish :: PacketId -> Transition ()
resendPublish packetId = do
  engine <- get
  case findInFlight packetId engine of
    Just flight@InFlight {flightHold = NotHolding, flightStage = Published wait message deadline} ->
      resend engine flight wait deadline message
    _ -> pure ()
  where
    resend :: Engine -> InFlight -> PublishWait -> Maybe MonoTime -> Message Topic PublishProperties -> Transition ()
    resend engine flight wait deadline message =
      case checked of
        Left err -> do
          update (adjustFlight (\f -> f {flightRequestId = Nothing, flightHold = Dropped}) packetId)
          mapM_ (`complete` LocalFailure err) (flightRequestId flight)
        Right (wire, aliases) -> do
          update (\e -> stamp (adjustFlight (\f -> f {flightHold = Holding}) packetId e) {engineAliasSend = aliases})
          send (PublishPacket wire)
      where
        resent :: Publish
        resent = (publishWith (Just (flightPacketId flight)) message) {publishDup = True}

        checked :: Either LocalError (Publish, Map Topic TopicAlias)
        checked = do
          mapM_ Left (limitRefusal engine message)
          aged <- agedPublish (ageSent wait (remainingExpiry engine deadline)) resent
          wired aged

        -- A resend was last checked under another connection's limits. Its
        -- payload was checked when it was first published, or when its
        -- session was loaded.
        wired :: Publish -> Either LocalError (Publish, Map Topic TopicAlias)
        wired aged =
          case aliased engine Nothing aged of
            Just withAlias -> Right withAlias
            Nothing -> maybe (Right (aged, engineAliasSend engine)) Left (checkOutboundWith TrustPayload engine (PublishPacket aged))

receivePubAck :: Ack -> Transition ()
receivePubAck ack = do
  engine <- get
  case findInFlight (ackPacketId ack) engine of
    Just InFlight {flightRequestId = requestId, flightStage = Published AwaitingAck _ _} ->
      finishInFlight (ackPacketId ack) requestId (publishOutcome (ackReason ack))
    Just _ -> protocolError PubAckNotAwaiting
    _ -> pure ()

-- | A PUBACK with a reason code of 0x80 or more says the server did not
-- accept the message (v5 §3.4.2.1).
publishOutcome :: ReasonCode -> Outcome
publishOutcome reason
  | reasonIsFailure reason = PublishRejected reason
  | otherwise = PublishAcknowledged reason

receivePubRec :: Ack -> Transition ()
receivePubRec ack = do
  engine <- get
  case findInFlight (ackPacketId ack) engine of
    Just flight@InFlight {flightStage = Published AwaitingRec _ _}
      | reasonIsFailure (ackReason ack) ->
          finishInFlight (ackPacketId ack) (flightRequestId flight) (PublishRejected (ackReason ack))
      | otherwise -> do
          update (stamp . addFlight (released flight) . removeFlight (ackPacketId ack))
          send (PubRelPacket (successAck (flightPacketId flight)))
    -- A PUBREC repeated after our PUBREL, for a duplicate the server took, is
    -- not an error.
    Just InFlight {flightStage = AwaitingPubcomp} -> pure ()
    Just _ -> protocolError PubRecNotAwaiting
    _ -> pure ()
  where
    -- A publish dropped on resume that the server acknowledges after all is
    -- a release like any other.
    released :: InFlight -> InFlight
    released flight =
      flight
        { flightStage = AwaitingPubcomp
        , flightHold = if flightHold flight == Dropped then NotHolding else flightHold flight
        }

receivePubComp :: Ack -> Transition ()
receivePubComp ack = do
  engine <- get
  case findInFlight (ackPacketId ack) engine of
    Just InFlight {flightRequestId = requestId, flightStage = AwaitingPubcomp} ->
      finishInFlight (ackPacketId ack) requestId (PublishAcknowledged (ackReason ack))
    _ -> pure ()

finishInFlight :: PacketId -> Maybe RequestId -> Outcome -> Transition ()
finishInFlight packetId requestId outcome = do
  update (removeFlight packetId)
  mapM_ (`complete` outcome) requestId
  drainWaiting

receiveSubAck :: SubAck -> Transition ()
receiveSubAck subAck = do
  engine <- get
  case findInFlight (ackPacketId subAck) engine of
    Just InFlight {flightRequestId = requestId, flightStage = AwaitingSuback count}
      | length reasons /= count ->
          protocolError SubAckReasonCountMismatch
      | otherwise ->
          finishInFlight (ackPacketId subAck) requestId (SubscribeResult (toList reasons))
    _ -> pure ()
  where
    reasons :: NonEmpty ReasonCode
    reasons = ackReason subAck

receiveUnsubAck :: UnsubAck -> Transition ()
receiveUnsubAck unsubAck = do
  engine <- get
  case findInFlight (ackPacketId unsubAck) engine of
    Just InFlight {flightRequestId = requestId, flightStage = AwaitingUnsuback count} ->
      case engineVersion engine of
        MQTT311 -> finishInFlight (ackPacketId unsubAck) requestId (UnsubscribeResult [])
        MQTT50
          | length reasons /= count ->
              protocolError UnsubAckReasonCountMismatch
          | otherwise ->
              finishInFlight (ackPacketId unsubAck) requestId (UnsubscribeResult (toList reasons))
    _ -> pure ()
  where
    reasons :: NonEmpty ReasonCode
    reasons = ackReason unsubAck

