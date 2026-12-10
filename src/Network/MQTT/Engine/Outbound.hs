{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE OverloadedStrings #-}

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
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as Text
import Nanotime (MonoTime)

import Network.MQTT.Core
  ( PacketId (..),
    ProtocolVersion (..),
    QoS (..),
    integralToPacketId
  )
import Network.MQTT.Engine.Close (protocolError)
import Network.MQTT.Engine.Expiry (ageMessage, ageSent, expiryDeadline, remainingExpiry)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.State
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (Ack, SomeAck (..), SubAck, UnsubAck)
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties (..), PublishTopic (..))
import Network.MQTT.Packet.Subscribe (Subscribe (..), SubscribeProperties)
import Network.MQTT.Packet.Subscribe qualified as Subscribe
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..), UnsubscribeProperties)
import Network.MQTT.Property (SubscriptionIdentifier (NoSubscriptionIdentifier), TopicAlias (..))
import Network.MQTT.ReasonCode (ReasonCode, reasonIsFailure)
import Network.MQTT.Subscription
  ( Subscription (..),
    SubscriptionFilter,
    hasWildcard,
    isShared
  )
import Network.MQTT.Topic (TopicName (..))

startPublish :: RequestId -> Message TopicName PublishProperties -> Transition ()
startPublish requestId message = do
  engine <- get

  let deadline :: Maybe MonoTime
      deadline = expiryDeadline (engineClock engine) message

  let publish :: Publish
      publish = publishWith Nothing message

  if
    | engineConnState engine /= Connected ->
        complete requestId (LocalFailure NotConnected)
    | Just err <- publishRefusal engine message ->
        complete requestId (LocalFailure err)
    | messageQoS message == AtMostOnce ->
        case wirePublish engine deadline publish of
          Left err -> complete requestId (LocalFailure err)
          Right (wire, aliases) -> do
            update (\e -> stamp e {engineAliasSend = aliases})
            send (PublishPacket wire)
            complete requestId PublishSent
    | otherwise -> do
        update (\e -> e {engineWaitingPublishes = engineWaitingPublishes e Seq.|> WaitingPublish requestId message deadline})
        drainPublishes

publishWith :: Maybe PacketId -> Message TopicName PublishProperties -> Publish
publishWith packetId message =
  Publish
    { publishDup = False
    , publishPacketId = packetId
    , publishMessage = message {messageTopic = Named (messageTopic message)}
    }

sendTracked :: RequestId -> Message TopicName PublishProperties -> Maybe MonoTime -> PacketId -> Transition ()
sendTracked requestId message deadline packetId = do
  engine <- get
  case wirePublish engine deadline publish of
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
        _ -> AwaitingAck

publishRefusal :: Engine -> Message TopicName PublishProperties -> Maybe LocalError
publishRefusal engine message
  | not (null (propSubscriptionIdentifiers (messageProperties message))) = Just SubscriptionIdentifierNotAllowed
  | Just err <- limitRefusal engine message = Just err
  | otherwise = checkOutbound engine (draftPublish message)

-- | The PUBLISH of a message before its packet identifier is chosen, with a
-- placeholder where it will have one.
draftPublish :: Message TopicName PublishProperties -> Packet
draftPublish message =
  PublishPacket (publishWith (if messageQoS message == AtMostOnce then Nothing else Just (PacketId 1)) message)

limitRefusal :: Engine -> Message TopicName PublishProperties -> Maybe LocalError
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
-- can be sent without one.
wirePublish :: Engine -> Maybe MonoTime -> Publish -> Either LocalError (Publish, Map TopicName TopicAlias)
wirePublish engine deadline publish =
  aliasFor engine <$> agedPublish (ageMessage (remainingExpiry engine deadline)) publish

aliasFor :: Engine -> Publish -> (Publish, Map TopicName TopicAlias)
aliasFor engine publish = fromMaybe (publish, engineAliasSend engine) (aliased engine publish)

-- | The PUBLISH with a topic alias, when the connection has one to give and
-- the aliased packet can be sent.
aliased :: Engine -> Publish -> Maybe (Publish, Map TopicName TopicAlias)
aliased engine publish = find (fits . fst) candidates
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

    fits p = isNothing (checkOutbound engine (PublishPacket p))

-- | The lowest packet identifier not in use. The identifiers in use, in
-- order, hold @i + 1@ at index @i@ up to the first gap, which bisection finds.
allocatePacketId :: Engine -> Maybe PacketId
allocatePacketId engine = integralToPacketId (search 0 (Set.size used) + 1)
  where
    used :: Set PacketId
    used = totalsInUse (engineFlightTotals engine)

    search :: Int -> Int -> Int
    search low high
      | low >= high = low
      | getPacketId (Set.elemAt middle used) == fromIntegral (middle + 1) = search (middle + 1) high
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
    Just index
      | quotaLeft engine > 0 -> do
        resendPublish index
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
    (WaitingPublish requestId message deadline Seq.:<| rest, Just packetId)
      | publishOpen engine -> do
          update (\e -> e {engineWaitingPublishes = rest})
          sendTracked requestId message deadline packetId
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

-- | Where the first publish not yet sent again is.
pendingResend :: Alternative m => Engine -> m Int
pendingResend engine
  | totalsUnsent (engineFlightTotals engine) == 0 = empty
  | otherwise = maybe empty pure (Seq.findIndexL unsent (engineInFlight engine))

-- | On a resumed session, resend the releases of the publishes awaiting
-- PUBCOMP, in flight order. 'drainWaiting' resends the publishes.
resumeSession :: Transition ()
resumeSession = do
  engine <- get
  forM_ (engineInFlight engine) \flight ->
    when (flightStage flight == AwaitingPubcomp) do
      update stamp
      send (PubRelPacket (successAck (flightPacketId flight)))

-- | Send the publish at this index again, unless it was dropped.
resendPublish :: Int -> Transition ()
resendPublish index = do
  engine <- get
  case Seq.lookup index (engineInFlight engine) of
    Just flight@InFlight {flightHold = NotHolding, flightStage = Published wait message deadline} ->
      resend engine flight wait deadline message
    _ -> pure ()
  where
    resend :: Engine -> InFlight -> PublishWait -> Maybe MonoTime -> Message TopicName PublishProperties -> Transition ()
    resend engine flight wait deadline message =
      case checked of
        Left err -> do
          update (adjustFlight (\f -> f {flightRequestId = Nothing, flightHold = Dropped}) index)
          mapM_ (`complete` LocalFailure err) (flightRequestId flight)
        Right (wire, aliases) -> do
          update (\e -> stamp (adjustFlight (\f -> f {flightHold = Holding}) index e) {engineAliasSend = aliases})
          send (PublishPacket wire)
      where
        resent :: Publish
        resent = (publishWith (Just (flightPacketId flight)) message) {publishDup = True}

        checked :: Either LocalError (Publish, Map TopicName TopicAlias)
        checked = do
          mapM_ Left (limitRefusal engine message)
          aged <- agedPublish (ageSent wait (remainingExpiry engine deadline)) resent
          wired aged

        -- A resend was last checked under another connection's limits.
        wired :: Publish -> Either LocalError (Publish, Map TopicName TopicAlias)
        wired aged =
          case aliased engine aged of
            Just withAlias -> Right withAlias
            Nothing -> maybe (Right (aged, engineAliasSend engine)) Left (checkOutbound engine (PublishPacket aged))

receivePubAck :: Ack -> Transition ()
receivePubAck ack = do
  engine <- get
  case findInFlight (ackPacketId ack) engine of
    Just (index, InFlight {flightRequestId = requestId, flightStage = Published AwaitingAck _ _}) ->
      finishInFlight index requestId (publishOutcome (ackReason ack))
    Just _ -> protocolError "PUBACK for a packet not awaiting one"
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
    Just (index, flight@InFlight {flightStage = Published AwaitingRec _ _})
      | reasonIsFailure (ackReason ack) ->
          finishInFlight index (flightRequestId flight) (PublishRejected (ackReason ack))
      | otherwise -> do
          update (stamp . addFlight (released flight) . removeFlight index)
          send (PubRelPacket (successAck (flightPacketId flight)))
    -- A PUBREC repeated after our PUBREL, for a duplicate the server took, is
    -- not an error.
    Just (_, InFlight {flightStage = AwaitingPubcomp}) -> pure ()
    Just _ -> protocolError "PUBREC for a packet not awaiting one"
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
    Just (index, InFlight {flightRequestId = requestId, flightStage = AwaitingPubcomp}) ->
      finishInFlight index requestId (PublishAcknowledged (ackReason ack))
    _ -> pure ()

-- | The flight with this packet identifier, which no two flights share, and
-- where it is.
findInFlight :: PacketId -> Engine -> Maybe (Int, InFlight)
findInFlight packetId engine = do
  index <- Seq.findIndexL ((== packetId) . flightPacketId) (engineInFlight engine)
  flight <- Seq.lookup index (engineInFlight engine)
  pure (index, flight)

finishInFlight :: Int -> Maybe RequestId -> Outcome -> Transition ()
finishInFlight index requestId outcome = do
  update (removeFlight index)
  mapM_ (`complete` outcome) requestId
  drainWaiting

receiveSubAck :: SubAck -> Transition ()
receiveSubAck subAck = do
  engine <- get
  case findInFlight (ackPacketId subAck) engine of
    Just (index, InFlight {flightRequestId = requestId, flightStage = AwaitingSuback count})
      | length reasons /= count ->
          protocolError (reasonCountDetail "SUBACK" count (toList reasons))
      | otherwise ->
          finishInFlight index requestId (SubscribeResult (toList reasons))
    _ -> pure ()
  where
    reasons :: NonEmpty ReasonCode
    reasons = ackReason subAck

receiveUnsubAck :: UnsubAck -> Transition ()
receiveUnsubAck unsubAck = do
  engine <- get
  case findInFlight (ackPacketId unsubAck) engine of
    Just (index, InFlight {flightRequestId = requestId, flightStage = AwaitingUnsuback count}) ->
      case engineVersion engine of
        MQTT311 -> finishInFlight index requestId (UnsubscribeResult [])
        MQTT50
          | length reasons /= count ->
              protocolError (reasonCountDetail "UNSUBACK" count (toList reasons))
          | otherwise ->
              finishInFlight index requestId (UnsubscribeResult (toList reasons))
    _ -> pure ()
  where
    reasons :: NonEmpty ReasonCode
    reasons = ackReason unsubAck

reasonCountDetail :: Text -> Int -> [ReasonCode] -> Text
reasonCountDetail packet expected reasons =
  packet
    <> " has "
    <> Text.pack (show (length reasons))
    <> " reason codes for "
    <> Text.pack (show expected)
    <> " Topic Filters"
