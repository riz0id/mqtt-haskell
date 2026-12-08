{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Engine.Outbound
  (
    startPublish,
    startRequest,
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

import Control.Monad (when)
import Control.Monad.Trans.RWS.Strict (get)
import Data.Foldable (find, toList)
import Data.List.NonEmpty (NonEmpty)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, isNothing)
import Data.Sequence (Seq)
import Data.Sequence qualified as Seq
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16)

import Network.MQTT.Engine.Close (protocolError)
import Network.MQTT.Engine.Expiry (ageMessage, expiryInterval, remainingExpiry, withExpiry)
import Network.MQTT.Engine.MonoTime (MonoTime)
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Engine.State
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (Ack, SomeAck (..), SubAck, UnsubAck)
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties (..))
import Network.MQTT.Packet.Subscribe (Subscribe (..), SubscribeProperties)
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..), UnsubscribeProperties)
import Network.MQTT.PacketId (PacketId (..))
import Network.MQTT.Property (TopicAlias (..))
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))
import Network.MQTT.ReasonCode (ReasonCode, getReasonCode)
import Network.MQTT.Subscription (Subscription)
import Network.MQTT.SubscriptionFilter (SubscriptionFilter)
import Network.MQTT.TopicName (TopicName (..))

startPublish :: RequestId -> Message PublishProperties -> Transition ()
startPublish requestId message = do
  engine <- get
  let requested = engineClock engine
      publish = publishWith Nothing message
  if
    | engineConnState engine /= Connected ->
        complete requestId (LocalFailure NotConnected)
    | Just err <- publishRefusal engine message ->
        complete requestId (LocalFailure err)
    | messageQoS message == AtMostOnce ->
        case wirePublish engine requested publish of
          Left err -> complete requestId (LocalFailure err)
          Right (wire, aliases) -> do
            update (\e -> stamp e {engineAliasSend = aliases})
            send (PublishPacket wire)
            complete requestId PublishSent
    | publishOpen engine
    , not (any isWaitingPublish (engineWaiting engine))
    , Just packetId <- allocatePacketId engine ->
        sendTracked requestId message requested packetId
    | otherwise ->
        update (\e -> e {engineWaiting = engineWaiting e Seq.|> WaitingPublish requestId message requested})

publishWith :: Maybe PacketId -> Message PublishProperties -> Publish
publishWith packetId message = Publish {publishDup = False, publishPacketId = packetId, publishMessage = message}

sendTracked :: RequestId -> Message PublishProperties -> Maybe MonoTime -> PacketId -> Transition ()
sendTracked requestId message requested packetId = do
  engine <- get
  case wirePublish engine requested publish of
    Left err -> complete requestId (LocalFailure err)
    Right (wire, aliases) -> do
      update \e ->
        stamp
          e
            { engineInFlight = engineInFlight e Seq.|> inFlight,
              engineAliasSend = aliases
            }
      send (PublishPacket wire)
  where
    publish :: Publish
    publish = publishWith (Just packetId) message

    inFlight :: InFlight
    inFlight =
      InFlight
        { flightRequestId = requestId,
          flightPacketId = packetId,
          flightStage = stage,
          flightHoldsQuota = True
        }

    stage :: Stage
    stage =
      case messageQoS message of
        ExactlyOnce -> AwaitingPubrec message requested
        _ -> AwaitingPuback message requested

publishRefusal :: Engine -> Message PublishProperties -> Maybe LocalError
publishRefusal engine message
  | propTopicAlias (messageProperties message) /= NoTopicAlias = Just TopicAliasNotAllowed
  | Just err <- limitRefusal engine message = Just err
  | otherwise =
      checkOutbound
        engine
        (PublishPacket (publishWith (if messageQoS message == AtMostOnce then Nothing else Just (PacketId 1)) message))

limitRefusal :: Engine -> Message PublishProperties -> Maybe LocalError
limitRefusal engine message
  | messageQoS message > negotiatedMaxQoS negotiated = Just QoSNotSupported
  | messageRetain message && not (negotiatedRetainAvailable negotiated) = Just RetainNotSupported
  | otherwise = Nothing
  where
    negotiated = engineNegotiated engine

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
              , messageProperties = (messageProperties message) {propTopicAlias = TopicAlias alias}
              }
        }

    fits p = isNothing (checkOutbound engine (PublishPacket p))

allocatePacketId :: Engine -> Maybe PacketId
allocatePacketId engine = go 1 (map getPacketId (Set.toAscList inUse))
  where
    inUse :: Set PacketId
    inUse =
      Set.union (engineReserved engine) $
        Set.fromList $
          map flightPacketId (toList (engineInFlight engine))
    go :: Word16 -> [Word16] -> Maybe PacketId
    go candidate [] = Just (PacketId candidate)
    go candidate (used : rest)
      | used < candidate = go candidate rest
      | used > candidate = Just (PacketId candidate)
      | candidate == maxBound = Nothing
      | otherwise = go (candidate + 1) rest

publishOpen :: Engine -> Bool
publishOpen engine = quotaLeft engine > 0 && isNothing (pendingResend engine)

startRequest :: Waiting -> Transition ()
startRequest request = do
  engine <- get
  if
    | engineConnState engine /= Connected -> refuse NotConnected
    | Just err <- waitingRefusal engine request -> refuse err
    | all isWaitingPublish (engineWaiting engine)
    , Just packetId <- allocatePacketId engine ->
        sendWaiting request packetId
    | otherwise ->
        update (\e -> e {engineWaiting = engineWaiting e Seq.|> request})
  where
    refuse :: LocalError -> Transition ()
    refuse err = complete (waitingRequestId request) (LocalFailure err)

sendSubRequest :: RequestId -> Stage -> PacketId -> Packet -> Transition ()
sendSubRequest requestId stage packetId packet = do
  update (\e -> stamp e {engineInFlight = engineInFlight e Seq.|> flight})
  send packet
  where
    flight :: InFlight
    flight =
      InFlight
        { flightRequestId = requestId,
          flightPacketId = packetId,
          flightStage = stage,
          flightHoldsQuota = False
        }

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
    Just inFlight
      | quotaLeft engine > 0 -> do
        resendPublish inFlight
        drainResends
    _ -> pure ()

drainQueue :: Transition ()
drainQueue = do
  engine <- get
  go mempty (engineWaiting engine) False False
  where
    go :: Seq Waiting -> Seq Waiting -> Bool -> Bool -> Transition ()
    go kept queue publishBlocked requestBlocked =
      case queue of
        Seq.Empty -> update (\e -> e {engineWaiting = kept})
        request Seq.:<| rest -> do
          e <- get
          let isPublish = isWaitingPublish request
              blocked
                | isPublish = publishBlocked || not (publishOpen e)
                | otherwise = requestBlocked
          if
            | blocked ->
                go (kept Seq.|> request) rest (publishBlocked || isPublish) (requestBlocked || not isPublish)
            | Just err <- waitingRefusal e request -> do
                complete (waitingRequestId request) (LocalFailure err)
                go kept rest publishBlocked requestBlocked
            | Just packetId <- allocatePacketId e -> do
                sendWaiting request packetId
                go kept rest publishBlocked requestBlocked
            | otherwise ->
                update (\e' -> e' {engineWaiting = kept Seq.>< queue})

waitingRefusal :: Engine -> Waiting -> Maybe LocalError
waitingRefusal engine request =
  case request of
    WaitingPublish _ message _ -> publishRefusal engine message
    WaitingSubscribe _ subscriptions properties ->
      checkOutbound engine (subscribePacket subscriptions properties (PacketId 1))
    WaitingUnsubscribe _ filters properties ->
      checkOutbound engine (unsubscribePacket filters properties (PacketId 1))

sendWaiting :: Waiting -> PacketId -> Transition ()
sendWaiting request packetId =
  case request of
    WaitingPublish requestId message requested -> sendTracked requestId message requested packetId
    WaitingSubscribe requestId subscriptions properties ->
      sendSubRequest requestId (AwaitingSuback (length subscriptions)) packetId (subscribePacket subscriptions properties packetId)
    WaitingUnsubscribe requestId filters properties ->
      sendSubRequest requestId (AwaitingUnsuback (length filters)) packetId (unsubscribePacket filters properties packetId)

pendingResend :: Engine -> Maybe InFlight
pendingResend engine = find unsent (engineInFlight engine)
  where
    unsent :: InFlight -> Bool
    unsent inFlight =
      stageKind (flightStage inFlight) `elem` [PubackStage, PubrecStage] && not (flightHoldsQuota inFlight)

-- | On a resumed session, resend the unacknowledged publishes and the releases
-- of the publishes awaiting PUBCOMP, in flight order.
resumeSession :: Transition ()
resumeSession = do
  engine <- get
  mapM_ resendOne (engineInFlight engine)
  where
    resendOne :: InFlight -> Transition ()
    resendOne inFlight =
      case flightStage inFlight of
        AwaitingPubcomp -> do
          update stamp
          send (PubRelPacket (successAck (flightPacketId inFlight)))
        _ -> do
          e <- get
          when (quotaLeft e > 0) (resendPublish inFlight)

resendPublish :: InFlight -> Transition ()
resendPublish inFlight = do
  engine <- get
  case flightStage inFlight of
    AwaitingPuback message requested -> resend engine requested message
    AwaitingPubrec message requested ->
      resend engine (engineClock engine) (fromMaybe message (ageMessage True (remainingExpiry engine requested) message))
    _ -> pure ()
  where
    packetId = flightPacketId inFlight

    resend :: Engine -> Maybe MonoTime -> Message PublishProperties -> Transition ()
    resend engine requested message =
      case maybe (wirePublish engine requested resent) Left (limitRefusal engine message) of
        Left err -> do
          update \e ->
            e
              { engineInFlight = Seq.filter ((/= packetId) . flightPacketId) (engineInFlight e),
                engineReserved = Set.insert packetId (engineReserved e)
              }
          complete (flightRequestId inFlight) (LocalFailure err)
        Right (wire, aliases) -> do
          update \e ->
            stamp
              e
                { engineInFlight = fmap hold (engineInFlight e),
                  engineAliasSend = aliases
                }
          send (PublishPacket wire)
      where
        resent :: Publish
        resent = (publishWith (Just packetId) message) {publishDup = True}

        hold :: InFlight -> InFlight
        hold flight
          | flightPacketId flight == packetId = flight {flightHoldsQuota = True}
          | otherwise = flight

receivePubAck :: Ack -> Transition ()
receivePubAck = receiveFinalAck PubackStage

receivePubRec :: Ack -> Transition ()
receivePubRec ack = do
  engine <- get
  case findInFlight PubrecStage (ackPacketId ack) engine of
    Just (index, flight)
      | getReasonCode (ackReason ack) >= 0x80 ->
          finishInFlight index (flightRequestId flight) (PublishRejected (ackReason ack))
      | otherwise -> do
          update \e ->
            stamp e {engineInFlight = Seq.deleteAt index (engineInFlight e) Seq.|> flight {flightStage = AwaitingPubcomp}}
          send (PubRelPacket (successAck (flightPacketId flight)))
    _ -> pure ()

receivePubComp :: Ack -> Transition ()
receivePubComp = receiveFinalAck PubcompStage

receiveFinalAck :: StageKind -> Ack -> Transition ()
receiveFinalAck kind ack = do
  engine <- get
  case findInFlight kind (ackPacketId ack) engine of
    Just (index, flight) ->
      finishInFlight index (flightRequestId flight) (PublishAcknowledged (ackReason ack))
    Nothing -> releaseReserved (ackPacketId ack)

-- | A dropped publish keeps its identifier reserved until the server's final
-- acknowledgement, which may still arrive; the reservation then ends.
releaseReserved :: PacketId -> Transition ()
releaseReserved packetId = update (\e -> e {engineReserved = Set.delete packetId (engineReserved e)})

findInFlight :: StageKind -> PacketId -> Engine -> Maybe (Int, InFlight)
findInFlight kind packetId engine = do
  index <- Seq.findIndexL matches (engineInFlight engine)
  flight <- Seq.lookup index (engineInFlight engine)
  pure (index, flight)
  where
    matches :: InFlight -> Bool
    matches flight = flightPacketId flight == packetId && stageKind (flightStage flight) == kind

finishInFlight :: Int -> RequestId -> Outcome -> Transition ()
finishInFlight index requestId outcome = do
  update (\e -> e {engineInFlight = Seq.deleteAt index (engineInFlight e)})
  complete requestId outcome
  drainWaiting

receiveSubAck :: SubAck -> Transition ()
receiveSubAck subAck = do
  engine <- get
  case findInFlight SubackStage(ackPacketId subAck) engine of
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
  case findInFlight UnsubackStage(ackPacketId unsubAck) engine of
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
