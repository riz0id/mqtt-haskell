{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Engine.Inbound
  ( receivePublish,
    stepEnqueued,
    receivePubRel
  )
where

import Control.Monad.Trans.RWS.Strict (asks, get, gets, put, tell)

import Data.Foldable (toList)
import Data.Map.Strict qualified as Map
import Data.Sequence (Seq)
import Data.Sequence qualified as Seq
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text.Encoding (decodeUtf8')


import Network.MQTT.Engine.Close (closeProtocolError, protocolError)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Output (Output (..))
import Network.MQTT.Engine.State
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (Ack, SomeAck (..))
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties (..))
import Network.MQTT.PacketId (PacketId)
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))
import Network.MQTT.Property (TopicAlias (..))
import Network.MQTT.ReasonCode
  ( ReasonCode,
    reasonPacketIdentifierNotFound,
    reasonPayloadFormatInvalid,
    reasonProtocolError,
    reasonReceiveMaximumExceeded,
    reasonSuccess,
    reasonTopicAliasInvalid
  )
import Network.MQTT.TopicName (TopicName (..))

--------------------------------------------------------------------------------

receivePublish :: Publish -> Transition ()
receivePublish publish = do
  engine <- get
  checkPayload <- asks configCheckPayloadFormat
  if
    | checkPayload
    , engineVersion engine == MQTT50
    , propPayloadFormatIndicator (messageProperties message)
    , Left _ <- decodeUtf8' (getPayload (messagePayload message)) ->
        closeProtocolError
          reasonPayloadFormatInvalid
          "PUBLISH with Payload Format Indicator 1 and a payload that is not UTF-8"
    | otherwise -> case resolveAlias message engine of
        Left (code, detail) -> closeProtocolError code detail
        Right (resolved, engine') -> do
          put engine'
          acceptPublish (publishPacketId publish) resolved
  where
    message = publishMessage publish

resolveAlias :: Message PublishProperties -> Engine -> Either (ReasonCode, Text) (Message PublishProperties, Engine)
resolveAlias message engine =
  case propTopicAlias properties of
    NoTopicAlias
      | emptyTopic -> Left (reasonProtocolError, "empty Topic Name without a Topic Alias")
      | otherwise -> Right (message, engine)
    TopicAlias alias
      | alias > negotiatedReceiveAliasMax (engineNegotiated engine) ->
          Left (reasonTopicAliasInvalid, "Topic Alias above our Topic Alias Maximum")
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
        , messageProperties = properties {propTopicAlias = NoTopicAlias}
        }

acceptPublish :: Maybe PacketId -> Message PublishProperties -> Transition ()
acceptPublish publishId message = do
  engine <- get

  let unacked :: Set PacketId
      unacked = engineInboundUnacked engine

  case (messageQoS message, publishId) of
    (AtMostOnce, Nothing) -> tell [Deliver Nothing message]
    (AtMostOnce, Just _) -> protocolError "QoS 0 PUBLISH with a packet identifier"
    (_, Nothing) -> protocolError "QoS 1 or 2 PUBLISH without a packet identifier"
    (qos, Just packetId)
      | Set.member packetId unacked -> accept qos packetId
      | Set.size unacked >= fromIntegral (negotiatedReceiveQuota (engineNegotiated engine)) ->
          closeProtocolError
            reasonReceiveMaximumExceeded
            "more QoS 1 and 2 PUBLISHes unacknowledged than our Receive Maximum"
      | otherwise -> do
          update (\e -> e {engineInboundUnacked = Set.insert packetId unacked})
          accept qos packetId
  where
    accept :: QoS -> PacketId -> Transition ()
    accept qos packetId =
      case qos of
        ExactlyOnce -> do
          duplicate <- gets (Set.member packetId . engineInboundQoS2)
          if duplicate
            then do
              update (enqueueAck packetId ExactlyOnce False)
              flushAcks
            else do
              update (\e -> enqueueAck packetId ExactlyOnce True e {engineInboundQoS2 = Set.insert packetId (engineInboundQoS2 e)})
              tell [Deliver (Just packetId) message]
        _ -> do
          update (enqueueAck packetId AtLeastOnce True)
          tell [Deliver (Just packetId) message]

-- | Queue the acknowledgement of a PUBLISH; it is sent once the application has
-- taken the message, unless the QoS 2 flow is awaiting its PUBREL.
enqueueAck :: PacketId -> QoS -> Bool -> Engine -> Engine
enqueueAck packetId qos awaiting engine =
  engine
    { engineAckQueue =
        engineAckQueue engine
          Seq.|> PendingAck
            { pendingPacketId = packetId,
              pendingQoS = qos,
              pendingAwaiting = awaiting
            }
    }

stepEnqueued :: PacketId -> Transition ()
stepEnqueued packetId = do
  engine <- get

  let queue :: Seq PendingAck
      queue = engineAckQueue engine

  if
    | engineConnState engine == Connected
    , Just index <- Seq.findIndexL waitingFor queue -> do
        put engine {engineAckQueue = Seq.adjust' (\p -> p {pendingAwaiting = False}) index queue}
        flushAcks
    | otherwise -> pure ()
  where
    waitingFor :: PendingAck -> Bool
    waitingFor p = pendingAwaiting p && pendingPacketId p == packetId

-- | Send the acknowledgements at the front of the queue that are no longer
-- awaiting the application, in queue order.
flushAcks :: Transition ()
flushAcks = do
  engine <- get

  let (released, queue) = Seq.spanl (not . pendingAwaiting) (engineAckQueue engine)

  let unacked :: Set PacketId
      unacked =
        foldr
          Set.delete
          (engineInboundUnacked engine)
          [pendingPacketId p | p <- toList released, pendingQoS p /= ExactlyOnce]

  let stampIfSent :: Engine -> Engine
      stampIfSent
        | null released = id
        | otherwise = stamp

  put (stampIfSent engine {engineAckQueue = queue, engineInboundUnacked = unacked})
  mapM_ (send . ackFor) released
  where
    ackFor :: PendingAck -> Packet
    ackFor p =
      case pendingQoS p of
        ExactlyOnce -> PubRecPacket (successAck (pendingPacketId p))
        _ -> PubAckPacket (successAck (pendingPacketId p))

receivePubRel :: Ack -> Transition ()
receivePubRel ack = do
  engine <- get

  let packetId :: PacketId
      packetId = ackPacketId ack

  let known :: Bool
      known = Set.member packetId (engineInboundQoS2 engine)

  let reason :: ReasonCode
      reason
        | not known && engineVersion engine == MQTT50 = reasonPacketIdentifierNotFound
        | otherwise = reasonSuccess

  update \e ->
    stamp
      e
        { engineInboundQoS2 = Set.delete packetId (engineInboundQoS2 e),
          engineInboundUnacked = Set.delete packetId (engineInboundUnacked e)
        }

  send (PubCompPacket (successAck packetId) {ackReason = reason})
