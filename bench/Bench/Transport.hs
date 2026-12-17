-- | An in-memory 'Transport' whose server answers every packet the client
-- writes at once, for the client benchmarks.
module Bench.Transport
  ( loopback,
  )
where

import Control.Concurrent.Chan (Chan, newChan, readChan, writeChan,
                                writeList2Chan)
import Control.Exception (evaluate)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.IORef (IORef, atomicModifyIORef', newIORef, readIORef, writeIORef)

import Bench.Fixtures (ackOf, connAckFor, encoded)
import Network.MQTT.Client.ConnectOptions (Transport (..))
import Network.MQTT.Codec (Parsed (..), decodePacket)
import Network.MQTT.Core (PacketId (..), ProtocolVersion, QoS (..), qosToWord8)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (SubscribeOptions (..), Subscription (..))

-- | A transport to a server that accepts the connection, acknowledges every
-- publish, grants every subscription, answers PINGREQ, and ends the stream on
-- DISCONNECT. Closing it ends the stream too. With it comes the action that
-- sends these bytes from the server; only its first run sends them.
loopback :: ProtocolVersion -> ByteString -> IO (Transport, IO ())
loopback version inbound = do
  buffer <- newIORef ByteString.empty
  replies <- newChan
  pending <- newIORef (filter (not . ByteString.null) [inbound])
  unread <- newIORef ByteString.empty
  pure
    ( Transport
        { transportSend = serve version buffer replies,
          transportRecv = recv unread replies,
          transportClose = writeChan replies ByteString.empty
        },
      atomicModifyIORef' pending ([],) >>= writeList2Chan replies
    )

-- | At most this many bytes of the server's replies, as a socket would return
-- them. What a read leaves of a reply is kept for the next.
recv :: IORef ByteString -> Chan ByteString -> Int -> IO ByteString
recv unread replies n = do
  left <- readIORef unread
  chunk <- if ByteString.null left then readChan replies else pure left
  writeIORef unread (ByteString.drop n chunk)
  pure (ByteString.take n chunk)

-- | Decode the whole packets in what is held with these bytes, keep the rest,
-- and send the answers to them in one chunk, as a socket would deliver them.
-- The empty chunk that ends the stream comes after it.
serve :: ProtocolVersion -> IORef ByteString -> Chan ByteString -> ByteString -> IO ()
serve version buffer replies bytes = do
  copied <- evaluate (ByteString.copy bytes)
  received <- atomicModifyIORef' buffer (split . (<> copied))
  writeList2Chan replies (joined (concatMap (answer version) received))
  where
    joined :: [ByteString] -> [ByteString]
    joined answers = [ByteString.concat body | not (null body)] ++ take 1 end
      where
        body, end :: [ByteString]
        (body, end) = break ByteString.null answers

    split :: ByteString -> (ByteString, [Packet])
    split held =
      case decodePacket version held of
        Decoded packet rest -> (packet :) <$> split rest
        NeedMore            -> (held, [])
        DecodeFailed err    -> error ("loopback: " <> show err)

-- | The server's answer to a packet. An empty chunk ends the stream.
answer :: ProtocolVersion -> Packet -> [ByteString]
answer version packet =
  case packet of
    ConnectPacket _ -> [encoded version (ConnAckPacket (connAckFor version))]
    PublishPacket publish -> case (messageQoS (publishMessage publish), publishPacketId publish) of
      (AtLeastOnce, Just (PacketId p)) -> [encoded version (PubAckPacket (ackOf p))]
      (ExactlyOnce, Just (PacketId p)) -> [encoded version (PubRecPacket (ackOf p))]
      _ -> []
    PubRelPacket ack -> [encoded version (PubCompPacket ack {ackReason = ReasonCode 0})]
    SubscribePacket subscribe ->
      [encoded version (SubAckPacket (ackOf (getPacketId (subscribePacketId subscribe))) {ackReason = granted <$> subscribeSubscriptions subscribe})]
    PingReqPacket -> [encoded version PingRespPacket]
    DisconnectPacket _ -> [ByteString.empty]
    _ -> []
  where
    granted :: Subscription -> ReasonCode
    granted = ReasonCode . qosToWord8 . subOptMaxQoS . subscriptionOptions
