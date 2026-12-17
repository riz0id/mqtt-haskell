{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Client.Threads": the reader, the writer and the
-- ticker around the engine.
module MQTT.Client.Threads
  ( tests,
    -- * Properties
    prop_frameReassembly,
    prop_longFrameReadAlone,
    prop_inboundErrors,
    prop_pausedReceiveStaysOpen,
    prop_blockedWriteClosed,
    prop_blockedWriteDisconnect,
    prop_disconnectFlushed,
    prop_writeFailureCloses,
    prop_encodeFailureCloses,
    prop_readerDeathCloses,
  )
where

import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, readMVar, tryPutMVar)
import Control.Concurrent.STM (atomically, writeTQueue)
import Control.DeepSeq (NFData)
import Control.Exception (throwIO)
import Control.Monad (forM_, replicateM, void)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Data (Data)
import Data.Default (def)
import Data.IORef (atomicModifyIORef', newIORef, readIORef, writeIORef)
import Data.List (nub, sort)
import Data.Maybe (isJust)
import GHC.Generics (Generic)
import Hedgehog (Gen, Property, annotate, cover, evalEither, evalIO, forAll,
                 forAllWith, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Topic (Topic)
import Test.Tasty (TestTree, testGroup)
import Test.Vectors (named)

import Network.MQTT (Client (..), CloseReason (..), ConnectOptions (..),
                     EncodeError (..), KeepAlive (..), LocalError (..),
                     Message (..), PacketSize (..), Payload (..), PublishResult,
                     ReceiveMaximum (..), TopicAlias (..), Transport (..),
                     closeReason, disconnect, publish)
import Network.MQTT.Client.Internal (Write (..))
import Network.MQTT.Codec (encodePacket)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Connect (ConnectProperties)
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties,
                                    PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Property (TopicAliasMaximum (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Test.Client
import Test.Engine (accepting, renderPacket)
import Test.Gen.Core (genVersion)
import Test.Gen.Packet (genMessage, message)
import Test.Gen.Property (genPublishProperties)
import Test.Tree (example, prop, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Threads"
    [ prop "frameReassembly" prop_frameReassembly,
      example "longFrameReadAlone" prop_longFrameReadAlone,
      example "inboundErrors" prop_inboundErrors,
      example "pausedReceiveStaysOpen" prop_pausedReceiveStaysOpen,
      example "blockedWriteClosed" prop_blockedWriteClosed,
      example "blockedWriteDisconnect" prop_blockedWriteDisconnect,
      example "disconnectFlushed" prop_disconnectFlushed,
      example "writeFailureCloses" prop_writeFailureCloses,
      example "encodeFailureCloses" prop_encodeFailureCloses,
      example "readerDeathCloses" prop_readerDeathCloses
    ]

--------------------------------------------------------------------------------

-- | Messages from the server, whatever packets carry them and however the
-- byte stream is cut into reads, arrive whole and in order: the CONNACK and
-- the PUBLISHes are one stream, cut at any points into chunks, and a read
-- returns no more than what is left of its chunk.
prop_frameReassembly :: Property
prop_frameReassembly = withTests 100 $ property do
  version <- forAll genVersion
  messages <- forAllWith (unlines . zipWith rendered [1 ..]) (Gen.list (Range.linear 1 6) (genInbound version))
  cuts <- forAll (Gen.frequency [(1, pure []), (3, Gen.list (Range.linear 1 12) (Gen.int (Range.constant 0 1000000)))])
  frames <- evalEither (traverse (encodePacket version) (ConnAckPacket (accepting version False def) : zipWith inbound [1 ..] messages))
  let stream :: ByteString
      stream = ByteString.concat frames
      points :: [Int]
      points = nub (sort [1 + c `mod` (ByteString.length stream - 1) | c <- cuts])
      bounds :: [(Int, Int)]
      bounds = zip (scanl (+) 0 (map ByteString.length frames)) (scanl1 (+) (map ByteString.length frames))
      split :: (Int, Int) -> Bool
      split (start, end) = any (\p -> start < p && p < end) points
  cover 30 "MQTT 3.1.1" (version == MQTT311)
  cover 30 "MQTT 5.0" (version == MQTT50)
  cover 10 "one chunk" (null points)
  cover 30 "a frame across chunks" (any split bounds)
  cover 15 "a frame across chunks, the next one starting in its last chunk" (any (\b@(_, end) -> split b && end `notElem` points && end < ByteString.length stream) bounds)
  cover 10 "a frame longer than one read" (any ((> 4096) . ByteString.length) frames)
  cover 30 "QoS 1 or 2" (any ((/= AtMostOnce) . messageQoS) messages)
  (result, received) <- evalIO do
    transport <- streamTransport (pieces points stream)
    whileConnected (guarded (options version transport)) (replicateM (length messages) . receiveNext)
  result === Connected (accepting version False def)
  received === Just (map (Just . Right) messages)
  where
    -- The PUBLISH of the nth message: identifiers are distinct, so no QoS 2
    -- message is a duplicate of another.
    inbound :: Int -> Message Topic PublishProperties -> Packet
    inbound n m = PublishPacket (Publish False (if messageQoS m == AtMostOnce then Nothing else Just (PacketId (fromIntegral n))) (named m))

    rendered :: Int -> Message Topic PublishProperties -> String
    rendered n m = renderPacket (inbound n m) <> ", " <> show (ByteString.length (getPayload (messagePayload m))) <> " bytes"

    pieces :: [Int] -> ByteString -> [ByteString]
    pieces points bytes = zipWith (\from to -> ByteString.take (to - from) (ByteString.drop from bytes)) (0 : points) (points ++ [ByteString.length bytes])

-- | A message the server may send us: no Topic Alias, since ours is 0, and
-- no properties on 3.1.1. Some payloads are longer than a read; their bytes
-- repeat every 53, so reads joined in the wrong order would show.
genInbound :: ProtocolVersion -> Gen (Message Topic PublishProperties)
genInbound version =
  normalise
    <$> genMessage Publish.propPayloadFormatIndicator genPublishProperties
    <*> Gen.frequency [(4, pure Nothing), (1, Just <$> Gen.int (Range.linear 4097 20000))]
  where
    normalise :: Message Topic PublishProperties -> Maybe Int -> Message Topic PublishProperties
    normalise m size =
      m
        { messageProperties = if version == MQTT311 then def else messageProperties m,
          messagePayload = maybe (messagePayload m) long size
        }

    long :: Int -> Payload
    long n = Payload (ByteString.pack [fromIntegral (0x41 + i `mod` 53) | i <- [0 .. n - 1]])

-- | A frame longer than one read is read to its end and no further, so the
-- packet after it is not joined into its buffer: once part of the frame is
-- held, no read asks for more than the frame still needs.
prop_longFrameReadAlone :: Property
prop_longFrameReadAlone = property do
  frames <- evalEither (traverse (encodePacket MQTT50) (ConnAckPacket (accepting MQTT50 False def) : map publishOf messages))
  let start, end :: Int
      start = sum (map ByteString.length (take 1 frames))
      end = sum (map ByteString.length (take 2 frames))
  (result, received, requests) <- evalIO do
    asked <- newIORef []
    transport <- streamTransport [ByteString.concat frames]
    let recv :: Int -> IO ByteString
        recv n = do
          bytes <- transportRecv transport n
          bytes <$ atomicModifyIORef' asked (\rs -> ((n, ByteString.length bytes) : rs, ()))
    (result, received) <- whileConnected (guarded (options MQTT50 transport {transportRecv = recv})) (replicateM (length messages) . receiveNext)
    (result,received,) . reverse <$> readIORef asked
  result === Connected (accepting MQTT50 False def)
  received === Just (map (Just . Right) messages)
  let offsets :: [Int]
      offsets = scanl (+) 0 (map snd requests)
  [(offset, n) | (offset, (n, _)) <- zip offsets requests, start < offset, offset < end, n > end - offset] === []
  where
    messages :: [Message Topic PublishProperties]
    messages = [message "long" (ByteString.replicate 10000 0x61) AtMostOnce False, message "short" "b" AtMostOnce False]

    publishOf :: Message Topic PublishProperties -> Packet
    publishOf m = PublishPacket (Publish False Nothing (named m))

-- | An inbound protocol error: our CONNECT's properties, what the server
-- answers our PUBLISH with, and the reason code it is closed with.
data InboundError = InboundError
  { inboundName       :: String,
    inboundProperties :: ConnectProperties,
    inboundAnswer     :: [Packet],
    inboundCode       :: ReasonCode
  }
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | A PUBLISH the server may not send closes the connection: DISCONNECT with
-- the reason code is the only packet sent after ours, 'receive' reports the
-- close, and nothing after the bad packet is delivered. A Topic Alias above
-- our maximum is Topic Alias invalid; an alias no PUBLISH has defined, with
-- an empty topic, is a Protocol Error; a packet above our Maximum Packet
-- Size is Packet too large, and is not read.
prop_inboundErrors :: Property
prop_inboundErrors = property do
  spec "MQTT-3.1.2-26, v5 §3.3.2.3.4, v5 §3.3.4, v5 §3.1.2.11.4, MQTT-3.14.4-1"
  forM_ rows \row -> do
    annotate (inboundName row)
    observed <- evalIO (runClient MQTT50 (onPublish (inboundAnswer row) (resuming MQTT50 False def)) (\t -> (options MQTT50 t) {optionsProperties = inboundProperties row}) publishing)
    fmap (fmap (fmap messagePayload)) (observedValue observed) === Just (Just (Left (ProtocolError (inboundCode row))))
    observedReason observed === Just (ProtocolError (inboundCode row))
    wire (observedSent observed) === [cleanConnect, renderPacket (PublishPacket (Publish False Nothing (named outgoing))), disconnectOf (inboundCode row)]
  where
    rows :: [InboundError]
    rows =
      [ InboundError "inboundAliasTooHigh" aliasMax2 [aliased (NamedWithAlias "t" (TopicAlias 3))] ReasonTopicAliasInvalid,
        InboundError "inboundAliasUnknown" aliasMax2 [aliased (AliasOnly (TopicAlias 1))] ReasonProtocolError,
        InboundError "oversizedInbound" def {Connect.propMaximumPacketSize = PacketSize 64} [sized 200, sized 1] ReasonPacketTooLarge
      ]

    aliasMax2 :: ConnectProperties
    aliasMax2 = def {Connect.propTopicAliasMaximum = TopicAliasMaximum 2}

    aliased :: PublishTopic -> Packet
    aliased topic = PublishPacket (Publish False Nothing (Message topic (Payload "in") AtMostOnce False def))

    sized :: Int -> Packet
    sized n = PublishPacket (Publish False Nothing (named (message "t" (ByteString.replicate n 0x78) AtMostOnce False)))

    outgoing :: Message Topic PublishProperties
    outgoing = message "t" "x" AtMostOnce False

    publishing :: Client -> IO (Maybe (Either Reason (Message Topic PublishProperties)))
    publishing client = publish client outgoing >> receiveNext client

-- | What 'prop_pausedReceiveStaysOpen' saw.
data Paused = Paused
  { pausedPinged   :: Bool,
    pausedReason   :: Maybe Reason,
    pausedMessages :: [Maybe (Either Reason Payload)],
    pausedDrained  :: Maybe Reason
  }
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | With a delivery capacity of 1 and an application that does not call
-- 'receive', the reader stops once the server's messages fill the inbox, so
-- the PINGRESP is not read. That is no ping timeout: well after it would
-- have run out the connection is open. The application then receives all
-- ten messages, and the connection stays open.
prop_pausedReceiveStaysOpen :: Property
prop_pausedReceiveStaysOpen = property do
  (result, value) <- evalIO do
    pinged <- newEmptyMVar
    let hook :: Packet -> IO ()
        hook PingReqPacket = void (tryPutMVar pinged ())
        hook _             = pure ()
    (transport, _) <- fakeTransportHooked MQTT311 hook script
    whileConnected (guarded (options MQTT311 transport) {optionsKeepAlive = KeepAlive 1, optionsPingTimeout = Just 0.1, optionsDeliveryCapacity = ReceiveMaximum 1}) \client -> do
      sawPing <- isJust <$> within (readMVar pinged)
      threadDelay 700000
      paused <- closeReason client
      messages <- replicateM 10 (receiveNext client)
      threadDelay 400000
      drained <- closeReason client
      pure (Paused sawPing (reasonOf <$> paused) (map (fmap (fmap messagePayload)) messages) (reasonOf <$> drained))
  result === Connected (accepting MQTT311 False def)
  fmap pausedPinged value === Just True
  fmap pausedReason value === Just Nothing
  fmap pausedMessages value === Just [Just (Right (Payload (ByteString.singleton n))) | n <- [1 .. 10]]
  fmap pausedDrained value === Just Nothing
  where
    script :: Script
    script packet =
      case packet of
        ConnectPacket _ -> ConnAckPacket (accepting MQTT311 False def) : [serverPublish False 0 AtMostOnce (ByteString.singleton n) | n <- [1 .. 10]]
        PingReqPacket -> [PingRespPacket]
        _ -> []

-- | The peer stops reading after the CONNACK, so the write of a QoS 0
-- PUBLISH blocks. The PINGREQ waits behind it, no PINGRESP comes, and the
-- ping timeout closes the connection; the publish fails with 'NotConnected'.
prop_blockedWriteClosed :: Property
prop_blockedWriteClosed = property do
  observed <- evalIO do
    (fake, server) <- fakeTransport MQTT311 (resuming MQTT311 False def)
    (transport, blocked) <- blockable fake
    observe server (options MQTT311 transport) {optionsKeepAlive = KeepAlive 1, optionsPingTimeout = Just 0.1} \client -> do
      writeIORef blocked True
      outcome <- forkPublish client (message "t" "x" AtMostOnce False)
      (,) <$> waitFinished client <*> within (readMVar outcome)
  observedValue observed === Just (True, Just (Left NotConnected))
  observedReason observed === Just PingTimeout

-- | With Keep Alive 0 nothing notices a blocked write, but 'disconnect' still
-- returns once the wait for the writer has run out, and the blocked publish
-- fails with 'NotConnected'.
prop_blockedWriteDisconnect :: Property
prop_blockedWriteDisconnect = property do
  observed <- evalIO do
    (fake, server) <- fakeTransport MQTT311 (resuming MQTT311 False def)
    (transport, blocked) <- blockable fake
    observe server (options MQTT311 transport) {optionsPingTimeout = Just 0.2} \client -> do
      writeIORef blocked True
      outcome <- forkPublish client (message "t" "x" AtMostOnce False)
      _ <- waitPending client 1
      (,) . isJust <$> within (disconnect client) <*> within (readMVar outcome)
  observedValue observed === Just (True, Just (Left NotConnected) :: Maybe (Either LocalError PublishResult))
  observedReason observed === Just ByUser

-- | Every write takes 50 ms, and 'disconnect' still puts the DISCONNECT on
-- the wire before the transport is closed.
prop_disconnectFlushed :: Property
prop_disconnectFlushed = property do
  spec "v3 §3.14.4, v5 §3.14.4"
  (observed, written) <- evalIO do
    (fake, server) <- fakeTransport MQTT311 (resuming MQTT311 False def)
    let slow :: Transport
        slow = fake {transportSend = \bytes -> threadDelay 50000 >> transportSend fake bytes}
    observed <- observe server (options MQTT311 slow) \client -> isJust <$> within (disconnect client)
    events <- reverse <$> readIORef (fakeLog server)
    pure (observed, concat [packetsIn MQTT311 bytes | Wrote bytes <- takeWhile (/= Closed) events])
  observedValue observed === Just True
  wire written === [cleanConnect, disconnectOf ReasonNormalDisconnection]

-- | A write that fails closes the connection with 'ClosedTransport', and the
-- QoS 0 publish it was writing fails with 'NotConnected'.
prop_writeFailureCloses :: Property
prop_writeFailureCloses = property do
  observed <- evalIO do
    (transport, fake) <- fakeTransportHooked MQTT311 failing (resuming MQTT311 False def)
    observe fake (options MQTT311 transport) \client ->
      (,) <$> within (publish client (message "t" "x" AtMostOnce False)) <*> waitFinished client
  observedValue observed === Just (Just (Left NotConnected), True)
  observedReason observed === Just TransportFailed
  where
    failing :: Packet -> IO ()
    failing (PublishPacket _) = throwIO (userError "write failed")
    failing _                 = pure ()

-- | A packet the writer cannot encode closes the connection with
-- 'ClosedEncodeFailed' and the encoder's error.
prop_encodeFailureCloses :: Property
prop_encodeFailureCloses = property do
  (result, value) <- evalIO do
    (transport, _) <- fakeTransport MQTT311 (resuming MQTT311 False def)
    whileConnected (guarded (options MQTT311 transport)) \client -> do
      atomically (writeTQueue (clientOutbox client) (WritePacket (AuthPacket (Auth (ReasonCode 0) def))))
      finished <- waitFinished client
      (finished,) <$> closeReason client
  result === Connected (accepting MQTT311 False def)
  value === Just (True, Just (ClosedEncodeFailed (UnsupportedInV311 "AUTH packet")))

-- | After the CONNACK a read returns a chunk that throws when evaluated, so
-- the reader thread dies of an exception that is not an 'IOError'. The
-- connection closes with 'ClosedTransport' instead of staying open with
-- nothing reading it.
prop_readerDeathCloses :: Property
prop_readerDeathCloses = property do
  spec "MQTT-4.8.0-2"
  (result, value) <- evalIO do
    connAck <- either (ioError . userError . show) pure (encodePacket MQTT311 (ConnAckPacket (accepting MQTT311 False def)))
    unread <- newIORef connAck
    started <- newEmptyMVar
    failing <- newEmptyMVar
    let recv :: Int -> IO ByteString
        recv _ = do
          readMVar started
          chunk <- atomicModifyIORef' unread (ByteString.empty,)
          if ByteString.null chunk then error "read failed" <$ readMVar failing else pure chunk
        transport :: Transport
        transport = Transport {transportSend = \_ -> void (tryPutMVar started ()), transportRecv = recv, transportClose = void (tryPutMVar failing ())}
    whileConnected (guarded (options MQTT311 transport)) \client -> do
      _ <- tryPutMVar failing ()
      finished <- waitFinished client
      (finished,) . fmap reasonOf <$> closeReason client
  result === Connected (accepting MQTT311 False def)
  value === Just (True, Just TransportFailed)
