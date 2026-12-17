{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Session": the bytes a session is kept in between
-- processes.
module MQTT.Session
  ( tests,
    -- * Properties
    prop_snapshotRoundTrip,
    prop_snapshotAging,
    prop_snapshotRejects,
    prop_snapshotFormat,
    prop_snapshotFormatLoads,
    prop_snapshotDeadline,
    prop_snapshotContent,
    prop_restoredAgesInProcess,
  )
where

import Data.ByteString qualified as ByteString
import Data.Default (def)
import Data.Either (isRight)
import Data.Foldable (toList)
import Data.Maybe (fromMaybe, isJust, isNothing)
import Data.Word (Word32, Word8)
import Hedgehog (Property, annotate, cover, evalEither, evalMaybe, forAll,
                 forAllWith, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Nanotime (MonoTime (..))
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Core (ClientId (..), PacketId (..), ProtocolVersion (..),
                          QoS (..))
import Network.MQTT.Engine (Engine (..), PublishWait (..), SavedFlow (..),
                            Snapshot (..), restoredEngine, savedFlows, snapshot)
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties)
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Property (MessageExpiryInterval (..),
                              SessionExpiryInterval (..),
                              getMessageExpiryInterval)
import Network.MQTT.Session (SnapshotError (..), decodeSnapshot, encodeSnapshot)
import Network.MQTT.Topic (Topic)
import Test.Engine (Trace (..), accepting, ackOf, at, fresh, inbound, outbound,
                    persistent, renderTraces, run, runFrom, sent)
import Test.Gen.Engine (Scenario (..), genScenario, renderScenario, runScenario)
import Test.Tree (example, prop, requires, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  requires
    ["MQTT.Codec.Packet.roundTrip"]
    ( testGroup
        "Session"
        [ prop "snapshotRoundTrip" prop_snapshotRoundTrip,
          prop "snapshotAging" prop_snapshotAging,
          prop "snapshotRejects" prop_snapshotRejects,
          example "snapshotFormat" prop_snapshotFormat,
          example "snapshotFormatLoads" prop_snapshotFormatLoads,
          example "snapshotDeadline" prop_snapshotDeadline,
          example "snapshotContent" prop_snapshotContent,
          example "restoredAgesInProcess" prop_restoredAgesInProcess
        ]
    )

--------------------------------------------------------------------------------

-- | The session an engine holds after a generated scenario: the one it would
-- keep, or else its flows under ClientId @c@ and 600 seconds.
held :: Scenario -> (Engine, Snapshot)
held scenario = (engine, fromMaybe whole (snapshot engine))
  where
    engine :: Engine
    engine = case runScenario scenario of
      []     -> fresh (scenarioVersion scenario)
      traces -> traceEngine (last traces)

    whole :: Snapshot
    whole = Snapshot (ClientId "c") (SessionExpiryInterval 600) (savedFlows engine) (toList (engineInboundQoS2 engine))

-- | A session written at any time and read back at the same time, at its
-- version, is the same session, and an engine restored from it holds that
-- session again.
prop_snapshotRoundTrip :: Property
prop_snapshotRoundTrip = withTests 1000 $ property do
  spec "MQTT-3.1.2-23, MQTT-4.1.0-1"
  scenario <- forAllWith renderScenario genScenario
  now <- forAll (Gen.word64 (Range.linear 0 4000000000))
  let (engine, snap) = held scenario
      version = scenarioVersion scenario
  cover 30 "MQTT 3.1.1" (version == MQTT311)
  cover 30 "the session the engine keeps" (isJust (snapshot engine))
  cover 8 "outbound flows" (not (null (snapshotFlows snap)))
  cover 2 "a PUBREL to resend" (any isRelease (snapshotFlows snap))
  cover 5 "QoS 2 received" (not (null (snapshotInbound snap)))
  bytes <- evalMaybe (encodeSnapshot now version snap)
  decodeSnapshot now version bytes === Right snap
  snapshot (restoredEngine version (MonoTime 0) snap) === Just snap
  where
    isRelease :: SavedFlow -> Bool
    isRelease (SavedRelease _) = True
    isRelease _                = False

-- | A session read some seconds after it was written has lost them: gone
-- once its Session Expiry Interval has passed; a message's Message Expiry
-- Interval shortened by them, and the message dropped once it has run out,
-- except a QoS 2 message already sent, which keeps at least one second.
prop_snapshotAging :: Property
prop_snapshotAging = withTests 1000 $ property do
  spec "MQTT-3.1.2-23, MQTT-4.3.3-7, v5 §3.3.2.3.3"
  expiry <- forAll (Gen.choice [SessionExpiryInterval <$> Gen.word32 (Range.linear 1 30), pure SessionNeverExpires])
  qos <- forAll (Gen.element [AtLeastOnce, ExactlyOnce])
  interval <- forAll (Gen.maybe (Gen.word32 (Range.linear 1 30)))
  saved <- forAll (Gen.word64 (Range.linear 0 4000000000))
  waited <- forAll (Gen.word64 (Range.linear 0 40))
  let requested :: MessageExpiryInterval
      requested = maybe NoMessageExpiryInterval MessageExpiryInterval interval
      m = (outbound qos) {messageProperties = def {Publish.propMessageExpiryInterval = requested}}
      traces =
        run
          MQTT50
          ( at
              0
              [ Command (CmdConnect (RequestId 0) (persistent MQTT50) {connectProperties = def {Connect.propSessionExpiryInterval = expiry}}),
                Received (ConnAckPacket (accepting MQTT50 False def)),
                Command (CmdPublish (RequestId 5) m)
              ]
          )
      wait = if qos == ExactlyOnce then AwaitingRec else AwaitingAck
      gone = expiry /= SessionNeverExpires && waited >= fromIntegral (getSessionExpiryInterval expiry)
      left :: Maybe MessageExpiryInterval
      left = case interval of
        Nothing -> Just NoMessageExpiryInterval
        Just i
          | fromIntegral waited < i -> Just (MessageExpiryInterval (i - fromIntegral waited))
          | qos == ExactlyOnce -> Just (MessageExpiryInterval 1)
          | otherwise -> Nothing
      expected =
        Snapshot
          (ClientId "c")
          expiry
          [SavedPublish wait (PacketId 1) m {messageProperties = def {Publish.propMessageExpiryInterval = e}} | Just e <- [left]]
          []
  cover 10 "session gone" gone
  cover 10 "message aged" (not gone && isJust interval && isJust left && left /= Just requested)
  cover 5 "message dropped" (not gone && isNothing left)
  cover 3 "QoS 2 message kept" (not gone && qos == ExactlyOnce && any (<= fromIntegral waited) interval)
  annotate (renderTraces traces)
  snap <- evalMaybe (snapshot (traceEngine (last traces)))
  bytes <- evalMaybe (encodeSnapshot saved MQTT50 snap)
  decodeSnapshot (saved + waited) MQTT50 bytes === if gone then Left SnapshotExpired else Right expected

-- | A snapshot is read only at the version it was written at, in full, and
-- in its format: the other version is a version mismatch, and every
-- truncation and every other format byte are malformed.
prop_snapshotRejects :: Property
prop_snapshotRejects = withTests 1000 $ property do
  scenario <- forAllWith renderScenario genScenario
  format <- forAll ((\b -> if b >= 2 then b + 1 else b) <$> Gen.word8 (Range.constant 0 254))
  let (_, snap) = held scenario
      version = scenarioVersion scenario
      other = if version == MQTT50 then MQTT311 else MQTT50
  cover 8 "outbound flows" (not (null (snapshotFlows snap)))
  bytes <- evalMaybe (encodeSnapshot 1000 version snap)
  decodeSnapshot 1000 version bytes === Right snap
  decodeSnapshot 1000 other bytes === Left SnapshotVersionMismatch
  [n | n <- [0 .. ByteString.length bytes - 1], not (malformed (decodeSnapshot 1000 version (ByteString.take n bytes)))] === []
  decodeSnapshot 1000 version (ByteString.cons format (ByteString.drop 1 bytes)) === Left (SnapshotMalformed "unknown snapshot format")
  where
    malformed :: Either SnapshotError a -> Bool
    malformed (Left (SnapshotMalformed _)) = True
    malformed _                            = False

--------------------------------------------------------------------------------

-- | A QoS 1 PUBLISH awaiting PUBACK with a Message Expiry Interval of 10, a
-- QoS 2 PUBLISH awaiting PUBREC, a QoS 2 PUBLISH awaiting PUBCOMP, and a
-- QoS 2 identifier received, with a Session Expiry Interval of 600.
formatEngine :: Engine
formatEngine =
  traceEngine
    ( last
        ( run
            MQTT50
            ( at
                0
                [ Command (CmdConnect (RequestId 0) (persistent MQTT50)),
                  Received (ConnAckPacket (accepting MQTT50 False def)),
                  Command (CmdPublish (RequestId 5) (expiring AtLeastOnce 10)),
                  Command (CmdPublish (RequestId 6) (outbound ExactlyOnce)),
                  Received (PubRecPacket (ackOf 2 0x00)),
                  Command (CmdPublish (RequestId 7) (outbound ExactlyOnce)),
                  Received (inbound ExactlyOnce 7)
                ]
            )
        )
    )

-- | The bytes of 'formatEngine' saved at 1000 seconds, in format 2. The first
-- message expires at 1010 seconds; the other does not expire, so its deadline
-- is 0.
formatBytes :: [Word8]
formatBytes =
  [ 2, 5, 0, 1, 99, 0, 0, 2, 88, 0, 0, 0, 0, 0, 0, 3, 232, 0, 0, 0, 3,
    1, 0, 1, 0, 0, 0, 0, 0, 0, 3, 242, 0, 0, 0, 14, 50, 12, 0, 1, 116, 0, 1, 5, 2, 0, 0, 0, 10, 120,
    3, 0, 2,
    2, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9, 52, 7, 0, 1, 116, 0, 3, 0, 120,
    0, 0, 0, 1, 0, 7
  ]

-- | A snapshot of 'formatEngine' is the format 2 layout, byte for byte.
prop_snapshotFormat :: Property
prop_snapshotFormat = property do
  fmap ByteString.unpack (snapshot formatEngine >>= encodeSnapshot 1000 MQTT50) === Just formatBytes

-- | The format 2 bytes of 'formatEngine' load back to the same snapshot.
prop_snapshotFormatLoads :: Property
prop_snapshotFormatLoads = property do
  decodeSnapshot 1000 MQTT50 (ByteString.pack formatBytes)
    === Right
      Snapshot
        { snapshotClientId = ClientId "c",
          snapshotExpiry = SessionExpiryInterval 600,
          snapshotFlows = savedFlows formatEngine,
          snapshotInbound = [PacketId 7]
        }

-- | The deadline stored with a message decides what it has left when read,
-- up to the interval stored in its PUBLISH (10). Read at 1000 seconds, a
-- deadline of 1004 leaves 4, one of 2000 leaves the 10 and no more, and one
-- of 1000 has passed, so the message is left out.
prop_snapshotDeadline :: Property
prop_snapshotDeadline = property do
  firstExpiry [0, 0, 0, 0, 0, 0, 3, 236] === Right [Just 4]
  firstExpiry [0, 0, 0, 0, 0, 0, 7, 208] === Right [Just 10]
  firstExpiry [0, 0, 0, 0, 0, 0, 3, 232] === Right []
  where
    firstExpiry :: [Word8] -> Either SnapshotError [Maybe Word32]
    firstExpiry deadline =
      fmap
        (\snap -> [expiryOf m | SavedPublish AwaitingAck _ m <- snapshotFlows snap])
        (decodeSnapshot 1000 MQTT50 (ByteString.pack (take 24 formatBytes ++ deadline ++ drop 32 formatBytes)))

-- | A snapshot that is well formed but that the engine could not resume is
-- not read: 'formatBytes' with a packet identifier of 0, one identifier in
-- two flows, a PUBLISH whose QoS is not the one its flow waits for, or one
-- that cannot be sent again as stored. The last flow written back unchanged
-- still loads.
prop_snapshotContent :: Property
prop_snapshotContent = property do
  loads (lastFlow [52, 7, 0, 1, 116, 0, 3, 0, 120]) === True
  [name | (name, bytes) <- cases, loads bytes] === []
  where
    loads :: [Word8] -> Bool
    loads = isRight . decodeSnapshot 1000 MQTT50 . ByteString.pack

    set :: Int -> Word8 -> [Word8]
    set index byte = take index formatBytes ++ [byte] ++ drop (index + 1) formatBytes

    lastFlow :: [Word8] -> [Word8]
    lastFlow publish =
      take 53 formatBytes
        ++ [2, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, fromIntegral (length publish)]
        ++ publish
        ++ drop 77 formatBytes

    cases :: [(String, [Word8])]
    cases =
      [ ("release with identifier 0", set 52 0),
        ("identifier 1 in two flows", set 52 1),
        ("received identifier 0", set 82 0),
        ("QoS 1 PUBLISH in a flow awaiting PUBREC", set 21 2),
        ("QoS 2 PUBLISH in a flow awaiting PUBACK", set 53 1),
        ("PUBLISH with a Topic Alias", lastFlow [52, 10, 0, 1, 116, 0, 3, 3, 35, 0, 5, 120]),
        ("PUBLISH with a Subscription Identifier", lastFlow [52, 9, 0, 1, 116, 0, 3, 2, 11, 1, 120])
      ]

-- | A restored message counts its Message Expiry Interval from the restore,
-- so the time it is held in this process comes off it: restored at 0 with
-- an interval of 60 and resent at 10 seconds, it carries 50.
prop_restoredAgesInProcess :: Property
prop_restoredAgesInProcess = property do
  spec "v5 §3.3.2.3.3"
  let source =
        traceEngine
          ( last
              ( run
                  MQTT50
                  ( at
                      0
                      [ Command (CmdConnect (RequestId 0) (persistent MQTT50)),
                        Received (ConnAckPacket (accepting MQTT50 False def)),
                        Command (CmdPublish (RequestId 5) (expiring AtLeastOnce 60))
                      ]
                  )
              )
          )
  bytes <- evalMaybe (snapshot source >>= encodeSnapshot 1000 MQTT50)
  snap <- evalEither (decodeSnapshot 1000 MQTT50 bytes)
  let traces =
        runFrom
          (restoredEngine MQTT50 (MonoTime 0) snap)
          (at 10000 [Tick, Command (CmdConnect (RequestId 200) (persistent MQTT50)), Received (ConnAckPacket (accepting MQTT50 True def))])
  annotate (renderTraces traces)
  [expiryOf (publishMessage p) | t <- traces, PublishPacket p <- sent (traceOutputs t)] === [Just 50]

--------------------------------------------------------------------------------

-- | 'outbound' with this Message Expiry Interval.
expiring :: QoS -> Word32 -> Message Topic PublishProperties
expiring qos n = (outbound qos) {messageProperties = def {Publish.propMessageExpiryInterval = MessageExpiryInterval n}}

expiryOf :: Message topic PublishProperties -> Maybe Word32
expiryOf = getMessageExpiryInterval . Publish.propMessageExpiryInterval . messageProperties
