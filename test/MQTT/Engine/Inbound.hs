{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Engine.Inbound": what the engine does with the
-- server's PUBLISH and PUBREL packets.
module MQTT.Engine.Inbound
  ( tests,
    -- * Properties
    prop_payloadFormat,
    prop_inboundCauses,
    prop_pubrelAnswered,
    prop_qos2Duplicate,
    prop_acksSuccessNoProperties,
  )
where

import Control.Monad (forM_, when)
import Data.Bits (shiftR)
import Data.ByteString qualified as ByteString
import Data.Default (def)
import Data.Text.Encoding qualified as Text
import Data.Word (Word16, Word8)
import Hedgehog (Gen, Property, annotate, cover, failure, forAll, property,
                 withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Test.Tasty (TestTree, testGroup)
import Test.Vectors (named)

import Network.MQTT.Codec (encodePacket)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Engine (Engine)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Publish (Publish (..), PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Property (ReceiveMaximum (..), TopicAlias (..),
                              TopicAliasMaximum (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Test.Engine (Trace (..), accepting, ackOf, at, closed, connectFor,
                    connectedBy, delivered, disconnectsThenCloses, inbound,
                    opening, outbound, renderTraces, run, runFrom, runWith,
                    sent, testConfig)
import Test.Gen.Core (genSmallBytes, genSmallText, genVersion)
import Test.Gen.Engine (genHandshake)
import Test.Tree (example, prop, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Inbound"
    [ prop "payloadFormat" prop_payloadFormat,
      example "inboundCauses" prop_inboundCauses,
      prop "pubrelAnswered" prop_pubrelAnswered,
      example "qos2Duplicate" prop_qos2Duplicate,
      example "acksSuccessNoProperties" prop_acksSuccessNoProperties
    ]

--------------------------------------------------------------------------------

-- | With the check on, a 5.0 PUBLISH with Payload Format Indicator 1 whose
-- payload is not UTF-8 is not delivered: DISCONNECT 0x99, then the close.
-- Every other PUBLISH, and every one with the check off, is delivered.
prop_payloadFormat :: Property
prop_payloadFormat = withTests 1000 $ property do
  spec "v5 §3.3.2.3.2, v5 §4.13.1"
  version <- forAll genVersion
  (connect, connAck) <- forAll (genHandshake version)
  check <- forAll Gen.bool
  indicator <- forAll (if version == MQTT50 then Gen.bool else pure False)
  utf8 <- forAll Gen.bool
  payload <- forAll (if utf8 then Text.encodeUtf8 <$> genSmallText else (`ByteString.snoc` 0xFF) <$> genSmallBytes)
  let m = (outbound AtMostOnce) {messagePayload = Payload payload, messageProperties = def {Publish.propPayloadFormatIndicator = indicator}}
      traces = runWith testConfig {configCheckPayloadFormat = check} (connectedBy connect connAck) (at 0 [Received (PublishPacket (Publish False Nothing (named m)))])
      refused = check && indicator && not utf8
  cover 3 "refused" refused
  cover 2 "not UTF-8, delivered unchecked" (not check && indicator && not utf8)
  cover 3 "UTF-8, checked" (check && indicator && utf8)
  annotate (renderTraces traces)
  case traces of
    [t]
      | refused -> do
          disconnectsThenCloses (ReasonCode 0x99) (traceOutputs t)
          closed (traceOutputs t) === [ClosedProtocolError PayloadFormatInvalid]
          delivered (traceOutputs t) === []
      | otherwise -> do
          delivered (traceOutputs t) === [(Nothing, m)]
          sent (traceOutputs t) === []
          closed (traceOutputs t) === []
    _ -> failure

-- | A PUBLISH the server may not send closes with the rule it breaks: a Topic
-- Alias above our Topic Alias Maximum, an alias no PUBLISH has defined, and
-- a QoS 1 PUBLISH beyond our Receive Maximum.
prop_inboundCauses :: Property
prop_inboundCauses = property do
  spec "v5 §3.3.2.3.4, v5 §3.3.4"
  forM_ rows \(name, received, cause) -> do
    annotate name
    let traces = runFrom start (at 0 (map Received received))
    annotate (renderTraces traces)
    closed (concatMap traceOutputs traces) === [ClosedProtocolError cause]
  where
    start :: Engine
    start = connectedBy connect (accepting MQTT50 False def)

    connect :: Connect
    connect =
      (connectFor MQTT50)
        { connectProperties = def {Connect.propTopicAliasMaximum = TopicAliasMaximum 2, Connect.propReceiveMaximum = ReceiveMaximum 1}
        }

    rows :: [(String, [Packet], ProtocolError)]
    rows =
      [ ("alias above our maximum", [aliased (NamedWithAlias "t" (TopicAlias 3))], TopicAliasAboveMaximum),
        ("alias never defined", [aliased (AliasOnly (TopicAlias 1))], UnknownTopicAlias),
        ("beyond our Receive Maximum", [inbound AtLeastOnce 1, inbound AtLeastOnce 2], ReceiveMaximumExceeded)
      ]

    aliased :: PublishTopic -> Packet
    aliased topic = PublishPacket (Publish False Nothing (outbound AtMostOnce) {messageTopic = topic})

-- | A PUBREL is answered with PUBCOMP for its identifier: reason 0x00 when a
-- QoS 2 PUBLISH with that identifier was received and not yet released,
-- otherwise 0x92, Packet Identifier not found, on 5.0. On 3.1.1, which has
-- no reason code, the PUBCOMP is the four-byte form.
prop_pubrelAnswered :: Property
prop_pubrelAnswered = withTests 1000 $ property do
  spec "MQTT-4.3.3-11, v5 §3.7.2.1, v3 §3.7"
  version <- forAll genVersion
  (connect, connAck) <- forAll (roomy <$> genHandshake version)
  received <- forAll (Gen.list (Range.linear 0 3) ((,) <$> Gen.element [AtLeastOnce, ExactlyOnce] <*> genId))
  released <- forAll genId
  let start = connectedBy connect connAck
      traces = runFrom start (at 0 (map (\(qos, p) -> Received (inbound qos p)) received ++ [Received (PubRelPacket (ackOf released 0x00))]))
      known = (ExactlyOnce, released) `elem` received
      reason = if known || version == MQTT311 then 0x00 else 0x92
      answer = PubCompPacket (ackOf released reason)
  cover 5 "known" known
  cover 20 "unknown" (not known)
  cover 5 "unknown, a QoS 1 PUBLISH with its identifier" (not known && (AtLeastOnce, released) `elem` received)
  annotate (renderTraces traces)
  traceOutputs (last traces) === [Send answer]
  when (version == MQTT311) do
    encodePacket MQTT311 answer === Right (ByteString.pack [0x70, 0x02, fromIntegral (released `shiftR` 8), fromIntegral released])
  where
    genId :: Gen Word16
    genId = Gen.word16 (Range.constant 1 2)

    -- Our Receive Maximum allows every PUBLISH received.
    roomy :: (Connect, c) -> (Connect, c)
    roomy (connect, connAck) = (connect {connectProperties = (connectProperties connect) {Connect.propReceiveMaximum = ReceiveMaximum maxBound}}, connAck)

--------------------------------------------------------------------------------

-- | A QoS 2 PUBLISH that arrives again before PUBREL, with the same
-- identifier, is answered with PUBREC and not delivered a second time.
prop_qos2Duplicate :: Property
prop_qos2Duplicate = property do
  spec "MQTT-4.3.3-2, MQTT-4.3.3-9"
  let traces =
        run
          MQTT311
          (opening (connectFor MQTT311) (accepting MQTT311 False def) ++ at 0 [Received (inbound ExactlyOnce 7), Enqueued (PacketId 7), Received (inbound ExactlyOnce 7)])
  annotate (renderTraces traces)
  delivered (traceOutputs (traces !! 2)) === [(Just (PacketId 7), outbound ExactlyOnce)]
  sent (traceOutputs (traces !! 3)) === [PubRecPacket (ackOf 7 0x00)]
  sent (traceOutputs (traces !! 4)) === [PubRecPacket (ackOf 7 0x00)]
  delivered (traceOutputs (traces !! 4)) === []

-- | The PUBACK and PUBREC the client sends for inbound messages, and the
-- PUBREL for an outbound QoS 2 message, carry reason 0x00 and no properties:
-- on the wire each is the full form with Property Length 0.
prop_acksSuccessNoProperties :: Property
prop_acksSuccessNoProperties = property do
  spec "MQTT-3.4.2-1, MQTT-3.5.2-1, MQTT-3.6.2-1, MQTT-3.4.2-2, MQTT-3.4.2-3, MQTT-3.5.2-2, MQTT-3.5.2-3, MQTT-3.6.2-2, MQTT-3.6.2-3"
  let traces =
        run
          MQTT50
          ( opening (connectFor MQTT50) (accepting MQTT50 False def)
              ++ at
                0
                [ Received (inbound AtLeastOnce 3),
                  Enqueued (PacketId 3),
                  Received (inbound ExactlyOnce 4),
                  Enqueued (PacketId 4),
                  Command (CmdPublish (RequestId 5) (outbound ExactlyOnce)),
                  Received (PubRecPacket (ackOf 1 0x00))
                ]
          )
      acks = [p | t <- traces, p <- sent (traceOutputs t), isAck p]
  annotate (renderTraces traces)
  acks === [PubAckPacket (ackOf 3 0x00), PubRecPacket (ackOf 4 0x00), PubRelPacket (ackOf 1 0x00)]
  map (encodePacket MQTT50) acks
    === map (Right . ByteString.pack) [[0x40, 0x04, 0x00, 0x03, 0x00, 0x00], [0x50, 0x04, 0x00, 0x04, 0x00, 0x00], [0x62, 0x04, 0x00, 0x01, 0x00, 0x00 :: Word8]]
  where
    isAck :: Packet -> Bool
    isAck (PubAckPacket _) = True
    isAck (PubRecPacket _) = True
    isAck (PubRelPacket _) = True
    isAck _                = False
