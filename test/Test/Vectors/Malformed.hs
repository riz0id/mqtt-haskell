{-# LANGUAGE OverloadedStrings #-}

-- | Malformed Packet and Protocol Error cases on the decoder. Where
-- implementation-plan §8 has no row, the class is the one the cited spec rule
-- names, and cases where the spec names no class are listed in the report.
module Test.Vectors.Malformed
  ( tests,
  )
where

import Data.Word (Word8)
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Codec
import Network.MQTT.Core (ProtocolVersion (..))
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.Property (PropertyIdentifier (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Test.Vectors (bytes, eq, failsAs, failsWith, str)

-- Run a case under both versions.
bothV :: String -> ReasonCode -> [Word8] -> [TestTree]
bothV name cls bs =
  [failsWith (name ++ " (3.1.1)") MQTT311 cls bs, failsWith (name ++ " (5.0)") MQTT50 cls bs]

-- Run a case whose bytes depend on the version.
forV :: String -> ReasonCode -> (ProtocolVersion -> [Word8]) -> [TestTree]
forV name cls f =
  [failsWith (name ++ " (3.1.1)") v cls (f v) | v <- [MQTT311]]
    ++ [failsWith (name ++ " (5.0)") v cls (f v) | v <- [MQTT50]]

-- A QoS 0 PUBLISH with DUP set, topic "a/b" and payload "hi", for a version.
dupQoS0 :: ProtocolVersion -> [Word8]
dupQoS0 v = frame 0x38 ([0x00, 0x03] ++ str "a/b" ++ emptyProps v ++ [0x68, 0x69])

-- The DUP flag of the decoded packet, if it decodes as a PUBLISH.
publishDupOf :: ProtocolVersion -> Maybe Bool
publishDupOf v =
  case decodePacket v (bytes (dupQoS0 v)) of
    Decoded (PublishPacket p) _ -> Just (publishDup p)
    _                           -> Nothing

-- An empty property set, which only 5.0 writes.
emptyProps :: ProtocolVersion -> [Word8]
emptyProps MQTT311 = []
emptyProps MQTT50  = [0x00]

-- A fixed header and body; the body is shorter than 128 bytes.
frame :: Word8 -> [Word8] -> [Word8]
frame hdr body = hdr : fromIntegral (length body) : body

-- CONNECT with the given flags and the payload after the keep-alive and properties.
connect :: Word8 -> [Word8] -> ProtocolVersion -> [Word8]
connect flags rest v =
  frame 0x10 ([0x00, 0x04] ++ str "MQTT" ++ [level, flags, 0x00, 0x3C] ++ emptyProps v ++ rest)
  where
    level = if v == MQTT311 then 4 else 5

tests :: TestTree
tests =
  testGroup
    "malformed"
    ( concat
        [ -- Fixed header flags are checked by Codec.Packet.reservedFlags.
          -- PUBLISH QoS 3 [MQTT-3.3.1-4].
          bothV "PUBLISH with QoS 3 [MQTT-3.3.1-4]" ReasonMalformedPacket ([0x36, 0x07, 0x00, 0x03] ++ str "a/b" ++ [0x00, 0x01]),
          -- Authentication Data without an Authentication Method is a Protocol
          -- Error in CONNECT, CONNACK and AUTH (v5 §3.1.2.11.10).
          [ failsWith "CONNECT with Authentication Data and no method (5.0)" MQTT50 ReasonProtocolError
              (frame 0x10 ([0x00, 0x04] ++ str "MQTT" ++ [0x05, 0x02, 0x00, 0x3C, 0x04, 0x16, 0x00, 0x01, 0x78, 0x00, 0x01, 0x63])),
            failsWith "CONNACK with Authentication Data and no method (5.0)" MQTT50 ReasonProtocolError
              (frame 0x20 [0x00, 0x00, 0x04, 0x16, 0x00, 0x01, 0x78]),
            failsWith "AUTH with Authentication Data and no method (5.0)" MQTT50 ReasonProtocolError
              (frame 0xF0 [0x00, 0x04, 0x16, 0x00, 0x01, 0x78])
          ],
          -- DUP set on a QoS 0 PUBLISH is a sender error ([MQTT-3.3.1-2]). The
          -- receiver accepts the packet and clears the flag.
          [ eq "DUP on a QoS 0 PUBLISH is accepted with DUP cleared (3.1.1)" (publishDupOf MQTT311) (Just False),
            eq "DUP on a QoS 0 PUBLISH is accepted with DUP cleared (5.0)" (publishDupOf MQTT50) (Just False)
          ],
          -- Remaining Length (v3 §2.2.3; v5 §2.1.4, [MQTT-1.5.5-1]).
          bothV "non-minimal Remaining Length" ReasonMalformedPacket [0xC0, 0x80, 0x00],
          bothV "five-byte Remaining Length" ReasonMalformedPacket [0x30, 0x80, 0x80, 0x80, 0x80, 0x01],
          -- Strings (v3 [MQTT-1.5.3-1], [MQTT-1.5.3-2]; v5 [MQTT-1.5.4-1], [MQTT-1.5.4-2]).
          bothV "invalid UTF-8 in topic" ReasonMalformedPacket [0x30, 0x04, 0x00, 0x02, 0xC3, 0x28],
          bothV "overlong UTF-8 in topic" ReasonMalformedPacket [0x30, 0x04, 0x00, 0x02, 0xC0, 0xAF],
          bothV "UTF-16 surrogate in topic" ReasonMalformedPacket [0x30, 0x05, 0x00, 0x03, 0xED, 0xA0, 0x80],
          bothV "U+0000 in topic" ReasonMalformedPacket [0x30, 0x05, 0x00, 0x03, 0x61, 0x00, 0x62],
          forV "U+0000 in topic filter" ReasonMalformedPacket (\v -> frame 0xA2 ([0x00, 0x0B] ++ emptyProps v ++ [0x00, 0x03, 0x61, 0x00, 0x62])),
          forV "invalid UTF-8 in client identifier" ReasonMalformedPacket (connect 0x02 [0x00, 0x02, 0xC3, 0x28]),
          forV "U+0000 in client identifier" ReasonMalformedPacket (connect 0x02 [0x00, 0x02, 0x61, 0x00]),
          bothV "string length overruns the body" ReasonMalformedPacket [0x30, 0x03, 0x00, 0x05, 0x61],
          -- Packet identifiers (v3 [MQTT-2.3.1-1]; v5 [MQTT-2.2.1-3]).
          bothV "PUBACK with packet identifier 0" ReasonProtocolError [0x40, 0x02, 0x00, 0x00],
          bothV "PUBREL with packet identifier 0" ReasonProtocolError [0x62, 0x02, 0x00, 0x00],
          bothV "PUBLISH QoS 1 with packet identifier 0" ReasonProtocolError ([0x32, 0x07, 0x00, 0x03] ++ str "a/b" ++ [0x00, 0x00]),
          forV "SUBSCRIBE with packet identifier 0" ReasonProtocolError (\v -> frame 0x82 ([0x00, 0x00] ++ emptyProps v ++ [0x00, 0x03] ++ str "a/b" ++ [0x01])),
          bothV "UNSUBACK with packet identifier 0" ReasonProtocolError [0xB0, 0x02, 0x00, 0x00],
          -- A Response Topic is a topic name, so a wildcard or an empty one is a
          -- Protocol Error (v5 MQTT-3.3.2-14).
          [ failsWith "PUBLISH Response Topic with + (5.0)" MQTT50 ReasonProtocolError (frame 0x30 ([0x00, 0x01] ++ str "t" ++ [0x06, 0x08, 0x00, 0x03] ++ str "r/+")),
            failsWith "PUBLISH Response Topic with # (5.0)" MQTT50 ReasonProtocolError (frame 0x30 ([0x00, 0x01] ++ str "t" ++ [0x06, 0x08, 0x00, 0x03] ++ str "r/#")),
            failsWith "PUBLISH Response Topic empty (5.0)" MQTT50 ReasonProtocolError (frame 0x30 ([0x00, 0x01] ++ str "t" ++ [0x03, 0x08, 0x00, 0x00]))
          ],
          -- Bodies.
          bothV "PINGREQ with a body" ReasonMalformedPacket [0xC0, 0x01, 0x00],
          bothV "PINGRESP with a body" ReasonMalformedPacket [0xD0, 0x01, 0x00],
          -- CONNECT (v3 §3.1.2; v5 §3.1.2).
          [failsWith "PUBACK with a trailing byte (3.1.1)" MQTT311 ReasonMalformedPacket [0x40, 0x03, 0x00, 0x01, 0x00]],
          forV "CONNECT reserved flag set [MQTT-3.1.2-3]" ReasonMalformedPacket (connect 0x03 ([0x00, 0x02] ++ str "ab")),
          forV "CONNECT Will QoS 3 [MQTT-3.1.2-14]" ReasonMalformedPacket (connect 0x1E ([0x00, 0x02] ++ str "ab")),
          forV "CONNECT Will QoS 1 without Will Flag [MQTT-3.1.2-13]" ReasonMalformedPacket (connect 0x0A ([0x00, 0x02] ++ str "ab")),
          forV "CONNECT Will Retain without Will Flag [MQTT-3.1.2-15]" ReasonMalformedPacket (connect 0x22 ([0x00, 0x02] ++ str "ab")),
          forV "CONNECT wrong Protocol Name" ReasonProtocolError (\v -> frame 0x10 ([0x00, 0x04] ++ str "MQTX" ++ [if v == MQTT311 then 4 else 5, 0x02, 0x00, 0x3C] ++ emptyProps v ++ [0x00, 0x02] ++ str "ab")),
          [ failsWith "CONNECT password without user name (3.1.1) [MQTT-3.1.2-22]" MQTT311 ReasonMalformedPacket
              (connect 0x42 ([0x00, 0x02] ++ str "ab" ++ [0x00, 0x01] ++ str "w") MQTT311)
          ],
          -- CONNACK (v3 [MQTT-3.2.2-1]; v5 §3.2.2.1).
          [ failsWith "CONNACK reserved acknowledge flag (3.1.1)" MQTT311 ReasonMalformedPacket [0x20, 0x02, 0x02, 0x00],
            failsWith "CONNACK reserved acknowledge flag (5.0)" MQTT50 ReasonMalformedPacket [0x20, 0x03, 0x02, 0x00, 0x00]
          ],
          -- SUBSCRIBE (v3 §3.8.3; v5 §3.8.3.1).
          forV "SUBSCRIBE without a filter [MQTT-3.8.3-3]" ReasonProtocolError (\v -> frame 0x82 ([0x00, 0x0A] ++ emptyProps v)),
          [ failsWith "SUBSCRIBE option reserved bits set (3.1.1) [MQTT-3-8.3-4]" MQTT311 ReasonMalformedPacket
              ([0x82, 0x08, 0x00, 0x0A, 0x00, 0x03] ++ str "a/b" ++ [0x04]),
            failsWith "SUBSCRIBE Maximum QoS 3 (3.1.1)" MQTT311 ReasonMalformedPacket
              ([0x82, 0x08, 0x00, 0x0A, 0x00, 0x03] ++ str "a/b" ++ [0x03]),
            failsWith "SUBSCRIBE option reserved bits set (5.0) [MQTT-3.8.3-5]" MQTT50 ReasonMalformedPacket
              ([0x82, 0x09, 0x00, 0x0A, 0x00, 0x00, 0x03] ++ str "a/b" ++ [0x40]),
            failsWith "SUBSCRIBE Maximum QoS 3 (5.0)" MQTT50 ReasonProtocolError
              ([0x82, 0x09, 0x00, 0x0A, 0x00, 0x00, 0x03] ++ str "a/b" ++ [0x03]),
            failsWith "SUBSCRIBE Retain Handling 3 (5.0)" MQTT50 ReasonProtocolError
              ([0x82, 0x09, 0x00, 0x0A, 0x00, 0x00, 0x03] ++ str "a/b" ++ [0x30]),
            failsWith "SUBSCRIBE No Local on a shared subscription [MQTT-3.8.3-4]" MQTT50 ReasonProtocolError
              ([0x82, 0x10, 0x00, 0x0A, 0x00, 0x00, 0x0A] ++ str "$share/g/a" ++ [0x04]),
            -- Subscription Identifier (v5 §3.8.2.1.2).
            failsWith "SUBSCRIBE Subscription Identifier 0" MQTT50 ReasonProtocolError
              ([0x82, 0x0B, 0x00, 0x0A, 0x02, 0x0B, 0x00, 0x00, 0x03] ++ str "a/b" ++ [0x00]),
            failsWith "SUBSCRIBE Subscription Identifier twice" MQTT50 ReasonProtocolError
              ([0x82, 0x0D, 0x00, 0x0A, 0x04, 0x0B, 0x01, 0x0B, 0x02, 0x00, 0x03] ++ str "a/b" ++ [0x00])
          ],
          -- Properties (v5 §2.2.2).
          [ failsWith "unknown property identifier" MQTT50 ReasonMalformedPacket
              ([0x30, 0x06, 0x00, 0x01] ++ str "a" ++ [0x02, 0x7F, 0x00]),
            failsWith "property not allowed in PUBLISH" MQTT50 ReasonMalformedPacket
              ([0x30, 0x09, 0x00, 0x01] ++ str "a" ++ [0x05, 0x11, 0x00, 0x00, 0x00, 0x01]),
            failsWith "duplicate Message Expiry Interval" MQTT50 ReasonProtocolError
              ([0x30, 0x0E, 0x00, 0x01] ++ str "a" ++ [0x0A, 0x02, 0x00, 0x00, 0x00, 0x01, 0x02, 0x00, 0x00, 0x00, 0x01]),
            failsWith "Topic Alias 0 in PUBLISH is Topic Alias invalid, 0x94 (v5 §3.3.2.3.4)" MQTT50 ReasonTopicAliasInvalid
              ([0x30, 0x07, 0x00, 0x01] ++ str "a" ++ [0x03, 0x23, 0x00, 0x00]),
            -- The error names the rule and the property.
            failsAs "duplicate Message Expiry Interval, by cause" MQTT50 (ProtocolViolation (DuplicateProperty PropMessageExpiryInterval))
              ([0x30, 0x0E, 0x00, 0x01] ++ str "a" ++ [0x0A, 0x02, 0x00, 0x00, 0x00, 0x01, 0x02, 0x00, 0x00, 0x00, 0x01]),
            failsAs "Topic Alias 0 in PUBLISH, by cause" MQTT50 (ProtocolViolation TopicAliasZero)
              ([0x30, 0x07, 0x00, 0x01] ++ str "a" ++ [0x03, 0x23, 0x00, 0x00]),
            failsAs "SUBSCRIBE Subscription Identifier 0, by cause" MQTT50 (ProtocolViolation (InvalidPropertyValue PropSubscriptionIdentifier))
              ([0x82, 0x0B, 0x00, 0x0A, 0x02, 0x0B, 0x00, 0x00, 0x03] ++ str "a/b" ++ [0x00]),
            failsWith "property length overruns the body" MQTT50 ReasonMalformedPacket
              ([0x30, 0x04, 0x00, 0x01] ++ str "a" ++ [0x05]),
            failsWith "empty Topic Name without Topic Alias (5.0)" MQTT50 ReasonProtocolError [0x30, 0x03, 0x00, 0x00, 0x00],
            -- A User Property is a UTF-8 String Pair; either string not
            -- well-formed UTF-8 is a Malformed Packet (v5 [MQTT-1.5.7-1]).
            failsWith "User Property name not UTF-8 [MQTT-1.5.7-1]" MQTT50 ReasonMalformedPacket
              ([0x30, 0x0C, 0x00, 0x01] ++ str "a" ++ [0x08, 0x26, 0x00, 0x02, 0xC3, 0x28, 0x00, 0x01] ++ str "v"),
            failsWith "User Property value not UTF-8 [MQTT-1.5.7-1]" MQTT50 ReasonMalformedPacket
              ([0x30, 0x0C, 0x00, 0x01] ++ str "a" ++ [0x08, 0x26, 0x00, 0x01] ++ str "k" ++ [0x00, 0x02, 0xC3, 0x28]),
            -- A Byte property other than 0 or 1 is Protocol Error (v5 §3.2.2.3.4,
            -- §3.2.2.3.5, §3.1.2.11.7); Payload Format Indicator other than 0 or 1
            -- is Malformed Packet (v5 §2.2.2.2).
            failsWith "CONNACK Maximum QoS 2 (5.0)" MQTT50 ReasonProtocolError
              [0x20, 0x05, 0x00, 0x00, 0x02, 0x24, 0x02],
            failsWith "CONNACK Retain Available 2 (5.0)" MQTT50 ReasonProtocolError
              [0x20, 0x05, 0x00, 0x00, 0x02, 0x25, 0x02],
            failsWith "CONNECT Request Problem Information 2 (5.0)" MQTT50 ReasonProtocolError
              (frame 0x10 ([0x00, 0x04] ++ str "MQTT" ++ [0x05, 0x02, 0x00, 0x3C, 0x02, 0x17, 0x02, 0x00, 0x01] ++ str "a")),
            failsWith "PUBLISH Payload Format Indicator 2 (5.0)" MQTT50 ReasonMalformedPacket
              ([0x30, 0x06, 0x00, 0x01] ++ str "a" ++ [0x02, 0x01, 0x02])
          ]
        ]
    )
