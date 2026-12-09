{-# LANGUAGE OverloadedStrings #-}

-- | Packet golden vectors. Neither specification gives byte examples for whole
-- packets, so every vector here is built by hand from the bit layouts of v3 §3
-- and v5 §3 (section cited per group).
module Codec.Golden
  ( tests,
  )
where

import Data.List.NonEmpty (NonEmpty (..))
import Data.Word (Word8)
import Test.Tasty (TestTree, testGroup)

import Codec.Gen
import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Codec
import Network.MQTT.Packet
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckResult (..), ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Disconnect qualified as Disconnect
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.Packet.Subscribe qualified as Subscribe
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..))
import Network.MQTT.Property
  ( KeepAlive (..),
    MessageExpiryInterval (..),
    PacketSize (..),
    ReceiveMaximum (..),
    SessionExpiryInterval (..),
    integralToSubscriptionIdentifier,
  )
import Network.MQTT.ProtocolVersion (ProtocolVersion (..))
import Network.MQTT.QoS (QoS (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription
import Network.MQTT.SubscriptionFilter

-- | Both directions: encode gives the bytes, decode gives the packet.
both :: String -> ProtocolVersion -> [Word8] -> Packet -> [TestTree]
both name v bs p =
  [ eq (name ++ ": encode") (encodePacket v p) (Right (bytes bs)),
    eq (name ++ ": decode") (decodePacket v (bytes bs)) (Decoded p mempty)
  ]

-- | Decode only: the bytes are a short form the encoder never writes.
decodeOnly :: String -> ProtocolVersion -> [Word8] -> Packet -> TestTree
decodeOnly name v bs p = eq (name ++ ": decode") (decodePacket v (bytes bs)) (Decoded p mempty)

tests :: TestTree
tests =
  testGroup
    "Golden vectors"
    [ testGroup "CONNECT (v3 §3.1; v5 §3.1)" connectTests,
      testGroup "CONNACK (v3 §3.2; v5 §3.2)" connackTests,
      testGroup "PUBLISH (v3 §3.3; v5 §3.3)" publishTests,
      testGroup "PUBACK, PUBREC, PUBREL, PUBCOMP (v3 §3.4-3.7; v5 §3.4-3.7)" ackTests,
      testGroup "SUBSCRIBE and SUBACK (v3 §3.8-3.9; v5 §3.8-3.9)" subscribeTests,
      testGroup "UNSUBSCRIBE and UNSUBACK (v3 §3.10-3.11; v5 §3.10-3.11)" unsubscribeTests,
      testGroup "PINGREQ, PINGRESP, DISCONNECT, AUTH (v3 §3.12-3.14; v5 §3.12-3.15)" miscTests
    ]

connectTests :: [TestTree]
connectTests =
  concat
    [ both "v3.1.1 minimal" MQTT311
        ([0x10, 0x0E, 0x00, 0x04] ++ str "MQTT" ++ [0x04, 0x02, 0x00, 0x3C, 0x00, 0x02] ++ str "ab")
        (ConnectPacket (Connect MQTT311 True (KeepAlive 60) (ClientId "ab") Nothing Nothing Nothing noProps)),
      both "v5 minimal" MQTT50
        ([0x10, 0x0F, 0x00, 0x04] ++ str "MQTT" ++ [0x05, 0x02, 0x00, 0x3C, 0x00, 0x00, 0x02] ++ str "ab")
        (ConnectPacket (Connect MQTT50 True (KeepAlive 60) (ClientId "ab") Nothing Nothing Nothing noProps)),
      -- flags 0xEE: user, password, will retain, will QoS 1, will, clean
      both "v3.1.1 will, user name, password" MQTT311
        ( [0x10, 0x19, 0x00, 0x04] ++ str "MQTT"
            ++ [0x04, 0xEE, 0x00, 0x0A, 0x00, 0x01] ++ str "c"
            ++ [0x00, 0x01] ++ str "t" ++ [0x00, 0x01] ++ str "p"
            ++ [0x00, 0x01] ++ str "u" ++ [0x00, 0x01] ++ str "w"
        )
        (ConnectPacket (Connect MQTT311 True (KeepAlive 10) (ClientId "c") (Just (msg "t" "p" AtLeastOnce True)) (Just "u") (Just "w") noProps)),
      both "v5 will, user name, password" MQTT50
        ( [0x10, 0x1B, 0x00, 0x04] ++ str "MQTT"
            ++ [0x05, 0xEE, 0x00, 0x0A, 0x00, 0x00, 0x01] ++ str "c"
            ++ [0x00, 0x00, 0x01] ++ str "t" ++ [0x00, 0x01] ++ str "p"
            ++ [0x00, 0x01] ++ str "u" ++ [0x00, 0x01] ++ str "w"
        )
        (ConnectPacket (Connect MQTT50 True (KeepAlive 10) (ClientId "c") (Just (msg "t" "p" AtLeastOnce True)) (Just "u") (Just "w") noProps)),
      -- v5 §3.1.2.11 and §3.1.3.2. Remaining Length 57 = 10 (protocol name,
      -- level, flags, keep alive) + 19 (properties) + 3 (client id) + 13 (Will
      -- Properties) + 12 (Will Topic, Will Payload, user name, password).
      -- Properties are written in identifier order, 18 bytes: Session Expiry
      -- Interval 0x11 = 60, Request Response Information 0x19 = 1, Receive
      -- Maximum 0x21 = 20, Topic Alias Maximum 0x22 = 5, Maximum Packet Size
      -- 0x27 = 1024. Will Properties, 12 bytes: Payload Format Indicator 0x01
      -- = 1, Message Expiry Interval 0x02 = 30, Will Delay Interval 0x18 = 5.
      both "v5 will and properties" MQTT50
        ( [0x10, 0x39, 0x00, 0x04] ++ str "MQTT"
            ++ [0x05, 0xEE, 0x00, 0x0A]
            ++ [0x12, 0x11, 0x00, 0x00, 0x00, 0x3C, 0x19, 0x01, 0x21, 0x00, 0x14, 0x22, 0x00, 0x05, 0x27, 0x00, 0x00, 0x04, 0x00]
            ++ [0x00, 0x01] ++ str "c"
            ++ [0x0C, 0x01, 0x01, 0x02, 0x00, 0x00, 0x00, 0x1E, 0x18, 0x00, 0x00, 0x00, 0x05]
            ++ [0x00, 0x01] ++ str "t" ++ [0x00, 0x01] ++ str "p"
            ++ [0x00, 0x01] ++ str "u" ++ [0x00, 0x01] ++ str "w"
        )
        ( ConnectPacket
            ( Connect MQTT50 True (KeepAlive 10) (ClientId "c")
                (Just (msgWith "t" "p" AtLeastOnce True willProps))
                (Just "u") (Just "w") connectProps
            )
        )
    ]
  where
    connectProps =
      (noProps :: Connect.ConnectProperties)
        { Connect.propSessionExpiryInterval = SessionExpiryInterval 60,
          Connect.propRequestResponseInformation = True,
          Connect.propReceiveMaximum = ReceiveMaximum 20,
          Connect.propTopicAliasMaximum = 5,
          Connect.propMaximumPacketSize = PacketSize 1024
        }
    willProps =
      (noProps :: Connect.WillProperties)
        { Connect.propPayloadFormatIndicator = True,
          Connect.propMessageExpiryInterval = MessageExpiryInterval (Just 30),
          Connect.propWillDelayInterval = 5
        }

connackTests :: [TestTree]
connackTests =
  concat
    [ both "v3.1.1 session present, accepted" MQTT311 [0x20, 0x02, 0x01, 0x00]
        (ConnAckPacket (ConnAck True (ConnAckV311 ReturnAccepted) noProps)),
      both "v3.1.1 not authorized" MQTT311 [0x20, 0x02, 0x00, 0x05]
        (ConnAckPacket (ConnAck False (ConnAckV311 ReturnNotAuthorized) noProps)),
      both "v5 success" MQTT50 [0x20, 0x03, 0x00, 0x00, 0x00]
        (ConnAckPacket (ConnAck False (ConnAckV50 (ReasonCode 0)) noProps)),
      both "v5 not authorized 0x87" MQTT50 [0x20, 0x03, 0x00, 0x87, 0x00]
        (ConnAckPacket (ConnAck False (ConnAckV50 (ReasonCode 0x87)) noProps)),
      -- v5 §3.2.2.3. Remaining Length 30 = 1 (flags) + 1 (reason) + 1
      -- (Property Length) + 27 (properties). Properties in identifier order:
      -- Assigned Client Identifier 0x12 = "id" (5), Server Keep Alive 0x13 =
      -- 30 (3), Receive Maximum 0x21 = 10 (3), Topic Alias Maximum 0x22 = 8
      -- (3), Maximum QoS 0x24 = 1 (2), Retain Available 0x25 = 0 (2), Maximum
      -- Packet Size 0x27 = 65536 (5), Wildcard Subscription Available 0x28 = 0
      -- (2), Shared Subscription Available 0x2A = 0 (2). Subscription
      -- Identifier Available 1 is its default and is not written (v5
      -- §3.2.2.3.13).
      both "v5 session present, server limits" MQTT50
        ( [0x20, 0x1E, 0x01, 0x00, 0x1B]
            ++ [0x12, 0x00, 0x02] ++ str "id"
            ++ [0x13, 0x00, 0x1E, 0x21, 0x00, 0x0A, 0x22, 0x00, 0x08, 0x24, 0x01, 0x25, 0x00]
            ++ [0x27, 0x00, 0x01, 0x00, 0x00, 0x28, 0x00, 0x2A, 0x00]
        )
        (ConnAckPacket (ConnAck True (ConnAckV50 (ReasonCode 0)) connAckProps)),
      -- A Session Expiry Interval 0x11 = 0 (5) and a Server Keep Alive 0x13 =
      -- 0 (3) are written: an explicit 0 is not the absence of the property
      -- (v5 §3.2.2.3.2, §3.2.2.3.14). Remaining Length 11 = 1 + 1 + 1 + 8.
      both "v5 Session Expiry Interval 0, Server Keep Alive 0" MQTT50
        [0x20, 0x0B, 0x00, 0x00, 0x08, 0x11, 0x00, 0x00, 0x00, 0x00, 0x13, 0x00, 0x00]
        ( ConnAckPacket
            ( ConnAck False (ConnAckV50 (ReasonCode 0))
                (noProps :: ConnAck.ConnAckProperties)
                  { ConnAck.propSessionExpiryInterval = Just SessionEndsOnClose,
                    ConnAck.propServerKeepAlive = Just KeepAliveDisabled
                  }
            )
        ),
      -- A refusal with a Server Reference 0x1C = "s" (4) and Reason String
      -- 0x1F = "r" (4): reason 0x9D, Server moved (v5 §3.2.2.2, §3.2.2.3.9,
      -- §3.2.2.3.16). Remaining Length 11 = 1 + 1 + 1 + 8.
      both "v5 server moved, Server Reference" MQTT50
        ([0x20, 0x0B, 0x00, 0x9D, 0x08, 0x1C, 0x00, 0x01] ++ str "s" ++ [0x1F, 0x00, 0x01] ++ str "r")
        ( ConnAckPacket
            ( ConnAck False (ConnAckV50 (ReasonCode 0x9D))
                (noProps :: ConnAck.ConnAckProperties) {ConnAck.propServerReference = "s", ConnAck.propReasonString = "r"}
            )
        )
    ]
  where
    connAckProps =
      (noProps :: ConnAck.ConnAckProperties)
        { ConnAck.propAssignedClientIdentifier = "id",
          ConnAck.propServerKeepAlive = Just (KeepAlive 30),
          ConnAck.propReceiveMaximum = ReceiveMaximum 10,
          ConnAck.propTopicAliasMaximum = 8,
          ConnAck.propMaximumQoS = AtLeastOnce,
          ConnAck.propRetainAvailable = False,
          ConnAck.propMaximumPacketSize = PacketSize 65536,
          ConnAck.propWildcardSubscriptionAvailable = False,
          ConnAck.propSharedSubscriptionAvailable = False
        }

publishTests :: [TestTree]
publishTests =
  concat
    [ both "v3.1.1 QoS 0" MQTT311 ([0x30, 0x07, 0x00, 0x03] ++ str "a/b" ++ str "hi")
        (PublishPacket (Publish False Nothing (msg "a/b" "hi" AtMostOnce False))),
      -- first byte 0x3B: DUP, QoS 1, RETAIN
      both "v3.1.1 QoS 1, DUP, RETAIN" MQTT311 ([0x3B, 0x09, 0x00, 0x03] ++ str "a/b" ++ [0x00, 0x0A] ++ str "hi")
        (PublishPacket (Publish True (Just (pid 10)) (msg "a/b" "hi" AtLeastOnce True))),
      both "v5 QoS 0" MQTT50 ([0x30, 0x08, 0x00, 0x03] ++ str "a/b" ++ [0x00] ++ str "hi")
        (PublishPacket (Publish False Nothing (msg "a/b" "hi" AtMostOnce False))),
      both "v5 QoS 2" MQTT50 ([0x34, 0x0A, 0x00, 0x03] ++ str "a/b" ++ [0x01, 0x02, 0x00] ++ str "hi")
        (PublishPacket (Publish False (Just (pid 0x0102)) (msg "a/b" "hi" ExactlyOnce False))),
      both "empty payload" MQTT311 ([0x30, 0x05, 0x00, 0x03] ++ str "a/b")
        (PublishPacket (Publish False Nothing (msg "a/b" "" AtMostOnce False))),
      -- EF BB BF is U+FEFF and is kept, at the start of a string (v5
      -- [MQTT-1.5.4-3]): in the Topic Name, and in a User Property name and
      -- value (0x26; Property Length 14).
      both "v5 topic starting with EF BB BF keeps U+FEFF [MQTT-1.5.4-3]" MQTT50
        ([0x30, 0x09, 0x00, 0x04, 0xEF, 0xBB, 0xBF] ++ str "a" ++ [0x00] ++ str "hi")
        (PublishPacket (Publish False Nothing (msg "\65279a" "hi" AtMostOnce False))),
      both "v5 User Property starting with EF BB BF keeps U+FEFF [MQTT-1.5.4-3]" MQTT50
        ( [0x30, 0x12, 0x00, 0x01] ++ str "a" ++ [0x0E, 0x26, 0x00, 0x04, 0xEF, 0xBB, 0xBF] ++ str "k"
            ++ [0x00, 0x05, 0xEF, 0xBB, 0xBF] ++ str "vv"
        )
        ( PublishPacket
            ( Publish False Nothing
                (msgWith "a" "" AtMostOnce False (noProps :: Publish.PublishProperties) {Publish.propUserProperties = [("\65279k", "\65279vv")]})
            )
        ),
      -- Response Topic and Content Type are UTF-8 Encoded Strings (v5
      -- [MQTT-3.3.2-13], [MQTT-3.3.2-19]); non-ASCII text comes back
      -- unchanged.
      [ eq "v5 non-ASCII Response Topic and Content Type round-trip [MQTT-3.3.2-13] [MQTT-3.3.2-19]"
          (decodePacket MQTT50 <$> encodePacket MQTT50 utf8Props)
          (Right (Decoded utf8Props mempty))
      ]
    ]
  where
    utf8Props =
      PublishPacket
        ( Publish False (Just (pid 3))
            ( msgWith "a/b" "hi" AtLeastOnce False
                ( (noProps :: Publish.PublishProperties)
                    { Publish.propResponseTopic = Just "r\233ponse/\26085\26412/\128512",
                      Publish.propContentType = Just "text/plain; charset=\252tf-8 \8364"
                    }
                )
            )
        )

ackTests :: [TestTree]
ackTests =
  concat
    [ both "v3.1.1 PUBACK" MQTT311 [0x40, 0x02, 0x00, 0x0A] (PubAckPacket (SomeAck (pid 10) (ReasonCode 0) noProps)),
      both "v3.1.1 PUBREC" MQTT311 [0x50, 0x02, 0x00, 0x01] (PubRecPacket (SomeAck (pid 1) (ReasonCode 0) noProps)),
      -- PUBREL fixed flags 0010 (v3 [MQTT-3.6.1-1]; v5 [MQTT-3.6.1-1])
      both "v3.1.1 PUBREL" MQTT311 [0x62, 0x02, 0x00, 0x01] (PubRelPacket (SomeAck (pid 1) (ReasonCode 0) noProps)),
      both "v3.1.1 PUBCOMP" MQTT311 [0x70, 0x02, 0x00, 0x01] (PubCompPacket (SomeAck (pid 1) (ReasonCode 0) noProps)),
      both "v5 PUBACK full form" MQTT50 [0x40, 0x04, 0x00, 0x0A, 0x00, 0x00] (PubAckPacket (SomeAck (pid 10) (ReasonCode 0) noProps)),
      both "v5 PUBREC with reason 0x10" MQTT50 [0x50, 0x04, 0x00, 0x01, 0x10, 0x00] (PubRecPacket (SomeAck (pid 1) (ReasonCode 0x10) noProps)),
      both "v5 PUBREL with reason 0x92" MQTT50 [0x62, 0x04, 0x00, 0x01, 0x92, 0x00] (PubRelPacket (SomeAck (pid 1) (ReasonCode 0x92) noProps)),
      both "v5 PUBCOMP full form" MQTT50 [0x70, 0x04, 0x00, 0x01, 0x00, 0x00] (PubCompPacket (SomeAck (pid 1) (ReasonCode 0) noProps)),
      -- Short forms (v5 §3.4.2.1; implementation-plan §8): parse, never emit.
      [ decodeOnly "v5 PUBACK short form, Remaining Length 2" MQTT50 [0x40, 0x02, 0x00, 0x0A] (PubAckPacket (SomeAck (pid 10) (ReasonCode 0) noProps)),
        decodeOnly "v5 PUBACK short form, Remaining Length 3" MQTT50 [0x40, 0x03, 0x00, 0x0A, 0x10] (PubAckPacket (SomeAck (pid 10) (ReasonCode 0x10) noProps)),
        decodeOnly "v5 PUBREL short form, Remaining Length 2" MQTT50 [0x62, 0x02, 0x00, 0x01] (PubRelPacket (SomeAck (pid 1) (ReasonCode 0) noProps)),
        decodeOnly "v5 PUBREC short form, Remaining Length 3" MQTT50 [0x50, 0x03, 0x00, 0x01, 0x80] (PubRecPacket (SomeAck (pid 1) (ReasonCode 0x80) noProps)),
        decodeOnly "v5 PUBCOMP short form, Remaining Length 2" MQTT50 [0x70, 0x02, 0x00, 0x01] (PubCompPacket (SomeAck (pid 1) (ReasonCode 0) noProps))
      ]
    ]

subscribeTests :: [TestTree]
subscribeTests =
  concat
    [ both "v3.1.1 SUBSCRIBE" MQTT311 ([0x82, 0x08, 0x00, 0x0A, 0x00, 0x03] ++ str "a/b" ++ [0x01])
        (SubscribePacket (Subscribe (pid 10) noProps (sub (plain "a/b") AtLeastOnce :| []))),
      both "v5 SUBSCRIBE" MQTT50 ([0x82, 0x09, 0x00, 0x0A, 0x00, 0x00, 0x03] ++ str "a/b" ++ [0x01])
        (SubscribePacket (Subscribe (pid 10) noProps (sub (plain "a/b") AtLeastOnce :| []))),
      -- options 0x2E: Retain Handling 2, Retain As Published, No Local, QoS 2 (v5 §3.8.3.1)
      both "v5 SUBSCRIBE all options" MQTT50 ([0x82, 0x09, 0x00, 0x0A, 0x00, 0x00, 0x03] ++ str "a/b" ++ [0x2E])
        ( SubscribePacket
            ( Subscribe (pid 10) noProps
                (Subscription (plain "a/b") (SubscribeOptions ExactlyOnce True True DoNotSendRetained) :| [])
            )
        ),
      -- options 0x04: No Local alone, QoS 0 (v5 §3.8.3.1)
      both "v5 SUBSCRIBE No Local" MQTT50 ([0x82, 0x09, 0x00, 0x0A, 0x00, 0x00, 0x03] ++ str "a/b" ++ [0x04])
        ( SubscribePacket
            ( Subscribe (pid 10) noProps
                (Subscription (plain "a/b") (SubscribeOptions AtMostOnce True False SendRetainedOnSubscribe) :| [])
            )
        ),
      -- options 0x19: Retain Handling 1, Retain As Published, QoS 1 (v5 §3.8.3.1)
      both "v5 SUBSCRIBE Retain As Published, Retain Handling 1" MQTT50 ([0x82, 0x09, 0x00, 0x0A, 0x00, 0x00, 0x03] ++ str "a/b" ++ [0x19])
        ( SubscribePacket
            ( Subscribe (pid 10) noProps
                (Subscription (plain "a/b") (SubscribeOptions AtLeastOnce False True SendRetainedIfNew) :| [])
            )
        ),
      -- Subscription Identifier 0x0B = 268,435,455, Variable Byte Integer
      -- FF FF FF 7F (v5 §3.8.2.1.2, §1.5.5)
      both "v5 SUBSCRIBE Subscription Identifier" MQTT50
        ([0x82, 0x0E, 0x00, 0x0A, 0x05, 0x0B, 0xFF, 0xFF, 0xFF, 0x7F, 0x00, 0x03] ++ str "a/b" ++ [0x00])
        ( SubscribePacket
            (Subscribe (pid 10) (noProps :: Subscribe.SubscribeProperties) {Subscribe.propSubscriptionIdentifier = integralToSubscriptionIdentifier (268435455 :: Int)} (sub (plain "a/b") AtMostOnce :| []))
        ),
      both "v5 SUBSCRIBE shared filter" MQTT50 ([0x82, 0x10, 0x00, 0x0A, 0x00, 0x00, 0x0A] ++ str "$share/g/a" ++ [0x00])
        ( SubscribePacket
            (Subscribe (pid 10) noProps (sub (SharedSubscription (SharedFilter "g" (TopicFilter "a"))) AtMostOnce :| []))
        ),
      both "v3.1.1 SUBSCRIBE two filters" MQTT311 ([0x82, 0x0A, 0x00, 0x01, 0x00, 0x01] ++ str "a" ++ [0x00, 0x00, 0x01] ++ str "#" ++ [0x02])
        (SubscribePacket (Subscribe (pid 1) noProps (sub (plain "a") AtMostOnce :| [sub (plain "#") ExactlyOnce]))),
      both "v3.1.1 SUBACK" MQTT311 [0x90, 0x04, 0x00, 0x0A, 0x01, 0x80]
        (SubAckPacket (SomeAck (pid 10) (ReasonCode 1 :| [ReasonCode 0x80]) noProps)),
      both "v5 SUBACK" MQTT50 [0x90, 0x04, 0x00, 0x0A, 0x00, 0x02]
        (SubAckPacket (SomeAck (pid 10) (ReasonCode 2 :| []) noProps))
    ]

unsubscribeTests :: [TestTree]
unsubscribeTests =
  concat
    [ both "v3.1.1 UNSUBSCRIBE" MQTT311 ([0xA2, 0x07, 0x00, 0x0B, 0x00, 0x03] ++ str "a/b")
        (UnsubscribePacket (Unsubscribe (pid 11) noProps (plain "a/b" :| []))),
      both "v5 UNSUBSCRIBE" MQTT50 ([0xA2, 0x08, 0x00, 0x0B, 0x00, 0x00, 0x03] ++ str "a/b")
        (UnsubscribePacket (Unsubscribe (pid 11) noProps (plain "a/b" :| []))),
      both "v3.1.1 UNSUBACK" MQTT311 [0xB0, 0x02, 0x00, 0x0B]
        (UnsubAckPacket (SomeAck (pid 11) (ReasonCode 0 :| []) noProps)),
      both "v5 UNSUBACK" MQTT50 [0xB0, 0x04, 0x00, 0x0B, 0x00, 0x00]
        (UnsubAckPacket (SomeAck (pid 11) (ReasonCode 0 :| []) noProps)),
      both "v5 UNSUBACK no subscription existed" MQTT50 [0xB0, 0x05, 0x00, 0x0B, 0x00, 0x00, 0x11]
        (UnsubAckPacket (SomeAck (pid 11) (ReasonCode 0 :| [ReasonCode 0x11]) noProps))
    ]

miscTests :: [TestTree]
miscTests =
  concat
    [ both "v3.1.1 PINGREQ" MQTT311 [0xC0, 0x00] PingReqPacket,
      both "v5 PINGREQ" MQTT50 [0xC0, 0x00] PingReqPacket,
      both "v3.1.1 PINGRESP" MQTT311 [0xD0, 0x00] PingRespPacket,
      both "v5 PINGRESP" MQTT50 [0xD0, 0x00] PingRespPacket,
      both "v3.1.1 DISCONNECT" MQTT311 [0xE0, 0x00] (DisconnectPacket (Disconnect (ReasonCode 0) noProps)),
      both "v5 DISCONNECT full form" MQTT50 [0xE0, 0x02, 0x00, 0x00] (DisconnectPacket (Disconnect (ReasonCode 0) noProps)),
      both "v5 DISCONNECT with reason 0x04" MQTT50 [0xE0, 0x02, 0x04, 0x00] (DisconnectPacket (Disconnect (ReasonCode 4) noProps)),
      -- A Session Expiry Interval 0x11 = 0 (5) is written: it ends the session,
      -- where no property leaves the CONNECT's interval (v5 §3.14.2.2.2).
      both "v5 DISCONNECT with Session Expiry Interval 0" MQTT50
        [0xE0, 0x07, 0x00, 0x05, 0x11, 0x00, 0x00, 0x00, 0x00]
        ( DisconnectPacket
            ( Disconnect (ReasonCode 0)
                (noProps :: Disconnect.DisconnectProperties) {Disconnect.propSessionExpiryInterval = Just SessionEndsOnClose}
            )
        ),
      [ decodeOnly "v5 DISCONNECT short form, Remaining Length 0" MQTT50 [0xE0, 0x00] (DisconnectPacket (Disconnect (ReasonCode 0) noProps)),
        decodeOnly "v5 DISCONNECT short form, Remaining Length 1" MQTT50 [0xE0, 0x01, 0x8E] (DisconnectPacket (Disconnect (ReasonCode 0x8E) noProps)),
        decodeOnly "v5 AUTH short form, Remaining Length 0" MQTT50 [0xF0, 0x00] (AuthPacket (Auth (ReasonCode 0) noProps))
      ],
      both "v5 AUTH continue authentication" MQTT50 [0xF0, 0x02, 0x18, 0x00] (AuthPacket (Auth (ReasonCode 0x18) noProps))
    ]
