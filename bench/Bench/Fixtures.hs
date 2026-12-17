{-# LANGUAGE OverloadedStrings #-}

-- | The fixtures the benchmarks share: packets of every type for both
-- protocol versions, PUBLISH packets that scale, and an engine connected at
-- time 0.
module Bench.Fixtures
  ( -- * Fixtures
    fixture,
    expect,
    versions,
    versionName,
    -- * Messages
    message,
    named,
    richProperties,
    -- * Packets
    packets,
    publishWith,
    publishOf,
    publishWithUserProps,
    encoded,
    -- * Engine
    benchConfig,
    fresh,
    connectFor,
    connAckFor,
    connected,
    connectedBy,
    ackOf,
    stepAll,
  )
where

import Control.DeepSeq (NFData)
import Control.Monad (guard)
import Criterion.Main (Benchmark, Benchmarkable, bench, env)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Default (def)
import Data.List (mapAccumL)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NonEmpty
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16, Word64)
import Nanotime (MonoTime (..), timeDeltaFromNanos)

import Network.MQTT.Codec (encodePacket)
import Network.MQTT.Core (ClientId (..), PacketId (..), ProtocolVersion (..),
                          QoS (..))
import Network.MQTT.Engine (Engine (..), defaultEngine, step)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Output (Output)
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckResult (..),
                                    ConnectReturnCode (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties (..),
                                    PublishTopic (..), defaultPublishProperties)
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..))
import Network.MQTT.Property (Authentication (..), KeepAlive (..),
                              MessageExpiryInterval (..),
                              SessionExpiryInterval (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (RetainHandling (..), SubscribeOptions (..),
                                  Subscription (..), SubscriptionFilter (..),
                                  mkTopicFilter)
import Network.MQTT.Topic (Topic)

-- Fixtures --------------------------------------------------------------------

-- | A benchmark of this value, which is built and forced before it is
-- measured. The name does not depend on the value, so @--list@ never builds
-- it.
fixture :: NFData a => String -> a -> (a -> Benchmarkable) -> Benchmark
fixture name value run = env (pure value) (bench name . run)

-- | The value, or an error naming the fixture that is not valid.
expect :: Show e => String -> Either e a -> a
expect name = either (\e -> error (name <> ": " <> show e)) id

versions :: [ProtocolVersion]
versions = [MQTT311, MQTT50]

versionName :: ProtocolVersion -> String
versionName MQTT311 = "v3"
versionName MQTT50  = "v5"

-- Messages --------------------------------------------------------------------

-- | A message on @sensors/kitchen/temperature@ at this QoS, with no
-- properties.
message :: QoS -> Payload -> Message Topic PublishProperties
message qos payload =
  Message
    { messageTopic = "sensors/kitchen/temperature",
      messagePayload = payload,
      messageQoS = qos,
      messageRetain = False,
      messageProperties = defaultPublishProperties
    }

named :: Message Topic p -> Message PublishTopic p
named m = m {messageTopic = Named (messageTopic m)}

-- | A Message Expiry Interval, a Content Type and two User Properties.
richProperties :: PublishProperties
richProperties =
  defaultPublishProperties
    { propMessageExpiryInterval = MessageExpiryInterval 60,
      propContentType = Just "application/json",
      propUserProperties = [("unit", "celsius"), ("sensor", "kitchen-1")]
    }

-- Packets ---------------------------------------------------------------------

-- | A packet of every type the version has, each with its name.
packets :: ProtocolVersion -> [(String, Packet)]
packets version =
  [ ("CONNECT", ConnectPacket (connectFor version)),
    ("CONNECT full", ConnectPacket (fullConnect version)),
    ("CONNACK", ConnAckPacket (connAckFor version)),
    ("PUBLISH qos0", publishWith (message AtMostOnce "21.5")),
    ("PUBLISH qos1", publishWith (message AtLeastOnce "21.5")),
    ("PUBLISH qos2", publishWith (message ExactlyOnce "21.5")),
    ("PUBACK", PubAckPacket (ackOf 1)),
    ("PUBREC", PubRecPacket (ackOf 1)),
    ("PUBREL", PubRelPacket (ackOf 1)),
    ("PUBCOMP", PubCompPacket (ackOf 1)),
    ("SUBSCRIBE 1", SubscribePacket (subscribeOf 1)),
    ("SUBSCRIBE 10", SubscribePacket (subscribeOf 10)),
    ("SUBACK", SubAckPacket (ackOf 1) {ackReason = ReasonCode 1 :| []}),
    ("UNSUBSCRIBE", UnsubscribePacket (Unsubscribe (PacketId 1) def (filterOf 0 :| []))),
    ("UNSUBACK", UnsubAckPacket (ackOf 1) {ackReason = ReasonCode 0 :| []}),
    ("PINGREQ", PingReqPacket),
    ("PINGRESP", PingRespPacket),
    ("DISCONNECT", DisconnectPacket (Disconnect (ReasonCode 0) def))
  ]
    <> case version of
      MQTT311 -> []
      MQTT50 ->
        [ ("PUBLISH qos1 props", publishWith (message AtLeastOnce "21.5") {messageProperties = richProperties}),
          ("AUTH", AuthPacket (Auth (ReasonCode 0x18) def {Auth.propAuthentication = authentication}))
        ]
  where
    authentication :: Authentication
    authentication = Authentication {propAuthenticationData = "challenge", propAuthenticationMethod = "SCRAM-SHA-256"}

-- | 'connectFor' with a Will, a user name and a password, and on 5.0 a
-- Session Expiry Interval.
fullConnect :: ProtocolVersion -> Connect
fullConnect version =
  (connectFor version)
    { connectKeepAlive = KeepAlive 60,
      connectWill = Just (message AtLeastOnce "offline") {messageTopic = "sensors/kitchen/status", messageProperties = def},
      connectUserName = Just "bench",
      connectPassword = Just "secret",
      connectProperties = case version of
        MQTT311 -> def
        MQTT50 -> def {Connect.propSessionExpiryInterval = SessionExpiryInterval 600}
    }

subscribeOf :: Int -> Subscribe
subscribeOf n =
  Subscribe
    { subscribePacketId = PacketId 1,
      subscribeProperties = def,
      subscribeSubscriptions = NonEmpty.fromList [Subscription (filterOf i) options | i <- [0 .. n - 1]]
    }
  where
    options :: SubscribeOptions
    options = SubscribeOptions AtLeastOnce False False SendRetainedOnSubscribe

-- | @sensors/{i}/+@.
filterOf :: Int -> SubscriptionFilter
filterOf i = PlainFilter (expect "filter" (mkTopicFilter ("sensors/" <> Text.pack (show i) <> "/+")))

-- | A PUBLISH of this message, with packet identifier 1 unless it is QoS 0.
publishWith :: Message Topic PublishProperties -> Packet
publishWith m =
  PublishPacket
    Publish
      { publishDup = False,
        publishPacketId = PacketId 1 <$ guard (messageQoS m /= AtMostOnce),
        publishMessage = named m
      }

-- | A QoS 1 PUBLISH with a payload of this many bytes.
publishOf :: Int -> Packet
publishOf size = publishWith (message AtLeastOnce (Payload (ByteString.replicate size 0x61)))

-- | A QoS 1 PUBLISH with this many user properties.
publishWithUserProps :: Int -> Packet
publishWithUserProps n =
  publishWith (message AtLeastOnce "21.5") {messageProperties = defaultPublishProperties {propUserProperties = userProperties}}
  where
    userProperties :: [(Text, Text)]
    userProperties = [("key-" <> Text.pack (show i), "value") | i <- [1 .. n]]

-- | The bytes of the packet, which must encode.
encoded :: ProtocolVersion -> Packet -> ByteString
encoded version = expect "encodePacket" . encodePacket version

-- Engine ----------------------------------------------------------------------

-- | The configuration the engine benchmarks run with: a ping timeout of
-- three seconds and a ping lead of 250 ms.
benchConfig :: Config
benchConfig =
  Config
    { configPingTimeout = timeDeltaFromNanos (3_000_000_000 :: Word64),
      configPingLead = timeDeltaFromNanos (250_000_000 :: Word64),
      configCheckPayloadFormat = False
    }

-- | A new engine for the version.
fresh :: ProtocolVersion -> Engine
fresh version = defaultEngine {engineVersion = version}

-- | A clean CONNECT with Keep Alive 0, ClientId @c@ and no properties.
connectFor :: ProtocolVersion -> Connect
connectFor version =
  Connect
    { connectVersion = version,
      connectCleanStart = True,
      connectKeepAlive = KeepAliveDisabled,
      connectClientId = ClientId "c",
      connectWill = Nothing,
      connectUserName = Nothing,
      connectPassword = Nothing,
      connectProperties = def
    }

-- | A CONNACK that accepts, with Session Present 0 and no properties.
connAckFor :: ProtocolVersion -> ConnAck
connAckFor version =
  ConnAck
    { connAckSessionPresent = False,
      connAckResult = case version of
        MQTT311 -> ConnAckV311 ReturnAccepted
        MQTT50  -> ConnAckV50 (ReasonCode 0x00),
      connAckProperties = def
    }

-- | A fresh engine connected by 'connectFor' and 'connAckFor' at time 0.
connected :: ProtocolVersion -> Engine
connected version = connectedBy version (connAckFor version)

-- | A fresh engine after 'connectFor' and this CONNACK at time 0.
connectedBy :: ProtocolVersion -> ConnAck -> Engine
connectedBy version connAck =
  fst (stepAll (fresh version) [Command (CmdConnect (RequestId 0) (connectFor version)), Received (ConnAckPacket connAck)])

-- | An acknowledgement of this packet identifier with reason 0x00 and no
-- properties.
ackOf :: Word16 -> SomeAck ReasonCode
ackOf p = SomeAck {ackPacketId = PacketId p, ackReason = ReasonCode 0, ackProperties = def}

-- | The inputs, in order, at time 0, and the outputs of every step.
stepAll :: Engine -> [Input] -> (Engine, [Output])
stepAll engine = fmap concat . mapAccumL stepped engine
  where
    stepped :: Engine -> Input -> (Engine, [Output])
    stepped before input = step benchConfig (MonoTime 0) input before
