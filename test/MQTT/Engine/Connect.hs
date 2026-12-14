{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Engine.Connect". The handshake is checked first:
-- every other engine test assumes it.
module MQTT.Engine.Connect
  ( tests,
    -- * Properties
    prop_handshake,
    prop_negotiation,
    prop_connAckDecision,
    prop_connectWhileLive,
  )
where

import Control.DeepSeq (NFData)
import Control.Monad (when)
import Data.Data (Data)
import Data.Default (def)
import Data.Maybe (fromMaybe, isJust)
import Data.Text (Text)
import Data.Word (Word8)
import GHC.Generics (Generic)
import Hedgehog (Gen, Property, annotate, cover, failure, forAll, property,
                 withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Language.Haskell.TH.Syntax (Lift)
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Core (ProtocolVersion (..), QoS (..))
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Engine (ConnState (..), Engine (..), Negotiated (..),
                            quotaLeft)
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckResult (..),
                                    ConnectReturnCode (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Property (Authentication (..), PacketSize (..),
                              ReceiveMaximum (..), TopicAliasMaximum (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Test.Engine (Trace (..), at, closed, completed, connectedBy,
                    disconnectsThenCloses, failsLocally, finalEngine, fresh,
                    opening, renderTraces, run, runFrom, sendsNothing)
import Test.Gen.Core (enumerated, genVersion)
import Test.Gen.Engine (genHandshake)
import Test.Gen.Packet (genConnect)
import Test.Gen.Property (genConnAckProperties, genReturnCode)
import Test.Tree (prop, requires, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Connect"
    ( prop "handshake" prop_handshake
        : map
          (requires ["MQTT.Engine.Connect.handshake"])
          [ prop "negotiation" prop_negotiation,
            prop "connAckDecision" prop_connAckDecision,
            prop "connectWhileLive" prop_connectWhileLive
          ]
    )

--------------------------------------------------------------------------------

-- | A CONNECT is sent as given and leaves the engine waiting; a CONNACK that
-- accepts it, with Session Present 0, the CONNECT's Authentication Method and
-- any limits, completes the request and opens the connection.
prop_handshake :: Property
prop_handshake = withTests 1000 $ property do
  spec "MQTT-3.1.0-1, MQTT-3.2.2-5, MQTT-4.12.0-5"
  version <- forAll genVersion
  (connect, connAck) <- forAll (genHandshake version)
  let method = propAuthenticationMethod (Connect.propAuthentication (connectProperties connect))
      traces = run version (opening connect connAck)
  cover 30 "MQTT 3.1.1" (version == MQTT311)
  cover 10 "MQTT 5.0 with an Authentication Method" (version == MQTT50 && method /= mempty)
  annotate (renderTraces traces)
  case traces of
    [start, answer] -> do
      traceInput start === Command (CmdConnect (RequestId 0) connect)
      traceOutputs start === [Send (ConnectPacket connect)]
      engineConnState (traceEngine start) === Connecting
      traceOutputs answer === [Complete (RequestId 0) (ConnectResult connAck)]
      engineConnState (traceEngine answer) === Connected
    _ -> failure

-- | Our limits are those of the CONNECT, the server's those of the CONNACK,
-- and a Server Keep Alive replaces ours. With no properties, every limit has
-- the value the specification gives an absent property.
prop_negotiation :: Property
prop_negotiation = withTests 1000 $ property do
  spec "MQTT-3.1.2-21, MQTT-3.2.2-21, MQTT-3.2.2-22, v5 §3.1.2.11, v5 §3.2.2.3"
  version <- forAll genVersion
  bare <- forAll Gen.bool
  (connect, connAck) <- forAll (stripped bare <$> genHandshake version)
  let engine = connectedBy connect connAck
      ours = connectProperties connect
      theirs = connAckProperties connAck
      negotiated = engineNegotiated engine
  cover 30 "MQTT 3.1.1" (version == MQTT311)
  cover 10 "MQTT 5.0 with properties" (version == MQTT50 && not bare)
  cover 10 "MQTT 5.0 without properties" (version == MQTT50 && bare)
  cover 10 "Server Keep Alive" (isJust (ConnAck.propServerKeepAlive theirs))
  engineConnState engine === Connected
  negotiated
    === Negotiated
      { negotiatedKeepAlive = fromMaybe (connectKeepAlive connect) (ConnAck.propServerKeepAlive theirs),
        negotiatedSendMaxPacket = ConnAck.propMaximumPacketSize theirs,
        negotiatedReceiveMaxPacket = Connect.propMaximumPacketSize ours,
        negotiatedSendAliasMax = getTopicAliasMaximum (ConnAck.propTopicAliasMaximum theirs),
        negotiatedReceiveAliasMax = getTopicAliasMaximum (Connect.propTopicAliasMaximum ours),
        negotiatedMaxQoS = ConnAck.propMaximumQoS theirs,
        negotiatedRetainAvailable = ConnAck.propRetainAvailable theirs,
        negotiatedWildcardAvailable = ConnAck.propWildcardSubscriptionAvailable theirs,
        negotiatedSharedAvailable = ConnAck.propSharedSubscriptionAvailable theirs,
        negotiatedSubIdAvailable = ConnAck.propSubscriptionIdentifierAvailable theirs,
        negotiatedAuthMethod = propAuthenticationMethod (Connect.propAuthentication ours),
        negotiatedReceiveQuota = Connect.propReceiveMaximum ours,
        negotiatedServerReceiveMax = ConnAck.propReceiveMaximum theirs,
        negotiatedProblemInfoOff = not (Connect.propRequestProblemInformation ours),
        negotiatedConnectExpiry = Connect.propSessionExpiryInterval ours
      }
  quotaLeft engine === getReceiveMaximum (ConnAck.propReceiveMaximum theirs)
  when (bare || version == MQTT311) do
    quotaLeft engine === 65535
    negotiatedReceiveQuota negotiated === ReceiveMaximum 65535
    negotiatedSendMaxPacket negotiated === PacketSizeUnspecified
    negotiatedReceiveMaxPacket negotiated === PacketSizeUnspecified
    negotiatedSendAliasMax negotiated === 0
    negotiatedReceiveAliasMax negotiated === 0
    negotiatedMaxQoS negotiated === ExactlyOnce
    negotiatedRetainAvailable negotiated === True
    negotiatedWildcardAvailable negotiated === True
    negotiatedSharedAvailable negotiated === True
    negotiatedSubIdAvailable negotiated === True
    negotiatedAuthMethod negotiated === ""
  where
    stripped :: Bool -> (Connect, ConnAck) -> (Connect, ConnAck)
    stripped False handshake = handshake
    stripped True (connect, connAck) = (connect {connectProperties = def}, connAck {connAckProperties = def})

-- | How a generated CONNACK treats the CONNECT's Authentication Method.
data Echo
  = Echoed
  | OtherMethod
  | NoMethod
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | How the engine must take a CONNACK.
data Verdict
  = Accepted
  | Refused
  | ConnAckError
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | A CONNACK on a fresh engine, judged in order: a 5.0 reason code from
-- 0x01 to 0x7F is a Protocol Error; any other refusal closes with the
-- CONNACK, nothing sent; an accepting one without the CONNECT's
-- Authentication Method, or with Session Present 1 when the client holds no
-- session, is a Protocol Error, answered with DISCONNECT 0x82 on 5.0.
prop_connAckDecision :: Property
prop_connAckDecision = withTests 1000 $ property do
  spec "MQTT-3.2.2-4, MQTT-3.2.2-7, MQTT-3.2.2-8, MQTT-4.12.0-5, MQTT-4.12.0-6, v5 §4.11, v5 §4.13.1"
  version <- forAll genVersion
  connect <- forAll (genConnect version)
  result <- forAll (genResult version)
  present <- forAll Gen.bool
  echo <- forAll (if version == MQTT50 then enumerated else pure Echoed)
  limits <- forAll (if version == MQTT50 then genConnAckProperties else pure def)
  let method = propAuthenticationMethod (Connect.propAuthentication (connectProperties connect))
      connAck =
        ConnAck
          { connAckSessionPresent = present,
            connAckResult = result,
            connAckProperties = limits {ConnAck.propAuthentication = (ConnAck.propAuthentication limits) {propAuthenticationMethod = echoed echo method}}
          }
      traces = run version (opening connect connAck)
      wrongMethod = propAuthenticationMethod (ConnAck.propAuthentication (connAckProperties connAck)) /= method
      verdict
        | reserved result = ConnAckError
        | not (accepting result) = Refused
        | wrongMethod = ConnAckError
        | present = ConnAckError
        | otherwise = Accepted
      cause
        | reserved result = ConnAckReasonCodeInvalid
        | wrongMethod = ConnAckAuthMethodMismatch
        | otherwise = SessionPresentWithoutSession
  cover 10 "accepted" (verdict == Accepted)
  cover 10 "refused" (verdict == Refused)
  cover 3 "refused with another method" (verdict == Refused && wrongMethod)
  cover 3 "reason code 0x01 to 0x7F" (reserved result)
  cover 3 "accepted without the CONNECT's method" (accepting result && wrongMethod)
  cover 3 "Session Present 1 with no session state" (accepting result && not wrongMethod && present)
  annotate (renderTraces traces)
  case traces of
    [_, answer] -> do
      let outputs = traceOutputs answer
      case verdict of
        Accepted -> do
          outputs === [Complete (RequestId 0) (ConnectResult connAck)]
          engineConnState (traceEngine answer) === Connected
        Refused -> do
          outputs === [Complete (RequestId 0) (LocalFailure NotConnected), Close (ClosedRefused connAck)]
          engineConnState (traceEngine answer) === Idle
        ConnAckError -> do
          case version of
            MQTT50  -> disconnectsThenCloses ReasonProtocolError outputs
            MQTT311 -> sendsNothing outputs
          completed outputs === [(RequestId 0, LocalFailure NotConnected)]
          closed outputs === [ClosedProtocolError cause]
          engineConnState (traceEngine answer) === Idle
    _ -> failure
  where
    -- Mostly the one code that accepts, so every verdict is common.
    genResult :: ProtocolVersion -> Gen ConnAckResult
    genResult MQTT311 = ConnAckV311 <$> Gen.frequency [(1, pure ReturnAccepted), (1, genReturnCode)]
    genResult MQTT50 =
      ConnAckV50 . ReasonCode
        <$> Gen.frequency [(3, pure 0x00), (1, Gen.word8 (Range.constant 0x01 0x7F)), (2, Gen.word8 (Range.constant 0x80 0xFF))]

    echoed :: Echo -> Text -> Text
    echoed Echoed method      = method
    echoed OtherMethod method = method <> "x"
    echoed NoMethod _         = ""

    -- v5 Table 3-1: 0x00 is Success, and every other Connect Reason Code is
    -- 0x80 or above (v5 [MQTT-3.2.2-8]).
    reserved :: ConnAckResult -> Bool
    reserved (ConnAckV50 (ReasonCode rc)) = rc /= 0x00 && rc < (0x80 :: Word8)
    reserved (ConnAckV311 _)              = False

    accepting :: ConnAckResult -> Bool
    accepting (ConnAckV50 (ReasonCode rc)) = rc == 0x00
    accepting (ConnAckV311 rc)             = rc == ReturnAccepted

-- | A CONNECT while a connection is opening or open fails with
-- 'AlreadyConnected', sends nothing, and changes nothing.
prop_connectWhileLive :: Property
prop_connectWhileLive = withTests 1000 $ property do
  version <- forAll genVersion
  (connect, connAck) <- forAll (genHandshake version)
  open <- forAll Gen.bool
  again <- forAll (genConnect version)
  let before = finalEngine (fresh version) (run version (take (if open then 2 else 1) (opening connect connAck)))
      traces = runFrom before (at 0 [Command (CmdConnect (RequestId 9) again)])
  cover 30 "opening" (not open)
  cover 30 "open" open
  annotate (renderTraces traces)
  case traces of
    [t] -> failsLocally (RequestId 9) AlreadyConnected t
    _   -> failure
