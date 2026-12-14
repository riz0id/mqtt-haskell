{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Engine.Keepalive": when PINGREQ goes out and
-- when silence closes the connection.
module MQTT.Engine.Keepalive
  ( tests,
    -- * Properties
    prop_pingSchedule,
    prop_pingBeforeConnAck,
    prop_authReplyRestartsSilence,
    prop_pingFromConnectResumed,
    prop_pingSilentServer,
    prop_noPingBothWays,
    prop_pausedNoPingTimeout,
    prop_resumedPingResp,
  )
where

import Data.ByteString (ByteString)
import Data.Default (def)
import Data.List (sortOn)
import Data.Word (Word16, Word64)
import Hedgehog (Property, annotate, cover, diff, failure, forAll, property,
                 withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Nanotime (MonoTime (..))
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Core (ProtocolVersion (..), QoS (..))
import Network.MQTT.Engine (ConnState (..), Engine (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Property (Authentication (..), KeepAlive (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Test.Engine (Timed (..), Trace (..), accepting, at, closed, connectFor,
                    inbound, outbound, persistent, renderTraces, run, sent,
                    tickAt)
import Test.Gen.Core (genVersion)
import Test.Gen.Engine (genHandshake, withMethod)
import Test.Tree (example, prop, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Keepalive"
    [ prop "pingSchedule" prop_pingSchedule,
      example "pingBeforeConnAck" prop_pingBeforeConnAck,
      example "authReplyRestartsSilence" prop_authReplyRestartsSilence,
      example "pingFromConnectResumed" prop_pingFromConnectResumed,
      example "pingSilentServer" prop_pingSilentServer,
      example "noPingBothWays" prop_noPingBothWays,
      example "pausedNoPingTimeout" prop_pausedNoPingTimeout,
      example "resumedPingResp" prop_resumedPingResp
    ]

--------------------------------------------------------------------------------

-- | On a quiet connection, ticked at most the ping lead (250 ms) apart, the
-- first PINGREQ goes out within the Keep Alive of the CONNECT and no earlier
-- than one lead before it, whenever the CONNACK came; PINGREQs repeat at
-- most the Keep Alive apart while PINGRESP is owed; the ping timeout (3 s),
-- counted from the first unanswered PINGREQ, closes the connection with
-- nothing sent. A Keep Alive of 0 sends no PINGREQ and never closes.
prop_pingSchedule :: Property
prop_pingSchedule = withTests 1000 $ property do
  spec "MQTT-3.1.2-20, MQTT-3.1.2-23, v5 §3.1.2.10"
  version <- forAll genVersion
  seconds <- forAll (Gen.element [0, 1, 2, 3])
  (connect, connAck) <- forAll (quiet version seconds <$> genHandshake version)
  delay <- forAll (Gen.word64 (Range.linear 0 (fromIntegral seconds * 1000 + 1000)))
  spacing <- forAll (Gen.word64 (Range.linear 50 250))
  offset <- forAll (Gen.word64 (Range.linear 0 249))
  let keepAlive = fromIntegral seconds * 1000
      end = keepAlive + 3500
      ticks = [tickAt t | t <- [offset `mod` spacing, offset `mod` spacing + spacing .. end]]
      inputs = at 0 [Command (CmdConnect (RequestId 0) connect)] ++ sortOn timedAt (at delay [Received (ConnAckPacket connAck)] ++ ticks)
      traces = run version inputs
      pings = [millis t | t <- traces, PingReqPacket `elem` sent (traceOutputs t)]
  cover 10 "Keep Alive 0" (seconds == 0)
  cover 5 "PINGREQ before CONNACK" (any (< delay) (take 1 pings))
  cover 10 "PINGREQ after CONNACK" (any (>= delay) (take 1 pings))
  annotate (renderTraces traces)
  concatMap (closed . traceOutputs) traces === [ClosedPingTimeout | seconds > 0]
  [() | t <- traces, DisconnectPacket _ <- sent (traceOutputs t)] === []
  case (pings, timeouts traces) of
    ([], []) -> seconds === 0
    (first : _, [timeout]) -> do
      diff seconds (>) 0
      diff first (<=) keepAlive
      diff first (>=) (keepAlive - 250)
      diff (zipWith (-) (drop 1 pings) pings) (\gaps limit -> all (<= limit) gaps) keepAlive
      diff timeout (>=) (first + 3000)
      diff timeout (<) (first + 3000 + spacing)
      [sent (traceOutputs t) | t <- traces, millis t == timeout, ClosedPingTimeout `elem` closed (traceOutputs t)] === [[]]
    _ -> failure
  where
    -- Keep Alive as given, no Server Keep Alive and no Authentication
    -- Method, whose silence before CONNACK closes the connection instead.
    quiet :: ProtocolVersion -> Word16 -> (Connect, ConnAck) -> (Connect, ConnAck)
    quiet version seconds handshake = (connect {connectKeepAlive = KeepAlive seconds}, connAck {connAckProperties = (connAckProperties connAck) {ConnAck.propServerKeepAlive = Nothing}})
      where
        (connect, connAck) = if version == MQTT50 then withMethod "" handshake else handshake

--------------------------------------------------------------------------------

-- | A CONNACK that comes after the Keep Alive has run has a PINGREQ before
-- it. A CONNECT with an Authentication Method sends nothing but AUTH and
-- DISCONNECT before CONNACK, so its silence closes the connection instead.
prop_pingBeforeConnAck :: Property
prop_pingBeforeConnAck = property do
  spec "MQTT-3.1.2-23, MQTT-3.1.2-30"
  let ticks = [tickAt t | t <- [0, 240 .. 1200]]
      plain = run MQTT50 (at 0 [Command (CmdConnect (RequestId 0) (keepingAlive 1 (connectFor MQTT50)))] ++ ticks ++ at 1200 [Received (ConnAckPacket (accepting MQTT50 False def))])
      authenticating =
        run
          MQTT50
          ( at 0 [Command (CmdConnect (RequestId 0) (keepingAlive 1 (scram (connectFor MQTT50))))]
              ++ ticks
              ++ at 1200 [Received (ConnAckPacket (accepting MQTT50 False def {ConnAck.propAuthentication = def {propAuthenticationMethod = "scram"}}))]
          )
  annotate (renderTraces plain)
  annotate (renderTraces authenticating)
  length [() | t <- init plain, PingReqPacket <- sent (traceOutputs t)] === 1
  length [() | t <- init authenticating, PingReqPacket <- sent (traceOutputs t)] === 0
  [c | t <- authenticating, c@ClosedConnectSilence <- closed (traceOutputs t)] === [ClosedConnectSilence]
  where
    scram :: Connect -> Connect
    scram connect = connect {connectProperties = def {Connect.propAuthentication = def {propAuthenticationMethod = "scram"}}}

-- | With an Authentication Method, the silence before CONNACK closes the
-- connection where a PINGREQ would have gone out. An AUTH reply sent at
-- 480 ms restarts the interval: the close comes at 1440 ms, not at 960 ms.
prop_authReplyRestartsSilence :: Property
prop_authReplyRestartsSilence = property do
  spec "MQTT-3.1.2-20, MQTT-3.1.2-30"
  let connect = keepingAlive 1 (connectFor MQTT50) {connectProperties = def {Connect.propAuthentication = def {propAuthenticationMethod = "M"}}}
      traces =
        run
          MQTT50
          ( at 0 [Command (CmdConnect (RequestId 1) connect), Tick]
              ++ [tickAt 240]
              ++ at 480 [Tick, Received (AuthPacket (auth "challenge")), AuthAnswer (auth "answer")]
              ++ [tickAt t | t <- [720, 960 .. 1680]]
          )
  annotate (renderTraces traces)
  [millis t | t <- traces, ClosedConnectSilence `elem` closed (traceOutputs t)] === [1440]
  where
    auth :: ByteString -> Auth
    auth bytes = Auth (ReasonCode 0x18) def {Auth.propAuthentication = Authentication {propAuthenticationData = bytes, propAuthenticationMethod = "M"}}

-- | A resumed session keeps the keep-alive clock of its CONNECT: the CONNACK
-- is received, not sent. The CONNECT goes at 1000 ms, the CONNACK with
-- Session Present 1 at 1240 ms; the first PINGREQ must go by 2000 ms, where
-- a clock restarted at the CONNACK would send it only at 2200 ms.
prop_pingFromConnectResumed :: Property
prop_pingFromConnectResumed = property do
  spec "MQTT-3.1.2-20, MQTT-3.1.2-23"
  let connect = keepingAlive 1 (persistent MQTT50)
      traces =
        run
          MQTT50
          ( at 0 [Tick, Command (CmdConnect (RequestId 1) connect {connectCleanStart = True}), Received (ConnAckPacket (accepting MQTT50 False def)), TransportFailed (userError "gone")]
              ++ at 1000 [Tick, Command (CmdConnect (RequestId 2) connect)]
              ++ at 1240 [Tick, Received (ConnAckPacket (accepting MQTT50 True def))]
              ++ [tickAt t | t <- [1480, 1720 .. 2440]]
          )
  annotate (renderTraces traces)
  diff (take 1 (pingTimes traces)) (\ts limit -> ts /= [] && all (<= limit) ts) 2000

-- | Keep Alive 1, a QoS 0 publish every 500 ms and a server that sends
-- nothing after CONNACK. The publishes keep the time since the last packet
-- sent below the Keep Alive; a PINGREQ goes out because nothing was received
-- for the interval, and with no PINGRESP the ping timeout closes.
prop_pingSilentServer :: Property
prop_pingSilentServer = property do
  spec "v5 §3.1.2.10"
  let traces = run MQTT50 (opened 1 ++ ticksWith 6000 [Command (CmdPublish (RequestId 5) (outbound AtMostOnce))])
  annotate (renderTraces traces)
  case (pingTimes traces, timeouts traces) of
    ([ping], [timeout]) -> do
      diff ping (<=) 1000
      diff timeout (>=) (ping + 3000)
      diff timeout (<) (ping + 3250)
    _ -> failure

-- | The same with a QoS 0 PUBLISH from the server every 500 ms too: packets
-- go both ways within the interval, so no PINGREQ is sent.
prop_noPingBothWays :: Property
prop_noPingBothWays = property do
  let traces = run MQTT50 (opened 1 ++ ticksWith 6000 [Command (CmdPublish (RequestId 5) (outbound AtMostOnce)), Received (inbound AtMostOnce 0)])
  annotate (renderTraces traces)
  pingTimes traces === []
  engineConnState (traceEngine (last traces)) === Connected

-- | Keep Alive 1 and no PINGRESP while the runtime is not reading: PINGREQs
-- keep going out and eight seconds pass with no ping timeout, since a
-- PINGRESP could not have been read. Once it reads again the timeout counts
-- from then.
prop_pausedNoPingTimeout :: Property
prop_pausedNoPingTimeout = property do
  let paused = opened 1 ++ at 0 [Tick, ReadPaused] ++ drop 1 (ticksTo 8000)
      traces = run MQTT50 (paused ++ at 7850 [ReadResumed] ++ [tickAt t | t <- [8100, 8350 .. 12000]])
      stillPaused = take (length paused) traces
  annotate (renderTraces traces)
  diff (length (pingTimes stillPaused)) (>=) 7
  engineConnState (traceEngine (last stillPaused)) === Connected
  case timeouts traces of
    [timeout] -> do
      diff timeout (>=) (7850 + 3000)
      diff timeout (<) (7850 + 3250)
    _ -> failure

-- | After the same pause, a PINGRESP read once the runtime reads again ends
-- the wait the resume restarted; a later PINGREQ times out, later than one
-- counted from the resume would.
prop_resumedPingResp :: Property
prop_resumedPingResp = property do
  let traces =
        run
          MQTT50
          ( opened 1
              ++ at 0 [Tick, ReadPaused]
              ++ drop 1 (ticksTo 8000)
              ++ at 7850 [ReadResumed, Received PingRespPacket]
              ++ [tickAt t | t <- [8100, 8350 .. 13000]]
          )
  annotate (renderTraces traces)
  case timeouts traces of
    [timeout] -> diff timeout (>=) (7850 + 3000 + 250)
    _         -> failure

--------------------------------------------------------------------------------

-- | A 5.0 connection with this Keep Alive, opened at 0 ms.
opened :: Word16 -> [Timed]
opened seconds = at 0 [Command (CmdConnect (RequestId 0) (keepingAlive seconds (connectFor MQTT50))), Received (ConnAckPacket (accepting MQTT50 False def))]

keepingAlive :: Word16 -> Connect -> Connect
keepingAlive seconds connect = connect {connectKeepAlive = KeepAlive seconds}

-- | A 'Tick' at 0, then every 250 ms from 100 ms, off the grid of the first
-- packet's time, so a PINGREQ sent only once the whole Keep Alive has passed
-- would go out late.
ticksTo :: Word64 -> [Timed]
ticksTo end = [tickAt t | t <- 0 : [100, 350 .. end]]

-- | The ticks of 'ticksTo', every second one followed by these inputs.
ticksWith :: Word64 -> [Input] -> [Timed]
ticksWith end extra = concat (zipWith (\n tick -> if even n then tick : map (Timed (timedAt tick)) extra else [tick]) [0 :: Int ..] (ticksTo end))

millis :: Trace -> Word64
millis t = unMonoTime (traceTime t) `div` 1000000

-- | The times of the 'Tick' steps that send PINGREQ, in milliseconds.
pingTimes :: [Trace] -> [Word64]
pingTimes traces = [millis t | t <- traces, traceInput t == Tick, PingReqPacket `elem` sent (traceOutputs t)]

-- | The times of the steps that close for a ping timeout, in milliseconds.
timeouts :: [Trace] -> [Word64]
timeouts traces = [millis t | t <- traces, ClosedPingTimeout `elem` closed (traceOutputs t)]
