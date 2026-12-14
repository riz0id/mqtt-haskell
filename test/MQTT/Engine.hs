{-# LANGUAGE LambdaCase        #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Engine". The handshake runs first and every other
-- group requires it; the invariants require that generated scenarios reach
-- the states they speak about.
module MQTT.Engine
  ( tests,
    -- * Properties
    prop_scenarioReach,
    prop_invariants,
    reach,
  )
where

import Control.Monad (forM_)
import Data.Foldable (toList)
import Data.String (fromString)
import Hedgehog (Property, annotate, cover, failure, footnote, forAllWith,
                 property, withTests)
import Hedgehog.Internal.Property (CoverPercentage)
import Test.Tasty (TestTree, testGroup)

import MQTT.Engine.Auth qualified as Auth
import MQTT.Engine.Close qualified as Close
import MQTT.Engine.Connect qualified as Connect
import MQTT.Engine.Inbound qualified as Inbound
import MQTT.Engine.Keepalive qualified as Keepalive
import MQTT.Engine.Outbound qualified as Outbound
import MQTT.Engine.Session qualified as Session
import Network.MQTT.Core (ProtocolVersion (..))
import Network.MQTT.Engine (ConnState (..), Engine (..), InFlight (..),
                            Stage (..))
import Network.MQTT.Engine.Input (Input (..))
import Network.MQTT.Engine.Outcome (Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Test.Engine (Trace (..), challenged, closed, completed, renderTrace,
                    sent)
import Test.Engine.Model (firstViolation)
import Test.Gen.Engine (Scenario (..), genScenario, renderScenario, runScenario)
import Test.Tree (prop, requires)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  requires
    ["MQTT.Codec.Packet.roundTrip"]
    ( testGroup
        "Engine"
        ( [ Connect.tests,
            requires [handshake] (prop "scenarioReach" prop_scenarioReach),
            requires ["MQTT.Engine.scenarioReach"] (prop "invariants" prop_invariants)
          ]
            <> map (requires [handshake]) [Session.tests, Close.tests, Outbound.tests, Inbound.tests, Keepalive.tests, Auth.tests]
        )
    )
  where
    handshake :: String
    handshake = "MQTT.Engine.Connect.handshake"

--------------------------------------------------------------------------------

-- | Generated scenarios reach the states the invariants speak about.
prop_scenarioReach :: Property
prop_scenarioReach = withTests 2000 $ property do
  scenario <- forAllWith renderScenario genScenario
  forM_ (reach (scenarioDense scenario) (runScenario scenario)) \(percent, name, reached) ->
    cover percent (fromString name) reached

-- | What a scenario reaches, and the share of scenarios that must reach it.
reach :: Bool -> [Trace] -> [(CoverPercentage, String, Bool)]
reach dense traces =
  [ (75, "connected", any ((== Connected) . engineConnState . traceEngine) traces),
    (4, "resumed with resends", any resumedWithResends traces),
    (10, "QoS 2 completed", any qos2Completed traces),
    (3, "dense ticks", dense && any densePing traces),
    (8, "AUTH exchange completed", authCompleted traces),
    (6, "SUBACK matched with failure codes", any subAckFailures traces),
    (1, "SUBACK or UNSUBACK with too few codes", any (mismatch LT) traces),
    (2, "SUBACK or UNSUBACK with too many codes", any (mismatch GT) traces)
  ]
    ++ [ (percent, "closed: " <> name, any (any matches . closed . traceOutputs) traces)
       | (name, percent, matches) <- closeReasons
       ]
  where
    resumedWithResends :: Trace -> Bool
    resumedWithResends t =
      or [connAckSessionPresent ca | (_, ConnectResult ca) <- completed (traceOutputs t)]
        && any resent (sent (traceOutputs t))

    resent :: Packet -> Bool
    resent (PublishPacket p) = publishDup p
    resent (PubRelPacket _)  = True
    resent _                 = False

    qos2Completed :: Trace -> Bool
    qos2Completed t = case traceInput t of
      Received (PubCompPacket _) -> or [True | (_, PublishAcknowledged _) <- completed (traceOutputs t)]
      _ -> False

    densePing :: Trace -> Bool
    densePing t = traceInput t == Tick && PingReqPacket `elem` sent (traceOutputs t)

    subAckFailures :: Trace -> Bool
    subAckFailures t = or [any ((>= 0x80) . getReasonCode) rs | (_, SubscribeResult rs) <- completed (traceOutputs t)]

    -- A SUBACK or 5.0 UNSUBACK for a request in flight, with fewer or more
    -- reason codes than it has filters.
    mismatch :: Ordering -> Trace -> Bool
    mismatch o t = case traceInput t of
      Received (SubAckPacket s) -> any (\n -> compare (length (ackReason s)) n == o) (awaiting suback s)
      Received (UnsubAckPacket u)
        | engineVersion (traceBefore t) == MQTT50 -> any (\n -> compare (length (ackReason u)) n == o) (awaiting unsuback u)
      _ -> False
      where
        awaiting :: (Stage -> Maybe Int) -> SomeAck a -> [Int]
        awaiting count a
          | engineConnState (traceBefore t) /= Connected = []
          | otherwise =
              [n | f <- toList (engineInFlight (traceBefore t)), flightPacketId f == ackPacketId a, Just n <- [count (flightStage f)]]

    suback, unsuback :: Stage -> Maybe Int
    suback (AwaitingSuback n) = Just n
    suback _                  = Nothing
    unsuback (AwaitingUnsuback n) = Just n
    unsuback _                    = Nothing

    closeReasons :: [(String, CoverPercentage, CloseReason -> Bool)]
    closeReasons =
      [ ("user", 10, \case ClosedByUser -> True; _ -> False),
        ("server", 3, \case ClosedByServer _ -> True; _ -> False),
        ("refused", 8, \case ClosedRefused _ -> True; _ -> False),
        ("protocol error", 30, \case ClosedMalformedPacket {} -> True; ClosedProtocolError {} -> True; _ -> False),
        ("authentication failed", 2, \case ClosedAuthFailed _ -> True; _ -> False),
        ("ping timeout", 1, \case ClosedPingTimeout -> True; _ -> False),
        ("silent before CONNACK", 1, \case ClosedConnectSilence -> True; _ -> False),
        ("transport", 12, \case ClosedTransport _ -> True; _ -> False),
        ("encode failure", 1, \case ClosedEncodeFailed _ -> True; _ -> False)
      ]

-- | An AUTH exchange ends well: a re-authentication completes, or a CONNACK
-- accepts a connection whose handler answered a challenge.
authCompleted :: [Trace] -> Bool
authCompleted = go False
  where
    go :: Bool -> [Trace] -> Bool
    go _ [] = False
    go answered (t : rest)
      | or [True | (_, Reauthenticated _) <- done] = True
      | answered && or [True | (_, ConnectResult _) <- done] = True
      | otherwise = go answered' rest
      where
        done = completed (traceOutputs t)
        answered'
          | any isConnect (sent (traceOutputs t)) = False
          | otherwise = answered || not (null (challenged (traceOutputs t)))

    isConnect :: Packet -> Bool
    isConnect (ConnectPacket _) = True
    isConnect _                 = False

-- | No step of any scenario violates an invariant of "Test.Engine.Model".
-- The earliest violation is reported, with its invariant and step.
prop_invariants :: Property
prop_invariants = withTests 5000 $ property do
  scenario <- forAllWith renderScenario genScenario
  let traces = runScenario scenario
  case firstViolation traces of
    Nothing -> pure ()
    Just (i, invariant, message) -> do
      footnote ("invariant: " <> show invariant)
      annotate (renderTrace i (traces !! i))
      annotate message
      failure
