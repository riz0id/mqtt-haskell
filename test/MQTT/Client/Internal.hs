{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Client.Internal": the phases a connection goes
-- through.
module MQTT.Client.Internal
  ( tests,
    -- * Properties
    prop_firstCloseWins,
    prop_outOfOrderNoop,
    prop_lifecycle,
  )
where

import Data.Maybe (fromMaybe, isJust)
import Hedgehog (Gen, MonadTest, Property, cover, forAll, forAllWith, property,
                 withTests, (===))
import Hedgehog.Gen qualified as Gen
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Client.Internal (Phase (..), closePhase, endPhase,
                                     finishPhase, phaseEnded, phaseReason)
import Network.MQTT.Core (ProtocolVersion (..))
import Network.MQTT.Engine (Engine (..), defaultEngine)
import Test.Engine (connected)
import Test.Gen.Engine (genCloseReason)
import Test.Tree (prop)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Internal"
    [ prop "firstCloseWins" prop_firstCloseWins,
      prop "outOfOrderNoop" prop_outOfOrderNoop,
      prop "lifecycle" prop_lifecycle
    ]

--------------------------------------------------------------------------------

-- | Any phase, shrinking towards 'Open'.
genPhase :: Gen Phase
genPhase =
  Gen.choice
    [ pure Open,
      Closing <$> genCloseReason,
      Ended <$> genCloseReason,
      Finished <$> genCloseReason <*> genKept
    ]

-- | The engine a finished connection keeps for a reconnect, if any.
genKept :: Gen (Maybe Engine)
genKept = Gen.maybe (Gen.element [defaultEngine, connected MQTT311, connected MQTT50])

-- | A phase, with only the version and state of a kept engine.
renderPhase :: Phase -> String
renderPhase (Finished reason kept) = "Finished (" <> show reason <> ") " <> renderKept kept
renderPhase phase = show phase

renderKept :: Maybe Engine -> String
renderKept = maybe "Nothing" \e -> "(Just engine " <> show (engineVersion e) <> " " <> show (engineConnState e) <> ")"

-- | Every constructor of 'Phase' is tried.
coverPhase :: MonadTest m => Phase -> m ()
coverPhase phase = do
  cover 15 "open" (phase == Open)
  cover 15 "closing" (case phase of Closing _ -> True; _ -> False)
  cover 15 "ended" (case phase of Ended _ -> True; _ -> False)
  cover 15 "finished" (case phase of Finished _ _ -> True; _ -> False)

-- | The first close wins: closing an open connection records the reason, and
-- a later close changes nothing.
prop_firstCloseWins :: Property
prop_firstCloseWins = withTests 1000 $ property do
  phase <- forAllWith renderPhase genPhase
  reason <- forAll genCloseReason
  coverPhase phase
  phaseReason (closePhase reason phase) === Just (fromMaybe reason (phaseReason phase))
  closePhase reason phase === if phase == Open then Closing reason else phase

-- | A connection ends only once it has closed, and finishes only once it has
-- ended: 'endPhase' and 'finishPhase' change nothing out of order, and no
-- step changes the close reason.
prop_outOfOrderNoop :: Property
prop_outOfOrderNoop = withTests 1000 $ property do
  phase <- forAllWith renderPhase genPhase
  kept <- forAllWith renderKept genKept
  coverPhase phase
  endPhase phase === case phase of
    Closing reason -> Ended reason
    _              -> phase
  finishPhase kept phase === case phase of
    Ended reason -> Finished reason kept
    _            -> phase
  phaseReason (endPhase phase) === phaseReason phase
  phaseReason (finishPhase kept phase) === phaseReason phase

-- | Closed, ended, then finished: the reason is the close's throughout, the
-- connection counts as ended once 'endPhase' has run, and the engine is kept.
prop_lifecycle :: Property
prop_lifecycle = withTests 1000 $ property do
  reason <- forAll genCloseReason
  kept <- forAllWith renderKept genKept
  let steps :: [Phase]
      steps = scanl (flip ($)) Open [closePhase reason, endPhase, finishPhase kept]
  cover 20 "an engine kept" (isJust kept)
  map phaseReason steps === [Nothing, Just reason, Just reason, Just reason]
  map phaseEnded steps === [False, False, True, True]
  last steps === Finished reason kept
