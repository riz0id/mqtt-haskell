module Client.Phase
  ( tests,
  )
where

import Hedgehog ((===))
import Hedgehog qualified
import Hedgehog.Gen qualified as Gen
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.Hedgehog (testProperty)

import Network.MQTT.Client.Internal (Phase (..), closePhase, endPhase, finishPhase, phaseEnded, phaseReason)
import Network.MQTT.Engine (defaultEngine)
import Network.MQTT.Engine.Output (CloseReason (..))

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Client phase"
    [ testProperty "the first close reason wins" firstCloseWins,
      testProperty "endPhase and finishPhase do nothing out of order" outOfOrderIsNoop,
      testProperty "closed, ended, then finished keeps the engine" lifecycle
    ]

genCloseReason :: Hedgehog.Gen CloseReason
genCloseReason = Gen.element [ClosedByUser, ClosedPingTimeout, ClosedConnectSilence]

firstCloseWins :: Hedgehog.Property
firstCloseWins = Hedgehog.property do
  first <- Hedgehog.forAll genCloseReason
  second <- Hedgehog.forAll genCloseReason
  phaseReason (closePhase second (closePhase first Open)) === Just first

outOfOrderIsNoop :: Hedgehog.Property
outOfOrderIsNoop = Hedgehog.property do
  reason <- Hedgehog.forAll genCloseReason
  endPhase Open === Open
  finishPhase Nothing Open === Open
  finishPhase Nothing (Closing reason) === Closing reason
  endPhase (Ended reason) === Ended reason

lifecycle :: Hedgehog.Property
lifecycle = Hedgehog.property do
  reason <- Hedgehog.forAll genCloseReason
  phaseEnded (closed reason) === False
  phaseEnded (endPhase (closed reason)) === True
  finishPhase (Just defaultEngine) (endPhase (closed reason)) === Finished reason (Just defaultEngine)
  where
    closed :: CloseReason -> Phase
    closed reason = closePhase reason Open
