module Client.Phase
  ( tests,
  )
where

import Test.QuickCheck (Gen, Property, conjoin, elements, forAll, (===))
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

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

genCloseReason :: Gen CloseReason
genCloseReason = elements [ClosedByUser, ClosedPingTimeout, ClosedConnectSilence]

firstCloseWins :: Property
firstCloseWins =
  forAll genCloseReason \first ->
    forAll genCloseReason \second ->
      phaseReason (closePhase second (closePhase first Open)) === Just first

outOfOrderIsNoop :: Property
outOfOrderIsNoop =
  forAll genCloseReason \reason ->
    conjoin
      [ endPhase Open === Open
      , finishPhase Nothing Open === Open
      , finishPhase Nothing (Closing reason) === Closing reason
      , endPhase (Ended reason) === Ended reason
      ]

lifecycle :: Property
lifecycle =
  forAll genCloseReason \reason ->
    conjoin
      [ phaseEnded (closed reason) === False
      , phaseEnded (endPhase (closed reason)) === True
      , finishPhase (Just defaultEngine) (endPhase (closed reason)) === Finished reason (Just defaultEngine)
      ]
  where
    closed :: CloseReason -> Phase
    closed reason = closePhase reason Open
