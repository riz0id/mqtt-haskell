module Main (main) where

import Test.Tasty (defaultMain, testGroup)

import qualified Codec.Golden
import qualified Codec.Malformed
import qualified Codec.Reject
import qualified Codec.RoundTrip
import qualified Codec.VarInt
import qualified Engine.Cases
import qualified Engine.Invariants
import qualified Integration.Runtime
import qualified Integration.Suite
import qualified Test.Gen
import qualified Test.Laws.Ord
import qualified Topic.Match
import qualified Topic.Parse

main :: IO ()
main = do
  integration <- Integration.Suite.tests
  defaultMain
    ( testGroup
        "mqtt-haskell"
        [ testGroup
            "Codec"
            [ Codec.VarInt.tests,
              Codec.Golden.tests,
              Codec.RoundTrip.tests,
              Codec.Malformed.tests,
              Codec.Reject.tests
            ],
          testGroup "Topic" [Topic.Match.tests, Topic.Parse.tests],
          testGroup "Engine" [Engine.Invariants.tests, Engine.Cases.tests],
          Test.Laws.Ord.totalOrder
            "Ord PacketSize"
            (<=)
            Test.Gen.genPacketSize,
          Test.Laws.Ord.totalOrder
            "Ord MessageExpiryInterval"
            (<=)
            Test.Gen.genMessageExpiryInterval,
          Integration.Runtime.tests,
          integration
        ]
    )
