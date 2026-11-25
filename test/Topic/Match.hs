-- | Topic matching: properties against a reference, and spec examples.
module Topic.Match
  ( tests,
  )
where

import Data.Text (Text)
import Data.Text qualified as Text
import Test.QuickCheck
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

import Network.MQTT.SubscriptionFilter (TopicFilter (..))
import Network.MQTT.Topic (matches)
import Network.MQTT.TopicName (TopicName (..))
import Topic.Reference (refMatches)

genLevel :: Gen Text
genLevel = Text.pack <$> elements ["a", "b", "sport", "$SYS", "$x", ""]

genTopic :: Gen Text
genTopic = do
  n <- chooseInt (1, 4)
  Text.intercalate (Text.pack "/") <$> vectorOf n genLevel

genFilter :: Gen Text
genFilter = do
  n <- chooseInt (1, 4)
  ls <- vectorOf n (frequency [(3, genLevel), (2, pure (Text.pack "+"))])
  hash <- arbitrary
  let ls' = if hash then init ls ++ [Text.pack "#"] else ls
  pure (Text.intercalate (Text.pack "/") ls')

m :: String -> String -> Bool
m f t = matches (TopicFilter (Text.pack f)) (TopicName (Text.pack t))

yes, no :: String -> String -> String -> TestTree
yes name f t = testProperty name (property (m f t))
no name f t = testProperty name (property (not (m f t)))

tests :: TestTree
tests =
  testGroup
    "Match"
    [ testProperty "agrees with reference" $
        forAll ((,) <$> genFilter <*> genTopic) $ \(f, t) ->
          matches (TopicFilter f) (TopicName t) === refMatches f t,
      testProperty "agrees with reference ($-topics)" $
        forAll ((,) <$> genFilter <*> (Text.cons '$' <$> genTopic)) $ \(f, t) ->
          matches (TopicFilter f) (TopicName t) === refMatches f t,
      testGroup
        "spec examples"
        [ -- v3 §4.7.1.2 / v5 §4.7.1.2 multi-level wildcard
          yes "sport/# matches sport" "sport/#" "sport",
          yes "sport/# matches sport/" "sport/#" "sport/",
          yes "sport/# matches sport/tennis/player1" "sport/#" "sport/tennis/player1",
          yes "# matches everything" "#" "a/b/c",
          no "sport/# does not match sports" "sport/#" "sports",
          -- v3 §4.7.1.3 / v5 §4.7.1.3 single-level wildcard
          no "sport/+ does not match sport" "sport/+" "sport",
          yes "sport/+ matches sport/" "sport/+" "sport/",
          yes "sport/+ matches sport/tennis" "sport/+" "sport/tennis",
          no "sport/+ does not match sport/tennis/p1" "sport/+" "sport/tennis/p1",
          yes "+/tennis/# matches sport/tennis/p1" "+/tennis/#" "sport/tennis/p1",
          yes "+ matches a" "+" "a",
          no "+ does not match a/b" "+" "a/b",
          yes "+/+ matches /finance" "+/+" "/finance",
          yes "/+ matches /finance" "/+" "/finance",
          no "+ does not match /finance" "+" "/finance",
          -- v3 §4.7.1.1 / v5 §4.7.3 exact, case-sensitive
          yes "literal match" "a/b" "a/b",
          no "case-sensitive" "A/b" "a/b",
          -- v3 §4.7.2 / v5 MQTT-4.7.2-1 $-topics
          no "# does not match $SYS/x" "#" "$SYS/x",
          no "+/x does not match $SYS/x" "+/x" "$SYS/x",
          no "+ does not match $SYS" "+" "$SYS",
          yes "$SYS/# matches $SYS/x" "$SYS/#" "$SYS/x",
          yes "$SYS/+ matches $SYS/x" "$SYS/+" "$SYS/x",
          yes "+ matches a/$b-level" "a/+" "a/$b",
          yes "# matches non-first $ level" "a/#" "a/$b/c"
        ]
    ]
