-- | parseSubscriptionFilter cases.
module Topic.Parse
  ( tests,
  )
where

import Data.Text qualified as Text
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty, (===))

import Network.MQTT.SubscriptionFilter
import Network.MQTT.Topic

p :: String -> Either SubscriptionFilterError SubscriptionFilter
p = parseSubscriptionFilter . Text.pack

t :: String -> String -> Either SubscriptionFilterError SubscriptionFilter -> TestTree
t name s want = testProperty name (p s === want)

tf :: String -> TopicFilter
tf = TopicFilter . Text.pack

tests :: TestTree
tests =
  testGroup
    "Parse"
    [ t "plain" "a/+/c" (Right (PlainFilter (tf "a/+/c"))),
      -- v5 §4.8.2: $share/{ShareName}/{filter}
      t "valid share" "$share/g/a/#"
        (Right (SharedSubscription (SharedFilter (Text.pack "g") (tf "a/#")))),
      -- MQTT-4.8.2-2
      t "empty share name" "$share//a"
        (Left (SubscriptionFilterInvalidShareName SharedGroupEmpty)),
      t "share name with +" "$share/a+b/x"
        (Left (SubscriptionFilterInvalidShareName SharedGroupInvalidChar)),
      t "share name with #" "$share/#/x"
        (Left (SubscriptionFilterInvalidShareName SharedGroupInvalidChar)),
      -- MQTT-1.5.4-2
      t "share name with U+0000" "$share/g\0/x"
        (Left (SubscriptionFilterInvalidShareName SharedGroupContainsNull)),
      t "share with no filter" "$share/g"
        (Left SubscriptionFilterShareWithoutFilter),
      t "share with empty filter" "$share/g/"
        (Left (SubscriptionFilterInvalidFilter TopicFilterEmpty)),
      t "share with invalid filter" "$share/g/a#"
        (Left (SubscriptionFilterInvalidFilter TopicFilterHashNotWholeLevel)),
      t "invalid plain filter" "a/#/b"
        (Left (SubscriptionFilterInvalidFilter TopicFilterHashNotLast)),
      t "$share without slash is a plain filter" "$share"
        (Right (PlainFilter (tf "$share")))
    ]
