{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes       #-}
{-# LANGUAGE ViewPatterns      #-}

-- | Benchmarks for topic names and filters: parsing and rendering them as
-- they deepen, 'matches' on its own and over many filters, and templates,
-- parsed at run time or by the @topic@ quasi-quoter.
module MQTT.Topic
  ( benchmarks,
  )
where

import Criterion.Main (Benchmark, bgroup, nf)
import Data.Text (Text)
import Data.Text qualified as Text

import Bench.Fixtures (expect, fixture)
import Network.MQTT.Subscription (SubscriptionFilterError,
                                  parseSubscriptionFilter)
import Network.MQTT.Topic (Topic, TopicFilter, TopicFilterError,
                           TopicLevel (..), TopicNameError, matches,
                           mkTopicFilter, mkTopicName, renderTopicFilter,
                           renderTopicName)
import Network.MQTT.Topic.Template (Template, fillTemplate, matchTemplate,
                                    parseTemplate)
import Network.MQTT.Topic.TH (topic)

benchmarks :: Benchmark
benchmarks =
  bgroup
    "Topic"
    [ parse,
      render,
      matching,
      template,
      quoted
    ]

-- Parsing ---------------------------------------------------------------------

parse :: Benchmark
parse =
  bgroup
    "parse"
    [ bgroup "name" [fixture (depthName d) (nameText d) (nf (mkTopicName @(Either TopicNameError))) | d <- depths],
      bgroup "filter" [fixture (depthName d) (filterText d) (nf (mkTopicFilter @(Either TopicFilterError))) | d <- depths],
      bgroup
        "subscription"
        [ fixture "plain" "sensors/+/temperature" (nf (parseSubscriptionFilter @(Either SubscriptionFilterError))),
          fixture "shared" "$share/group/sensors/+/temperature" (nf (parseSubscriptionFilter @(Either SubscriptionFilterError)))
        ]
    ]

render :: Benchmark
render =
  bgroup
    "render"
    [ bgroup "name" [fixture (depthName d) (topicOf (nameText d)) (nf renderTopicName) | d <- depths],
      bgroup "filter" [fixture (depthName d) (filterOf (filterText d)) (nf renderTopicFilter) | d <- depths]
    ]

depths :: [Int]
depths = [1, 4, 16]

depthName :: Int -> String
depthName d = "depth " <> show d

-- | @level1/level2/…@, this many levels deep.
nameText :: Int -> Text
nameText d = Text.intercalate "/" [Text.pack ("level" <> show i) | i <- [1 .. d]]

-- | 'nameText' with every even level a @+@.
filterText :: Int -> Text
filterText d = Text.intercalate "/" [if even i then "+" else Text.pack ("level" <> show i) | i <- [1 .. d]]

-- Matching --------------------------------------------------------------------

-- | One filter against one name, then one name against many filters, as a
-- predicate over subscriptions would test it.
matching :: Benchmark
matching =
  bgroup
    "matches"
    [ bgroup
        "single"
        [ fixture "exact" (filterOf "sensors/kitchen/temperature", sensor) (nf (uncurry matches)),
          fixture "plus" (filterOf "sensors/+/temperature", sensor) (nf (uncurry matches)),
          fixture "hash" (filterOf "sensors/#", sensor) (nf (uncurry matches)),
          fixture "miss" (filterOf "alerts/#", sensor) (nf (uncurry matches)),
          fixture "dollar" (filterOf "#", topicOf "$SYS/broker/load") (nf (uncurry matches))
        ],
      bgroup "filters" [fixture (show n) (sensorOf (n `div` 2), filtersOf n) (nf matchingFilters) | n <- [10, 100, 1000]]
    ]
  where
    sensor :: Topic
    sensor = topicOf "sensors/kitchen/temperature"

    sensorOf :: Int -> Topic
    sensorOf i = topicOf ("sensors/" <> Text.pack (show i) <> "/temperature")

    filtersOf :: Int -> [TopicFilter]
    filtersOf n = [filterOf ("sensors/" <> Text.pack (show i) <> "/+") | i <- [0 .. n - 1]]

    matchingFilters :: (Topic, [TopicFilter]) -> [TopicFilter]
    matchingFilters (name, filters) = filter (`matches` name) filters

-- Templates -------------------------------------------------------------------

template :: Benchmark
template =
  bgroup
    "template"
    [ fixture "parse" deviceText (nf parseTemplate),
      fixture "match" (device, topicOf "devices/d1/a/b/c") (nf (uncurry matchTemplate)),
      fixture "fill" (device, [TopicLevel "d1"], [TopicLevel "a", TopicLevel "b", TopicLevel "c"]) (nf filled)
    ]
  where
    deviceText :: Text
    deviceText = "devices/+dev/#rest"

    device :: Template
    device = expect "template" (parseTemplate deviceText)

    filled :: (Template, [TopicLevel], [TopicLevel]) -> Maybe Topic
    filled (t, holes, rest) = fillTemplate t holes rest

-- | The quasi-quoter as a pattern and as an expression, next to the same
-- template parsed at run time.
quoted :: Benchmark
quoted =
  bgroup
    "TH"
    [ fixture "pattern" kitchen (nf sensorRoom),
      fixture "expression" (TopicLevel "kitchen") (nf sensorTopic),
      fixture "runtime" (expect "template" (parseTemplate "sensors/+room/temp"), kitchen) (nf (uncurry matchTemplate))
    ]
  where
    kitchen :: Topic
    kitchen = topicOf "sensors/kitchen/temp"

sensorRoom :: Topic -> Maybe TopicLevel
sensorRoom [topic|sensors/+room/temp|] = Just room
sensorRoom _                           = Nothing

sensorTopic :: TopicLevel -> Topic
sensorTopic room = [topic|sensors/+room/temp|]

-- Fixtures --------------------------------------------------------------------

topicOf :: Text -> Topic
topicOf = expect "topic name" . mkTopicName

filterOf :: Text -> TopicFilter
filterOf = expect "topic filter" . mkTopicFilter
