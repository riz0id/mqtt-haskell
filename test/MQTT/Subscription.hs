{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Subscription".
module MQTT.Subscription
  ( tests,
    -- * Properties
    prop_topicFilterValid,
    prop_sharedFilterValid,
    prop_parseAgrees,
    prop_renderParse,
    prop_parseExamples,
    prop_topicFilterLength,
    prop_queries,
  )
where

import Control.Monad (forM_)
import Data.Bifunctor (first)
import Data.Either (isRight)
import Data.List (tails)
import Data.Maybe (listToMaybe)
import Data.Text (Text)
import Data.Text qualified as Text
import Hedgehog (Gen, Property, annotate, cover, forAll, property, withTests,
                 (===))
import Hedgehog.Gen qualified as Gen
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Core (ProtocolVersion (..))
import Network.MQTT.Subscription
import Network.MQTT.Topic (WildcardError (..), renderTopicFilter)
import Test.Gen.Property (genRetainHandling)
import Test.Gen.Topic (genFilterish, genSubscriptionFilter, genTopicFilter)
import Test.Laws (laws)
import Test.Tree (example, prop, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Subscription"
    [ laws "RetainHandling" genRetainHandling,
      prop "topicFilterValid" prop_topicFilterValid,
      prop "sharedFilterValid" prop_sharedFilterValid,
      prop "parseAgrees" prop_parseAgrees,
      prop "renderParse" prop_renderParse,
      prop "queries" prop_queries,
      example "parseExamples" prop_parseExamples,
      example "topicFilterLength" prop_topicFilterLength
    ]

--------------------------------------------------------------------------------

-- | A filter known to be valid, from text.
tf :: Text -> TopicFilter
tf = either (error . show) id . mkTopicFilter

-- | A filter is non-empty and has no U+0000; @+@ is a whole level, and @#@ is
-- a whole level and the last one. The first bad level decides the error.
refTopicFilter :: Text -> Either TopicFilterError ()
refTopicFilter t
  | Text.null t = Left TopicFilterEmpty
  | Text.elem '\0' t = Left TopicFilterContainsNull
  | otherwise = maybe (Right ()) Left (listToMaybe (concat (zipWith levelErrors levels (drop 1 (tails levels)))))
  where
    levels :: [Text]
    levels = Text.splitOn "/" t

    levelErrors :: Text -> [Text] -> [TopicFilterError]
    levelErrors level rest =
      [TopicFilterWildcard PlusNotWholeLevel | Text.elem '+' level, level /= "+"]
        <> [TopicFilterWildcard HashNotWholeLevel | Text.elem '#' level, level /= "#"]
        <> [TopicFilterWildcard HashNotLast | level == "#", not (null rest)]

-- | A share name is non-empty, with no U+0000, @/@, @+@ or @#@.
refShareGroup :: Text -> Either SharedFilterError ()
refShareGroup g
  | Text.null g = Left SharedGroupEmpty
  | Text.elem '\0' g = Left SharedGroupContainsNull
  | Text.any (`elem` ['/', '+', '#']) g = Left SharedGroupInvalidChar
  | otherwise = Right ()

-- | @$share/{name}/{filter}@ is shared and anything else is plain; the
-- filter is checked before the name (v5 §4.8.2).
refParse :: Text -> Either SubscriptionFilterError SubscriptionFilter
refParse t = case Text.stripPrefix "$share/" t of
  Nothing -> PlainFilter (tf t) <$ first SubscriptionFilterInvalidFilter (refTopicFilter t)
  Just rest -> case Text.breakOn "/" rest of
    (_, "") -> Left SubscriptionFilterShareWithoutFilter
    (name, slashed) -> do
      let filt = Text.drop 1 slashed
      first SubscriptionFilterInvalidFilter (refTopicFilter filt)
      first SubscriptionFilterInvalidShareName (refShareGroup name)
      pure (SharedSubscription (SharedFilter name (tf filt)))

--------------------------------------------------------------------------------

prop_topicFilterValid :: Property
prop_topicFilterValid = withTests 1000 $ property do
  spec "MQTT-4.7.1-1, MQTT-4.7.1-2, MQTT-4.7.3-1, MQTT-4.7.3-2"
  t <- forAll genFilterish
  cover 10 "valid" (isRight (refTopicFilter t))
  fmap renderTopicFilter (mkTopicFilter t) === (t <$ refTopicFilter t)

prop_sharedFilterValid :: Property
prop_sharedFilterValid = withTests 1000 $ property do
  spec "MQTT-4.8.2-2, MQTT-1.5.4-2"
  g <- forAll genFilterish
  f <- forAll genTopicFilter
  cover 5 "valid" (isRight (refShareGroup g))
  mkSharedFilter g f === (SharedFilter g f <$ refShareGroup g)

prop_parseAgrees :: Property
prop_parseAgrees = withTests 1000 $ property do
  t <- forAll (Gen.choice [genFilterish, genShareish])
  let want = refParse t
  cover 5 "shared" (either (const False) isShared want)
  cover 5 "plain" (either (const False) (not . isShared) want)
  cover 20 "invalid" (not (isRight want))
  parseSubscriptionFilter t === want

-- | Rendering a filter and parsing it back gives the filter.
-- | @$share/@, a short share name, @/@, and filter-like text.
genShareish :: Gen Text
genShareish = do
  name <- Gen.element ["g", "a", "", "+", "é"]
  filt <- genFilterish
  pure ("$share/" <> name <> "/" <> filt)

prop_renderParse :: Property
prop_renderParse = withTests 1000 $ property do
  f <- forAll (genSubscriptionFilter MQTT50)
  annotate (Text.unpack (renderSubscriptionFilter f))
  parseSubscriptionFilter (renderSubscriptionFilter f) === Right f

prop_queries :: Property
prop_queries = withTests 1000 $ property do
  f <- forAll (genSubscriptionFilter MQTT50)
  isShared f === case f of
    SharedSubscription {} -> True
    PlainFilter {}        -> False
  hasWildcard f === Text.any (`elem` ['+', '#']) (renderTopicFilter (inner f))
  where
    inner :: SubscriptionFilter -> TopicFilter
    inner (PlainFilter t)        = t
    inner (SharedSubscription s) = sharedFilter s

prop_parseExamples :: Property
prop_parseExamples = property do
  forM_ rows \(input, want) -> do
    annotate (show input)
    parseSubscriptionFilter input === want
  where
    rows :: [(Text, Either SubscriptionFilterError SubscriptionFilter)]
    rows =
      [ ("a/+/c", Right (PlainFilter (tf "a/+/c"))),
        ("$share/g/a/#", Right (SharedSubscription (SharedFilter "g" (tf "a/#")))),
        ("$share//a", Left (SubscriptionFilterInvalidShareName SharedGroupEmpty)),
        ("$share/a+b/x", Left (SubscriptionFilterInvalidShareName SharedGroupInvalidChar)),
        ("$share/#/x", Left (SubscriptionFilterInvalidShareName SharedGroupInvalidChar)),
        ("$share/g\0/x", Left (SubscriptionFilterInvalidShareName SharedGroupContainsNull)),
        ("$share/g", Left SubscriptionFilterShareWithoutFilter),
        ("$share/g/", Left (SubscriptionFilterInvalidFilter TopicFilterEmpty)),
        ("$share/g/a#", Left (SubscriptionFilterInvalidFilter (TopicFilterWildcard HashNotWholeLevel))),
        ("a/#/b", Left (SubscriptionFilterInvalidFilter (TopicFilterWildcard HashNotLast))),
        ("$share", Right (PlainFilter (tf "$share")))
      ]

-- | The limit is 65,535 bytes of UTF-8 (v5 [MQTT-4.7.3-3]).
prop_topicFilterLength :: Property
prop_topicFilterLength = property do
  mkTopicFilter (Text.replicate 65535 "a") === Right (tf (Text.replicate 65535 "a"))
  mkTopicFilter (Text.replicate 65536 "a") === Left (TopicFilterTooLong 65536)
  mkTopicFilter (Text.replicate 32768 "é") === Left (TopicFilterTooLong 65536)
