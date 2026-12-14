{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Topic".
module MQTT.Topic
  ( tests,
    -- * Properties
    prop_referenceExamples,
    prop_matchesReference,
    prop_topicNameValid,
    prop_topicNameLength,
    prop_renderRoundTrip,
    prop_exactFilterMatchesOnlyItself,
    prop_childTopicLimit,
    prop_mkTopicLevelRejects,
    prop_appendTopics,
    prop_stripTopicPrefix,
    prop_stripTopicPrefixLevels,
    prop_childFilter,
    prop_topicParent,
    prop_hashRoundTrip,
    -- * Reference
    refMatches,
  )
where

import Control.Monad (forM_)
import Data.Either (isRight)
import Data.Foldable (toList)
import Data.Hashable (hash)
import Data.Text (Text)
import Data.Text qualified as Text
import Hedgehog (Property, annotate, cover, forAll, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Test.Tasty (TestTree)

import Network.MQTT.Topic (FilterLevel (..), Topic, TopicFilter (..),
                           TopicLevel (..), TopicNameError (..),
                           WildcardError (..), childFilter, childTopic,
                           exactFilter, matches, mkTopicFilter, mkTopicName,
                           renderTopicFilter, renderTopicName, stripTopicPrefix,
                           textToTopicLevel, topicLast, topicLevels,
                           topicNameBytes, topicParent, (</>))
import Test.Gen.Topic (MatchPair (..), genFilterish, genMatchPair,
                       genTopicFilter, genTopicLevel, genTopicName)
import Test.Tree (example, prop, spec, stages)

--------------------------------------------------------------------------------

-- | The spec examples check the reference first; then the library is checked
-- against the reference.
tests :: TestTree
tests =
  stages
    "Topic"
    [ example "referenceExamples" prop_referenceExamples,
      prop "matchesReference" prop_matchesReference,
      prop "topicNameValid" prop_topicNameValid,
      example "topicNameLength" prop_topicNameLength,
      prop "renderRoundTrip" prop_renderRoundTrip,
      prop "exactFilterMatchesOnlyItself" prop_exactFilterMatchesOnlyItself,
      example "childTopicLimit" prop_childTopicLimit,
      example "mkTopicLevelRejects" prop_mkTopicLevelRejects,
      prop "appendTopics" prop_appendTopics,
      prop "stripTopicPrefix" prop_stripTopicPrefix,
      example "stripTopicPrefixLevels" prop_stripTopicPrefixLevels,
      prop "childFilter" prop_childFilter,
      prop "topicParent" prop_topicParent,
      prop "hashRoundTrip" prop_hashRoundTrip
    ]

-- | A naive matcher written from the spec text: @#@ absorbs the rest, @+@
-- one level, and a wildcard first level never matches a @$@ topic (v5
-- §4.7.1.2, §4.7.1.3, [MQTT-4.7.2-1]).
refMatches :: Text -> Text -> Bool
refMatches filt topic = not (dollar && wildFirst) && ok (levels filt) (levels topic)
  where
    levels :: Text -> [Text]
    levels = Text.splitOn "/"

    dollar :: Bool
    dollar = Text.take 1 topic == "$"

    wildFirst :: Bool
    wildFirst = take 1 (levels filt) `elem` [["+"], ["#"]]

    ok :: [Text] -> [Text] -> Bool
    ok ["#"] _           = True
    ok [] ts             = null ts
    ok (f : fs) (x : xs) = (f == "+" || f == x) && ok fs xs
    ok _ []              = False

-- | The examples of v3 §4.7 and v5 §4.7: filter, topic, whether they match.
specExamples :: [(Text, Text, Bool)]
specExamples =
  [ ("sport/#", "sport", True),
    ("sport/#", "sport/", True),
    ("sport/#", "sport/tennis/player1", True),
    ("#", "a/b/c", True),
    ("sport/#", "sports", False),
    ("sport/+", "sport", False),
    ("sport/+", "sport/", True),
    ("sport/+", "sport/tennis", True),
    ("sport/+", "sport/tennis/p1", False),
    ("+/tennis/#", "sport/tennis/p1", True),
    ("+", "a", True),
    ("+", "a/b", False),
    ("+/+", "/finance", True),
    ("/+", "/finance", True),
    ("+", "/finance", False),
    ("a/b", "a/b", True),
    ("A/b", "a/b", False),
    ("#", "$SYS/x", False),
    ("+/x", "$SYS/x", False),
    ("+", "$SYS", False),
    ("$SYS/#", "$SYS/x", True),
    ("$SYS/+", "$SYS/x", True),
    ("a/+", "a/$b", True),
    ("a/#", "a/$b/c", True)
  ]

-- | A filter or name from text that is known to be valid.
validFilter :: Text -> TopicFilter
validFilter = either (error . show) id . mkTopicFilter

validName :: Text -> Topic
validName = either (error . show) id . mkTopicName

-- | The reference and the library both give the spec's answer on every spec
-- example.
prop_referenceExamples :: Property
prop_referenceExamples = property do
  spec "v5 §4.7.1.2, §4.7.1.3, MQTT-4.7.2-1"
  forM_ specExamples \(f, t, want) -> do
    annotate (Text.unpack f <> " against " <> Text.unpack t)
    refMatches f t === want
    matches (validFilter f) (validName t) === want

prop_matchesReference :: Property
prop_matchesReference = withTests 1000 $ property do
  MatchPair f t <- forAll genMatchPair
  let want = refMatches (renderTopicFilter f) (renderTopicName t)
  cover 20 "matches" want
  cover 20 "does not match" (not want)
  cover 5 "$ topic" (Text.take 1 (renderTopicName t) == "$")
  matches f t === want

-- | A topic name is non-empty, has no U+0000 and no wildcard (v5
-- [MQTT-4.7.3-1], [MQTT-4.7.3-2], [MQTT-3.3.2-2]).
prop_topicNameValid :: Property
prop_topicNameValid = withTests 1000 $ property do
  t <- forAll genFilterish
  cover 5 "valid" (isRight (refTopicName t))
  fmap renderTopicName (mkTopicName t) === (t <$ refTopicName t)
  where
    refTopicName :: Text -> Either TopicNameError ()
    refTopicName t
      | Text.null t = Left TopicNameEmpty
      | Text.elem '\0' t = Left TopicNameContainsNull
      | Text.elem '+' t = Left (TopicNameWildcard PlusNotAllowed)
      | Text.elem '#' t = Left (TopicNameWildcard HashNotAllowed)
      | otherwise = Right ()

-- | The limit is 65,535 bytes of UTF-8 (v5 [MQTT-4.7.3-3]).
prop_topicNameLength :: Property
prop_topicNameLength = property do
  fmap topicNameBytes (mkTopicName (Text.replicate 65535 "a")) === Right 65535
  mkTopicName (Text.replicate 65536 "a") === Left (TopicNameTooLong 65536)
  mkTopicName (Text.replicate 32768 "é") === Left (TopicNameTooLong 65536)
  fmap topicNameBytes (mkTopicName (Text.replicate 32767 "é")) === Right 65534

-- | Rendering a structured name or filter and parsing it back gives the same
-- value.
prop_renderRoundTrip :: Property
prop_renderRoundTrip = withTests 1000 $ property do
  name <- forAll genTopicName
  filt <- forAll genTopicFilter
  mkTopicName (renderTopicName name) === Right name
  mkTopicFilter (renderTopicFilter filt) === Right filt

-- | The filter made from a name matches that name and no other.
prop_exactFilterMatchesOnlyItself :: Property
prop_exactFilterMatchesOnlyItself = withTests 1000 $ property do
  name <- forAll genTopicName
  other <- forAll genTopicName
  matches (exactFilter name) name === True
  matches (exactFilter name) other === (name == other)

-- | Appending a level keeps the name within 65,535 bytes.
prop_childTopicLimit :: Property
prop_childTopicLimit = property do
  let parent = validName (Text.replicate 65530 "a")
  level4 <- either (error . show) pure (textToTopicLevel "abcd" :: Either TopicNameError TopicLevel)
  level5 <- either (error . show) pure (textToTopicLevel "abcde" :: Either TopicNameError TopicLevel)
  fmap topicNameBytes (childTopic parent level4) === Right 65535
  childTopic parent level5 === Left (TopicNameTooLong 65536)

-- | A level has no separator, wildcard or U+0000.
prop_mkTopicLevelRejects :: Property
prop_mkTopicLevelRejects = property do
  levelOf "" === Right (TopicLevel "")
  levelOf "a/b" === Left TopicNameContainsSeparator
  levelOf "a+" === Left (TopicNameWildcard PlusNotAllowed)
  levelOf "#" === Left (TopicNameWildcard HashNotAllowed)
  levelOf "a\0b" === Left TopicNameContainsNull
  where
    levelOf :: Text -> Either TopicNameError TopicLevel
    levelOf = textToTopicLevel

-- | Appending topics is associative, and appending a level makes it the last
-- level.
prop_appendTopics :: Property
prop_appendTopics = withTests 1000 $ property do
  a <- forAll genTopicName
  b <- forAll genTopicName
  c <- forAll genTopicName
  l <- forAll genTopicLevel
  (a <> b) <> c === a <> (b <> c)
  topicLevels (a </> l) === topicLevels a <> pure l

-- | A prefix is stripped when it is a prefix of the name, and the levels left
-- are the rest of the name.
prop_stripTopicPrefix :: Property
prop_stripTopicPrefix = withTests 1000 $ property do
  p <- forAll genTopicName
  s <- forAll genTopicName
  stripTopicPrefix p (p <> s) === Just (toList (topicLevels s))
  stripTopicPrefix (p <> s) p === Nothing

-- | Stripping compares levels, not text: @a/b@ is not a prefix of @a/bc@.
prop_stripTopicPrefixLevels :: Property
prop_stripTopicPrefixLevels = property do
  stripTopicPrefix "a/b" "a/b" === Just []
  stripTopicPrefix "a" "a/b" === Just [TopicLevel "b"]
  stripTopicPrefix "a/b" "a/bc" === Nothing
  stripTopicPrefix "a/b" "a" === Nothing

-- | A filter takes a level, unless it ends in @#@, and then it takes none.
prop_childFilter :: Property
prop_childFilter = withTests 1000 $ property do
  filt <- forAll genTopicFilter
  level <- forAll (Gen.choice [pure AnyLevel, Literal <$> genTopicLevel])
  case childFilter filt level of
    Nothing -> filterMultiLevel filt === True
    Just child -> do
      filterMultiLevel child === False
      filterLevels child === filterLevels filt <> [level]

-- | The parent of a name drops its last level, and a name of one level has no
-- parent.
prop_topicParent :: Property
prop_topicParent = withTests 1000 $ property do
  name <- forAll genTopicName
  case topicParent name of
    Nothing -> length (topicLevels name) === 1
    Just parent -> topicLevels name === topicLevels parent <> pure (topicLast name)

-- | Hashing depends on the value, not on how the value was built: a name or
-- filter rendered and parsed again is equal, and hashes alike.
prop_hashRoundTrip :: Property
prop_hashRoundTrip = withTests 1000 $ property do
  name <- forAll genTopicName
  filt <- forAll genTopicFilter
  mkTopicName (renderTopicName name) === Right name
  fmap hash (mkTopicName (renderTopicName name)) === Right (hash name)
  mkTopicFilter (renderTopicFilter filt) === Right filt
  fmap hash (mkTopicFilter (renderTopicFilter filt)) === Right (hash filt)
