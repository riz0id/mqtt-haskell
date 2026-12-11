{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Topic.Template".
module MQTT.Topic.Template
  ( tests,
    -- * Properties
    prop_parseRoundTrip,
    prop_parseAgreesWithMkTopicName,
    prop_sigilInsideLevelRejected,
    prop_hashNotLastRejected,
    prop_matchFill,
    prop_wildcardsMatchLikeFilter,
    prop_dollarStructural,
    prop_checkExpression,
    prop_checkPattern,
  )
where

import Data.Either (isLeft)
import Data.Foldable (toList)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Text qualified as Text
import Hedgehog (Gen, Property, cover, forAll, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Test.Tasty (TestTree)

import Network.MQTT.Topic qualified as Topic
import Network.MQTT.Topic
  ( FilterLevel (Literal),
    TopicFilter (..),
    TopicLevel (..),
    TopicName,
    TopicNameError,
    isDollarTopic,
    matches,
    mkTopicName,
    topicLevels,
  )
import Network.MQTT.Topic.Template
import Test.Gen.Topic (genFilterish, genTopicLevel, genTopicName)
import Test.Tree (example, prop, stages)

--------------------------------------------------------------------------------

-- | The properties check that templates parse and render back, that they
-- agree with the topic name validator, and that matching and filling are
-- inverse and match as filters do.
tests :: TestTree
tests =
  stages
    "Topic.Template"
    [ prop "parseRoundTrip" prop_parseRoundTrip,
      prop "parseAgreesWithMkTopicName" prop_parseAgreesWithMkTopicName,
      prop "sigilInsideLevelRejected" prop_sigilInsideLevelRejected,
      prop "hashNotLastRejected" prop_hashNotLastRejected,
      prop "matchFill" prop_matchFill,
      prop "wildcardsMatchLikeFilter" prop_wildcardsMatchLikeFilter,
      example "dollarStructural" prop_dollarStructural,
      prop "checkExpression" prop_checkExpression,
      prop "checkPattern" prop_checkPattern
    ]

-- Generators ------------------------------------------------------------------

genHoleName :: Gen Text
genHoleName = Gen.element ["a", "room", "x'", "_y", "dev2"]

genLevel :: Gen Level
genLevel = Gen.choice [Fixed . getTopicLevel <$> genTopicLevel, Hole <$> genHoleName, pure Wildcard]

-- | Any template that renders to a non-empty text, so that it can be parsed.
genTemplate :: Gen Template
genTemplate = Gen.filter (not . Text.null . renderTemplate) do
  levels <- Gen.list (Range.linear 0 4) genLevel
  tailPart <- Gen.choice [pure Nothing, Just . TailBind <$> genHoleName, pure (Just TailAny)]
  pure Template {templateLevels = levels, templateTail = tailPart}

-- | A template for a name: a prefix of its levels, each a hole or a literal,
-- then either the whole name with no tail, or a named tail over the rest.
genTemplateOf :: TopicName -> Gen (Template, [TopicLevel], [TopicLevel])
genTemplateOf name = do
  bindTail <- Gen.bool
  k <- if bindTail then Gen.int (Range.linear 0 (length levels)) else pure (length levels)
  flags <- Gen.list (Range.singleton k) Gen.bool
  let prefix = take k levels
      shapes =
        [ if flag then Hole (Text.pack ("h" <> show i)) else Fixed (getTopicLevel level)
        | (i, flag, level) <- zip3 [0 :: Int ..] flags prefix
        ]
      holes = [level | (flag, level) <- zip flags prefix, flag]
      tailPart = if bindTail then Just (TailBind "rest") else Nothing
      tailLevels = if bindTail then drop k levels else []
  pure (Template {templateLevels = shapes, templateTail = tailPart}, holes, tailLevels)
  where
    levels :: [TopicLevel]
    levels = toList (topicLevels name)

-- | A filter-like template for a name: each level kept, made a @+@, or replaced
-- by a random level; then optionally a bare @#@ over the rest.
genFilterTemplate :: TopicName -> Gen Template
genFilterTemplate name = do
  trailing <- Gen.bool
  k <- if trailing then Gen.int (Range.linear 0 (length levels)) else pure (length levels)
  shaped <- traverse shape (take k levels)
  pure Template {templateLevels = shaped, templateTail = if trailing then Just TailAny else Nothing}
  where
    levels :: [TopicLevel]
    levels = toList (topicLevels name)

    shape :: TopicLevel -> Gen Level
    shape level =
      Gen.choice
        [ pure (Fixed (getTopicLevel level)),
          pure Wildcard,
          Fixed . getTopicLevel <$> genTopicLevel
        ]

-- | The filter with the same matching behaviour as a template without holes.
toFilter :: Template -> TopicFilter
toFilter template =
  TopicFilter
    { filterLevels = map level (templateLevels template),
      filterMultiLevel = templateTail template == Just TailAny
    }
  where
    level :: Level -> FilterLevel
    level (Fixed text) = Literal (TopicLevel text)
    level _ = Topic.AnyLevel

-- Parse -----------------------------------------------------------------------

-- | A template that renders to a text parses back to the same template.
prop_parseRoundTrip :: Property
prop_parseRoundTrip = withTests 1000 $ property do
  template <- forAll genTemplate
  parseTemplate (renderTemplate template) === Right template

-- | For text with no wildcard, parsing succeeds exactly when the topic name
-- validator does, and the literal levels are the name's levels.
prop_parseAgreesWithMkTopicName :: Property
prop_parseAgreesWithMkTopicName = withTests 1000 $ property do
  text <- forAll (Text.filter (`notElem` ['+', '#']) <$> genFilterish)
  let named = mkTopicName text :: Either TopicNameError TopicName
  cover 20 "valid" (not (isLeft named))
  isLeft (parseTemplate text) === isLeft named
  case (parseTemplate text, named) of
    (Right template, Right name) -> templateLevels template === map (Fixed . getTopicLevel) (toList (topicLevels name))
    _ -> pure ()

-- | A wildcard inside a level, which is not the level's first character, is
-- rejected.
prop_sigilInsideLevelRejected :: Property
prop_sigilInsideLevelRejected = withTests 1000 $ property do
  before <- forAll (Gen.text (Range.linear 1 4) (Gen.element ['a', 'b', '9']))
  sigil <- forAll (Gen.element ["+", "#"])
  after <- forAll (Gen.text (Range.linear 0 3) (Gen.element ['a', 'z']))
  isLeft (parseTemplate ("a/" <> before <> sigil <> after <> "/b")) === True

-- | A @#@ tail followed by another level is rejected.
prop_hashNotLastRejected :: Property
prop_hashNotLastRejected = withTests 1000 $ property do
  tailText <- forAll (Gen.element ["#", "#x", "#rest"])
  level <- forAll genTopicLevel
  isLeft (parseTemplate (tailText <> "/" <> getTopicLevel level)) === True

-- Match and fill -------------------------------------------------------------

-- | Matching a name with a template taken from it gives back the holes and
-- the named tail, and filling with those gives the name again.
prop_matchFill :: Property
prop_matchFill = withTests 1000 $ property do
  name <- forAll genTopicName
  (template, holes, tailLevels) <- forAll (genTemplateOf name)
  matchTemplate template name === Just (holes, tailLevels)
  fillTemplate template holes tailLevels === Just name

-- | On a name that does not begin with @$@, a template without holes matches
-- exactly when the filter with the same levels does.
prop_wildcardsMatchLikeFilter :: Property
prop_wildcardsMatchLikeFilter = withTests 1000 $ property do
  name <- forAll (Gen.filter (not . isDollarTopic) genTopicName)
  template <- forAll (genFilterTemplate name)
  let want = matches (toFilter template) name
  cover 20 "matches" want
  cover 20 "does not match" (not want)
  isJust (matchTemplate template name) === want

-- | A wildcard first level matches a @$@ name in a template, unlike a filter.
prop_dollarStructural :: Property
prop_dollarStructural = property do
  let template = parsed "+/x"
      name = named "$SYS/x"
  isJust (matchTemplate template name) === True
  matches (toFilter template) name === False
  where
    parsed :: Text -> Template
    parsed = either (error . show) id . parseTemplate

    named :: Text -> TopicName
    named = either (error . show) id . mkTopicName

-- Check -----------------------------------------------------------------------

-- | A template is an expression when it has no bare wildcard, and a level
-- before its tail.
prop_checkExpression :: Property
prop_checkExpression = withTests 1000 $ property do
  template <- forAll genTemplate
  let bad =
        Wildcard `elem` templateLevels template
          || templateTail template == Just TailAny
          || null (templateLevels template)
  isLeft (checkExpression template) === bad

-- | A template is a pattern when no name is bound twice.
prop_checkPattern :: Property
prop_checkPattern = withTests 1000 $ property do
  template <- forAll genTemplate
  let names = [name | Hole name <- templateLevels template] <> [name | Just (TailBind name) <- [templateTail template]]
      repeated = any (\name -> length (filter (== name) names) > 1) names
  isLeft (checkPattern template) === repeated
