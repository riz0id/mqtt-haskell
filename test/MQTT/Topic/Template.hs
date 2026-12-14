{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Topic.Template".
module MQTT.Topic.Template
  ( tests,
    -- * Properties
    prop_parseRoundTrip,
    prop_parseAgreesWithMkTopicName,
    prop_sigilInsideLevelRejected,
    prop_secondHashRejected,
    prop_hashInMiddle,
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

import Network.MQTT.Topic (FilterLevel (Literal), Topic, TopicFilter (..),
                           TopicLevel (..), TopicNameError, isDollarTopic,
                           matches, mkTopicName, topicLevels)
import Network.MQTT.Topic qualified as Topic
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
      prop "secondHashRejected" prop_secondHashRejected,
      example "hashInMiddle" prop_hashInMiddle,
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
  multi <- Gen.maybe ((,) <$> genMulti <*> Gen.list (Range.linear 0 3) genLevel)
  pure Template {templateLevels = levels, templateMulti = multi}

genMulti :: Gen Multi
genMulti = Gen.choice [MultiBind <$> genHoleName, pure MultiAny]

-- | A template for a name: either all its levels, each a hole or a literal, or
-- some levels from its start and some from its end, each a hole or a literal,
-- with a named @#@ over the levels between.
genTemplateOf :: Topic -> Gen (Template, [TopicLevel], [TopicLevel])
genTemplateOf name = do
  bindMulti <- Gen.bool
  (k, m) <-
    if bindMulti
      then do
        k <- Gen.int (Range.linear 0 n)
        m <- Gen.int (Range.linear 0 (n - k))
        pure (k, m)
      else pure (n, 0)
  let front = take k levels
      middle = take (n - k - m) (drop k levels)
      back = drop (n - m) levels
  frontFlags <- Gen.list (Range.singleton k) Gen.bool
  backFlags <- Gen.list (Range.singleton m) Gen.bool
  let multi = if bindMulti then Just (MultiBind "rest", shapes k backFlags back) else Nothing
  pure
    ( Template {templateLevels = shapes 0 frontFlags front, templateMulti = multi},
      holes frontFlags front <> holes backFlags back,
      middle
    )
  where
    levels :: [TopicLevel]
    levels = toList (topicLevels name)

    n :: Int
    n = length levels

    -- Each level a hole named by its position, or a literal.
    shapes :: Int -> [Bool] -> [TopicLevel] -> [Level]
    shapes offset flags ls =
      [ if flag then Hole (Text.pack ("h" <> show i)) else Fixed (getTopicLevel level)
      | (i, flag, level) <- zip3 [offset ..] flags ls
      ]

    holes :: [Bool] -> [TopicLevel] -> [TopicLevel]
    holes flags ls = [level | (flag, level) <- zip flags ls, flag]

-- | A filter-like template for a name: each level kept, made a @+@, or replaced
-- by a random level; then optionally a bare @#@ over the rest.
genFilterTemplate :: Topic -> Gen Template
genFilterTemplate name = do
  trailing <- Gen.bool
  k <- if trailing then Gen.int (Range.linear 0 (length levels)) else pure (length levels)
  shaped <- traverse shape (take k levels)
  pure Template {templateLevels = shaped, templateMulti = if trailing then Just (MultiAny, []) else Nothing}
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

-- | The filter with the same matching behaviour as a template without holes,
-- whose @#@, if it has one, is last.
toFilter :: Template -> TopicFilter
toFilter template =
  TopicFilter
    { filterLevels = map level (templateLevels template),
      filterMultiLevel = templateMulti template == Just (MultiAny, [])
    }
  where
    level :: Level -> FilterLevel
    level (Fixed text) = Literal (TopicLevel text)
    level _            = Topic.AnyLevel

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
  let named = mkTopicName text :: Either TopicNameError Topic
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

-- | A template with two @#@ levels is rejected, whatever comes between them.
prop_secondHashRejected :: Property
prop_secondHashRejected = withTests 1000 $ property do
  firstHash <- forAll (Gen.element ["#", "#x", "#rest"])
  between <- forAll (Gen.list (Range.linear 0 2) genTopicLevel)
  secondHash <- forAll (Gen.element ["#", "#y"])
  let text = Text.intercalate "/" ([firstHash] <> map getTopicLevel between <> [secondHash])
  parseTemplate text === Left TemplateSecondHash

-- | A @#@ before other levels takes the levels between those at the start and
-- those at the end, possibly none.
prop_hashInMiddle :: Property
prop_hashInMiddle = property do
  let template = templateOf "a/#rest/+x/z"
  template === Template [Fixed "a"] (Just (MultiBind "rest", [Hole "x", Fixed "z"]))
  matchTemplate template (topicNameOf "a/p/q/v/z") === Just ([TopicLevel "v"], [TopicLevel "p", TopicLevel "q"])
  matchTemplate template (topicNameOf "a/v/z") === Just ([TopicLevel "v"], [])
  matchTemplate template (topicNameOf "v/z") === Nothing
  matchTemplate template (topicNameOf "a/p/v/y") === Nothing
  fillTemplate template [TopicLevel "v"] [TopicLevel "p"] === Just (topicNameOf "a/p/v/z")

-- Match and fill -------------------------------------------------------------

-- | Matching a name with a template taken from it gives back the holes and
-- the levels of the named @#@, and filling with those gives the name again.
prop_matchFill :: Property
prop_matchFill = withTests 1000 $ property do
  name <- forAll genTopicName
  (template, holes, middle) <- forAll (genTemplateOf name)
  cover 5 "levels after the #" (maybe False (not . null . snd) (templateMulti template))
  matchTemplate template name === Just (holes, middle)
  fillTemplate template holes middle === Just name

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
  let template = templateOf "+/x"
      name = topicNameOf "$SYS/x"
  isJust (matchTemplate template name) === True
  matches (toFilter template) name === False

-- | The template of a text that is known to parse.
templateOf :: Text -> Template
templateOf = either (error . show) id . parseTemplate

-- | The topic name of a text that is known to be valid.
topicNameOf :: Text -> Topic
topicNameOf = either (error . show) id . mkTopicName

-- Check -----------------------------------------------------------------------

-- | A template is an expression when it has no bare wildcard, and a level
-- besides its @#@.
prop_checkExpression :: Property
prop_checkExpression = withTests 1000 $ property do
  template <- forAll genTemplate
  let levels = templateLevels template <> maybe [] snd (templateMulti template)
      bad =
        Wildcard `elem` levels
          || fmap fst (templateMulti template) == Just MultiAny
          || null levels
  isLeft (checkExpression template) === bad

-- | A template is a pattern when no name is bound twice.
prop_checkPattern :: Property
prop_checkPattern = withTests 1000 $ property do
  template <- forAll genTemplate
  let levels = templateLevels template <> maybe [] snd (templateMulti template)
      names = [name | Hole name <- levels] <> [name | Just (MultiBind name, _) <- [templateMulti template]]
      repeated = any (\name -> length (filter (== name) names) > 1) names
  isLeft (checkPattern template) === repeated
