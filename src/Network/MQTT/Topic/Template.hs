{-# LANGUAGE OverloadedStrings #-}

-- | Templates for topic names, the text read by the 'Network.MQTT.Topic.TH.topic'
-- quasi-quoter. A level @+name@ takes one level and @#name@ takes any number of
-- levels, possibly none; bare @+@ and @#@ take a level or levels without a
-- name. A template has at most one @#@, which may come anywhere in it: the
-- levels around it are matched from each end of a name, and the @#@ takes the
-- levels between them. Neither @+@ nor @#@ may appear in a topic name, so these
-- forms cannot be confused with a literal level.
module Network.MQTT.Topic.Template
  ( -- * Template
    Template (..),
    Level (..),
    Multi (..),
    -- ** Parse and render
    TemplateError (..),
    parseTemplate,
    renderTemplate,
    -- ** Check
    checkPattern,
    checkExpression,
    -- ** Match and fill
    matchTemplate,
    fillTemplate,
    ToTopicLevels (..),
  )
where

import Control.DeepSeq (NFData)
import Control.Monad (guard, unless, when)
import Data.Bifunctor (first)
import Data.Char (isAsciiLower, isAsciiUpper, isDigit)
import Data.Data (Data)
import Data.List.NonEmpty qualified as NonEmpty
import Data.Text (Text)
import Data.Text qualified as Text
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)

import Network.MQTT.Topic (Topic (..), TopicLevel (..), TopicNameError,
                           textToTopicLevel)

-- Template --------------------------------------------------------------------

-- | A topic name with holes: the levels before its @#@, if it has one, then the
-- @#@ and the levels after it.
data Template = Template
  { templateLevels :: [Level]
    -- ^ the levels before the @#@, or all the levels without one
  , templateMulti  :: Maybe (Multi, [Level])
    -- ^ the @#@ and the levels after it
  }
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | One level of a template.
data Level
  = Fixed Text
    -- ^ a literal level, which must match exactly
  | Hole Text
    -- ^ @+name@, which takes one level and binds it to @name@
  | Wildcard
    -- ^ @+@, which takes one level and binds nothing
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | The @#@ of a template, which takes any number of levels, possibly none.
data Multi
  = MultiBind Text
    -- ^ @#name@, which binds the levels it takes to @name@
  | MultiAny
    -- ^ @#@, which binds nothing
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- TemplateError ---------------------------------------------------------------

-- | The reason a 'Text' is not a template.
data TemplateError
  = TemplateEmpty
    -- ^ the text has no characters
  | TemplateInvalidLevel TopicNameError
    -- ^ a literal level is not a valid topic level
  | TemplateSigilNotWhole Text
    -- ^ a @+@ or @#@ shares a level with other characters
  | TemplateSecondHash
    -- ^ the text has more than one @#@
  | TemplateBadHoleName Text
    -- ^ a name after @+@ or @#@ is not a Haskell variable name
  | TemplateDuplicateHole Text
    -- ^ a name is bound twice in a pattern
  | TemplateExpressionWildcard
    -- ^ a bare @+@ or @#@ in an expression, which has no value to supply
  | TemplateExpressionNoLevel
    -- ^ an expression with no level besides its @#@, which could be empty
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

-- | Parse the text of a template. The text is split on @/@; each piece is a
-- literal, a hole or a @#@, as described on 'Template'.
parseTemplate :: Text -> Either TemplateError Template
parseTemplate text = do
  when (Text.null text) (Left TemplateEmpty)
  go (Text.splitOn "/" text)
  where
    go :: [Text] -> Either TemplateError Template
    go [] = pure (Template [] Nothing)
    go (piece : rest)
      | Just name <- Text.stripPrefix "#" piece = do
          multi <- multiOf name
          after <- traverse afterHash rest
          pure (Template [] (Just (multi, after)))
      | otherwise = do
          level <- levelOf piece
          template <- go rest
          pure template {templateLevels = level : templateLevels template}

    multiOf :: Text -> Either TemplateError Multi
    multiOf name
      | Text.null name = pure MultiAny
      | otherwise = MultiBind <$> holeName name

    -- A piece after the @#@, which cannot be another @#@.
    afterHash :: Text -> Either TemplateError Level
    afterHash piece
      | "#" `Text.isPrefixOf` piece = Left TemplateSecondHash
      | otherwise = levelOf piece

    levelOf :: Text -> Either TemplateError Level
    levelOf piece
      | piece == "+" = pure Wildcard
      | Just name <- Text.stripPrefix "+" piece = Hole <$> holeName name
      | Text.any (`elem` ['+', '#']) piece = Left (TemplateSigilNotWhole piece)
      | otherwise = literalLevel piece

literalLevel :: Text -> Either TemplateError Level
literalLevel piece = case textToTopicLevel piece of
  Left err    -> Left (TemplateInvalidLevel err)
  Right level -> pure (Fixed (getTopicLevel level))

-- A name is a Haskell variable name: a lower-case letter or @_@, then letters,
-- digits, @_@ or @'@.
holeName :: Text -> Either TemplateError Text
holeName name = do
  unless (validStart && Text.all isNameChar (Text.drop 1 name)) (Left (TemplateBadHoleName name))
  pure name
  where
    validStart :: Bool
    validStart = case Text.uncons name of
      Just (c, _) -> c == '_' || isAsciiLower c
      Nothing     -> False

    isNameChar :: Char -> Bool
    isNameChar c = isAsciiLower c || isAsciiUpper c || isDigit c || c `elem` ['_', '\'']

-- | The levels of a template other than its @#@: those before it, then those
-- after it.
singleLevels :: Template -> [Level]
singleLevels template = templateLevels template <> maybe [] snd (templateMulti template)

-- Check -----------------------------------------------------------------------

-- | Whether a template can be a pattern: every name is bound at most once.
checkPattern :: Template -> Either TemplateError ()
checkPattern template =
  case [name | name <- names, length (filter (== name) names) > 1] of
    name : _ -> Left (TemplateDuplicateHole name)
    []       -> pure ()
  where
    names :: [Text]
    names = [name | Hole name <- singleLevels template] <> [name | Just (MultiBind name, _) <- [templateMulti template]]

-- | Whether a template can be an expression: it has no bare wildcard, and it
-- has a level besides its @#@, so the topic it builds is not empty.
checkExpression :: Template -> Either TemplateError ()
checkExpression template = do
  when (Wildcard `elem` levels || bareHash) (Left TemplateExpressionWildcard)
  when (null levels) (Left TemplateExpressionNoLevel)
  where
    levels :: [Level]
    levels = singleLevels template

    bareHash :: Bool
    bareHash = case templateMulti template of
      Just (MultiAny, _) -> True
      _                  -> False

-- Match and fill -------------------------------------------------------------

-- | Match a topic name against a template. The result gives the values of the
-- holes, in the order they appear, and the levels taken by a named @#@ (empty
-- without one). The levels before the @#@ match the start of the name, those
-- after it match the end, and the @#@ takes the levels between. Matching is
-- structural: the @$@ rule of subscriptions does not apply.
matchTemplate :: Template -> Topic -> Maybe ([TopicLevel], [TopicLevel])
matchTemplate template name = case templateMulti template of
  Nothing -> (, []) <$> matchLevels before levels
  Just (multi, after) -> do
    let middleCount = length levels - length before - length after
    guard (middleCount >= 0)
    let (front, rest) = splitAt (length before) levels
        (middle, back) = splitAt middleCount rest
    frontHoles <- matchLevels before front
    backHoles <- matchLevels after back
    pure (frontHoles <> backHoles, case multi of MultiBind _ -> middle; MultiAny -> [])
  where
    before :: [Level]
    before = templateLevels template

    levels :: [TopicLevel]
    levels = NonEmpty.toList (topicLevels name)

-- The values of the holes, if the levels match the template's levels one for
-- one.
matchLevels :: [Level] -> [TopicLevel] -> Maybe [TopicLevel]
matchLevels [] [] = Just []
matchLevels (Fixed text : shapes) (level : levels)
  | getTopicLevel level == text = matchLevels shapes levels
matchLevels (Wildcard : shapes) (_ : levels) = matchLevels shapes levels
matchLevels (Hole _ : shapes) (level : levels) = (level :) <$> matchLevels shapes levels
matchLevels _ _ = Nothing

-- | Build a topic name from the values of the holes, in the order
-- 'matchTemplate' gives them, and the levels for a named @#@. 'Nothing' if the
-- counts disagree with the template, or if the name would have no level.
fillTemplate :: Template -> [TopicLevel] -> [TopicLevel] -> Maybe Topic
fillTemplate template holes middle = do
  (front, holesAfter) <- fill (templateLevels template) holes
  (back, remaining) <- fill after holesAfter
  guard (null remaining && (bindsMulti || null middle))
  Topic <$> NonEmpty.nonEmpty (front <> middle <> back)
  where
    after :: [Level]
    after = maybe [] snd (templateMulti template)

    bindsMulti :: Bool
    bindsMulti = case templateMulti template of
      Just (MultiBind _, _) -> True
      _                     -> False

    fill :: [Level] -> [TopicLevel] -> Maybe ([TopicLevel], [TopicLevel])
    fill [] values = pure ([], values)
    fill (Fixed text : levelsT) values = first (TopicLevel text :) <$> fill levelsT values
    fill (Hole _ : levelsT) (value : values) = first (value :) <$> fill levelsT values
    fill _ _ = Nothing

-- | The values a named @#@ takes in an expression: a list of levels, as a
-- pattern binds it, or a topic name.
class ToTopicLevels a where
  -- | The levels, in order.
  toTopicLevels :: a -> [TopicLevel]

instance ToTopicLevels [TopicLevel] where
  toTopicLevels = id

instance ToTopicLevels Topic where
  toTopicLevels = NonEmpty.toList . topicLevels

-- | The text of a template, the inverse of 'parseTemplate'.
renderTemplate :: Template -> Text
renderTemplate template =
  Text.intercalate "/" (map renderLevel (templateLevels template) <> renderMulti)
  where
    renderLevel :: Level -> Text
    renderLevel (Fixed text) = text
    renderLevel (Hole name)  = "+" <> name
    renderLevel Wildcard     = "+"

    renderMulti :: [Text]
    renderMulti = case templateMulti template of
      Nothing             -> []
      Just (multi, after) -> hash multi : map renderLevel after

    hash :: Multi -> Text
    hash (MultiBind name) = "#" <> name
    hash MultiAny         = "#"
