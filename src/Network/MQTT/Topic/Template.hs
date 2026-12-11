{-# LANGUAGE OverloadedStrings #-}

-- | Templates for topic names, the text read by the 'Network.MQTT.Topic.TH.topic'
-- quasi-quoter. A level @+name@ takes one level and @#name@ takes the levels
-- after it; bare @+@ and @#@ take a level or the rest without a name. Neither
-- @+@ nor @#@ may appear in a topic name, so these forms cannot be confused
-- with a literal level.
module Network.MQTT.Topic.Template
  ( -- * Template
    Template (..),
    Level (..),
    Tail (..),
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
  )
where

import Control.Monad (guard, unless, when)
import Data.Bifunctor (first)
import Data.Char (isAsciiLower, isAsciiUpper, isDigit)
import Data.List.NonEmpty qualified as NonEmpty
import Data.Text (Text)
import Data.Text qualified as Text
import Language.Haskell.TH.Syntax (Lift)

import Network.MQTT.Topic (TopicLevel (..), TopicName (..), TopicNameError, mkTopicLevel)

-- Template --------------------------------------------------------------------

-- | A topic name with holes. The levels come before the tail, if there is one.
data Template = Template
  { templateLevels :: [Level]
  , templateTail :: Maybe Tail
  }
  deriving stock (Eq, Lift, Show)

-- | One level of a template.
data Level
  = Fixed Text
    -- ^ a literal level, which must match exactly
  | Hole Text
    -- ^ @+name@, which takes one level and binds it to @name@
  | Wildcard
    -- ^ @+@, which takes one level and binds nothing
  deriving stock (Eq, Lift, Show)

-- | The end of a template: the levels after the last named level.
data Tail
  = TailBind Text
    -- ^ @#name@, which takes the remaining levels, possibly none
  | TailAny
    -- ^ @#@, which takes the remaining levels and binds nothing
  deriving stock (Eq, Lift, Show)

-- TemplateError ---------------------------------------------------------------

-- | The reason a 'Text' is not a template.
data TemplateError
  = TemplateEmpty
    -- ^ the text has no characters
  | TemplateInvalidLevel TopicNameError
    -- ^ a literal level is not a valid topic level
  | TemplateSigilNotWhole Text
    -- ^ a @+@ or @#@ shares a level with other characters
  | TemplateHashNotLast
    -- ^ a @#@ is followed by another level
  | TemplateBadHoleName Text
    -- ^ a name after @+@ or @#@ is not a Haskell variable name
  | TemplateDuplicateHole Text
    -- ^ a name is bound twice in a pattern
  | TemplateExpressionWildcard
    -- ^ a bare @+@ or @#@ in an expression, which has no value to supply
  | TemplateExpressionNoLevel
    -- ^ an expression with no level before its tail, which would be empty
  deriving stock (Eq, Show)

-- | Parse the text of a template. The text is split on @/@; each piece is a
-- literal, a hole or a tail, as described on 'Template'.
parseTemplate :: Text -> Either TemplateError Template
parseTemplate text = do
  when (Text.null text) (Left TemplateEmpty)
  go (Text.splitOn "/" text)
  where
    go :: [Text] -> Either TemplateError Template
    go [] = pure (Template [] Nothing)
    go (piece : rest)
      | Just name <- Text.stripPrefix "#" piece = do
          unless (null rest) (Left TemplateHashNotLast)
          tailOf name
      | otherwise = do
          level <- levelOf piece
          template <- go rest
          pure template {templateLevels = level : templateLevels template}

    tailOf :: Text -> Either TemplateError Template
    tailOf name
      | Text.null name = pure (Template [] (Just TailAny))
      | otherwise = do
          binder <- holeName name
          pure (Template [] (Just (TailBind binder)))

    levelOf :: Text -> Either TemplateError Level
    levelOf piece
      | piece == "+" = pure Wildcard
      | Just name <- Text.stripPrefix "+" piece = Hole <$> holeName name
      | Text.any (`elem` ['+', '#']) piece = Left (TemplateSigilNotWhole piece)
      | otherwise = literalLevel piece

literalLevel :: Text -> Either TemplateError Level
literalLevel piece = case mkTopicLevel piece of
  Left err -> Left (TemplateInvalidLevel err)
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
      Nothing -> False

    isNameChar :: Char -> Bool
    isNameChar c = isAsciiLower c || isAsciiUpper c || isDigit c || c `elem` ['_', '\'']

-- Check -----------------------------------------------------------------------

-- | Whether a template can be a pattern: every name is bound at most once.
checkPattern :: Template -> Either TemplateError ()
checkPattern template =
  case [name | name <- names, length (filter (== name) names) > 1] of
    name : _ -> Left (TemplateDuplicateHole name)
    [] -> pure ()
  where
    names :: [Text]
    names = [name | Hole name <- templateLevels template] <> [name | Just (TailBind name) <- [templateTail template]]

-- | Whether a template can be an expression: it has no bare wildcard, and it
-- has a level before its tail, so the topic it builds is not empty.
checkExpression :: Template -> Either TemplateError ()
checkExpression template = do
  when (Wildcard `elem` levels || templateTail template == Just TailAny) (Left TemplateExpressionWildcard)
  when (null levels) (Left TemplateExpressionNoLevel)
  where
    levels :: [Level]
    levels = templateLevels template

-- Match and fill -------------------------------------------------------------

-- | Match a topic name against a template. The result gives the values of the
-- holes, in the order they appear, and the levels taken by a named tail
-- (empty without one). Matching is structural: the @$@ rule of subscriptions
-- does not apply.
matchTemplate :: Template -> TopicName -> Maybe ([TopicLevel], [TopicLevel])
matchTemplate template name = go (templateLevels template) (NonEmpty.toList (topicLevels name))
  where
    go :: [Level] -> [TopicLevel] -> Maybe ([TopicLevel], [TopicLevel])
    go [] levels = case templateTail template of
      Nothing -> if null levels then Just ([], []) else Nothing
      Just TailAny -> Just ([], [])
      Just (TailBind _) -> Just ([], levels)
    go (Fixed text : levelsT) (level : levels)
      | getTopicLevel level == text = go levelsT levels
    go (Wildcard : levelsT) (_ : levels) = go levelsT levels
    go (Hole _ : levelsT) (level : levels) = first (level :) <$> go levelsT levels
    go _ _ = Nothing

-- | Build a topic name from the values of the holes, in the order
-- 'matchTemplate' gives them, and the levels of a named tail. 'Nothing' if the
-- counts disagree with the template, or if the name would have no level.
fillTemplate :: Template -> [TopicLevel] -> [TopicLevel] -> Maybe TopicName
fillTemplate template holes rest = do
  (levels, remaining) <- fill (templateLevels template) holes
  guard (null remaining && (bindsTail || null rest))
  TopicName <$> NonEmpty.nonEmpty (levels <> tailLevels)
  where
    bindsTail :: Bool
    bindsTail = case templateTail template of
      Just (TailBind _) -> True
      _ -> False

    tailLevels :: [TopicLevel]
    tailLevels = if bindsTail then rest else []

    fill :: [Level] -> [TopicLevel] -> Maybe ([TopicLevel], [TopicLevel])
    fill [] values = pure ([], values)
    fill (Fixed text : levelsT) values = first (TopicLevel text :) <$> fill levelsT values
    fill (Hole _ : levelsT) (value : values) = first (value :) <$> fill levelsT values
    fill _ _ = Nothing

-- | The text of a template, the inverse of 'parseTemplate'.
renderTemplate :: Template -> Text
renderTemplate template = Text.intercalate "/" (map renderLevel (templateLevels template) <> renderTail)
  where
    renderLevel :: Level -> Text
    renderLevel (Fixed text) = text
    renderLevel (Hole name) = "+" <> name
    renderLevel Wildcard = "+"

    renderTail :: [Text]
    renderTail = case templateTail template of
      Nothing -> []
      Just TailAny -> ["#"]
      Just (TailBind name) -> ["#" <> name]
