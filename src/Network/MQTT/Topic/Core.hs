module Network.MQTT.Topic.Core
  ( -- * TopicLevel
    TopicLevel (..),
    textToTopicLevel,
    -- * Topic
    Topic (..),
    mkTopicName,
    renderTopicName,
    -- * TopicFilter
    TopicFilter (..),
    FilterLevel (..),
    mkTopicFilter,
    renderTopicFilter,
    -- * Errors
    TopicNameError (..),
    TopicFilterError (..)
  )
where

import Control.DeepSeq (NFData)
import Control.Monad (when)
import Control.Monad.Except (MonadError (..))

import Data.Bifunctor (first)
import Data.Data (Data)
import Data.Hashable (Hashable)
import Data.List.NonEmpty (NonEmpty (..), (<|))
import Data.List.NonEmpty qualified as NonEmpty
import Data.String (IsString (..))
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Foreign (lengthWord8)

import GHC.Generics (Generic)

import Language.Haskell.TH.Syntax (Lift)

-- TopicLevel ------------------------------------------------------------------

-- | TODO: docs
newtype TopicLevel = TopicLevel
  { getTopicLevel :: Text }
  deriving newtype (Eq, Hashable, Ord, Show)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- TopicLevel - Basic Operations -----------------------------------------------

-- | Construct a 'TopicLevel' from a 'Text' with validation.
--
-- @since 1.0.0
textToTopicLevel :: MonadError TopicNameError m => Text -> m TopicLevel
textToTopicLevel text = do
  when (Text.any (== '\0') text) (throwError TopicNameContainsNull)
  when (Text.any (== '/') text) (throwError TopicNameContainsSeparator)
  when (Text.any (\c -> c == '+' || c == '#') text) (throwError TopicNameContainsWildcard)
  pure TopicLevel { getTopicLevel = text }

-- Topic -----------------------------------------------------------------------

-- | Topic name: a non-empty sequence of levels, with no wildcards (v3 §4.7.3).
newtype Topic = Topic
  { topicLevels :: NonEmpty TopicLevel }
  deriving newtype (Eq, Hashable, Ord)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | Parse a literal. An invalid literal is an 'error', since 'fromString' cannot
-- report one; use 'mkTopicName' to check text at run time.
--
-- @since 1.0.0
instance IsString Topic where
  fromString = either (error . show) id . mkTopicName . Text.pack

-- | Join two topic names, the levels of the second after those of the first.
-- The result is not checked against the 65,535-byte limit, which the encoder
-- checks when the topic is sent.
--
-- @since 1.0.0
instance Semigroup Topic where
  Topic a <> Topic b = Topic (a <> b)

instance Show Topic where
  showsPrec d = showsPrec d . renderTopicName

-- Topic - Basic Operations ----------------------------------------------------

-- | Validate a topic name. It must be non-empty, contain no U+0000 and no
-- wildcard character, and encode to at most 65,535 bytes of UTF-8 (v3 §4.7.3;
-- v5 MQTT-4.7.3-1 to MQTT-4.7.3-3, MQTT-3.3.2-2).
mkTopicName :: MonadError TopicNameError m => Text -> m Topic
mkTopicName text = do
  when (Text.null text) (throwError TopicNameEmpty)
  when (Text.any (== '\0') text) (throwError TopicNameContainsNull)
  when (len > 65535) (throwError (TopicNameTooLong len))
  when (Text.any invalidChar text) (throwError TopicNameContainsWildcard)
  levels <- traverse textToTopicLevel (splitLevels text)
  pure Topic { topicLevels = levels }
  where
    len :: Int
    len = lengthWord8 text

    invalidChar :: Char -> Bool
    invalidChar c = c == '+' || c == '#'

-- | The text of a topic name, with its levels joined by @/@.
renderTopicName :: Topic -> Text
renderTopicName = joinLevels . map getTopicLevel . NonEmpty.toList . topicLevels

-- TopicFilter -----------------------------------------------------------------

-- | One level of a topic filter: either a literal level, or @+@.
data FilterLevel
  = Literal TopicLevel
    -- ^ a level that must match exactly
  | AnyLevel
    -- ^ @+@, which matches any one level
  deriving stock (Data, Eq, Generic, Lift, Ord, Show)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable FilterLevel

-- | Topic filter, which may contain @+@ and @#@ (v3 §4.7.1). The @#@, when
-- present, is the last level and is stored as 'filterMultiLevel'.
data TopicFilter = TopicFilter
  { filterLevels :: [FilterLevel]
    -- ^ the levels before any trailing @#@
  , filterMultiLevel :: Bool
    -- ^ whether the filter ends with @#@
  }
  deriving stock (Data, Eq, Generic, Lift, Ord)
  deriving anyclass (NFData)

-- | @since 1.0.0
instance Hashable TopicFilter

instance Show TopicFilter where
  showsPrec d = showsPrec d . renderTopicFilter

-- | Parse a literal. An invalid literal is an 'error', since 'fromString' cannot
-- report one; use 'mkTopicFilter' to check text at run time.
--
-- @since 1.0.0
instance IsString TopicFilter where
  fromString = either (error . show) id . mkTopicFilter . Text.pack

-- TopicFilter - Basic Operations ----------------------------------------------

-- | Validate a topic filter. It must be non-empty, contain no U+0000, and
-- encode to at most 65,535 bytes of UTF-8. @+@ must occupy a whole level, and
-- @#@ must occupy a whole level and be the last one (v3 §4.7.1; v5
-- MQTT-4.7.1-1, MQTT-4.7.1-2, MQTT-4.7.3-1 to MQTT-4.7.3-3).
mkTopicFilter :: MonadError TopicFilterError m => Text -> m TopicFilter
mkTopicFilter txt = do
  when (Text.null txt) (throwError TopicFilterEmpty)
  when (Text.any (== '\0') txt) (throwError TopicFilterContainsNull)
  when (len > 65535) (throwError (TopicFilterTooLong len))
  checkLevels texts
  pure (uncurry TopicFilter (filterShape texts))
  where
    len :: Int
    len = lengthWord8 txt

    texts :: [Text]
    texts = Text.splitOn (Text.singleton '/') txt

    checkLevels :: MonadError TopicFilterError n => [Text] -> n ()
    checkLevels [] = pure ()
    checkLevels (level : rest) = do
      when (Text.any (== '+') level && level /= Text.singleton '+')
        (throwError TopicFilterPlusNotWholeLevel)
      when (Text.any (== '#') level && level /= Text.singleton '#')
        (throwError TopicFilterHashNotWholeLevel)
      when (level == Text.singleton '#' && not (null rest))
        (throwError TopicFilterHashNotLast)
      checkLevels rest

    -- The levels of a checked filter, and whether the last one is @#@.
    filterShape :: [Text] -> ([FilterLevel], Bool)
    filterShape [] = ([], False)
    filterShape [level]
      | level == Text.singleton '#' = ([], True)
    filterShape (level : rest) = first (levelOf level :) (filterShape rest)

    levelOf :: Text -> FilterLevel
    levelOf level
      | level == Text.singleton '+' = AnyLevel
      | otherwise = Literal (TopicLevel level)

-- | The text of a topic filter, with its levels joined by @/@.
renderTopicFilter :: TopicFilter -> Text
renderTopicFilter filt = joinLevels (map render (filterLevels filt) <> hash)
  where
    render :: FilterLevel -> Text
    render (Literal level) = getTopicLevel level
    render AnyLevel = Text.singleton '+'

    hash :: [Text]
    hash
      | filterMultiLevel filt = [Text.singleton '#']
      | otherwise = []

-- Helpers ---------------------------------------------------------------------

-- Split on @/@, keeping empty levels. The result is never empty.
splitLevels :: Text -> NonEmpty Text
splitLevels text = case Text.breakOn (Text.singleton '/') text of
  (level, rest)
    | Text.null rest -> level :| []
    | otherwise -> level <| splitLevels (Text.drop 1 rest)

joinLevels :: [Text] -> Text
joinLevels = Text.intercalate (Text.singleton '/')

-- TopicNameError --------------------------------------------------------------

-- | The reason a 'Text' is not a valid topic name.
data TopicNameError
  = TopicNameEmpty
    -- ^ the name has no characters
  | TopicNameContainsNull
    -- ^ the name contains U+0000
  | TopicNameTooLong Int
    -- ^ the UTF-8 encoding is over 65,535 bytes; carries the actual length
  | TopicNameContainsWildcard
    -- ^ the name contains @+@ or @#@
  | TopicNameContainsSeparator
    -- ^ a level contains @/@
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- TopicFilterError ------------------------------------------------------------

-- | The reason a 'Text' is not a valid topic filter.
data TopicFilterError
  = TopicFilterEmpty
    -- ^ the filter has no characters
  | TopicFilterContainsNull
    -- ^ the filter contains U+0000
  | TopicFilterTooLong Int
    -- ^ the UTF-8 encoding is over 65,535 bytes; carries the actual length
  | TopicFilterPlusNotWholeLevel
    -- ^ a @+@ shares a level with other characters
  | TopicFilterHashNotWholeLevel
    -- ^ a @#@ shares a level with other characters
  | TopicFilterHashNotLast
    -- ^ a @#@ level is followed by another level
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)
