module Network.MQTT.Topic
  ( -- * TopicLevel
    TopicLevel (..),
    -- ** Basic Operations
    mkTopicLevel,
    -- * TopicName
    TopicName (..),
    -- ** Basic Operations
    mkTopicName,
    renderTopicName,
    childTopic,
    (</>),
    topicLast,
    topicParent,
    exactFilter,
    -- ** Query
    topicNameBytes,
    stripTopicPrefix,
    isDollarTopic,
    -- * TopicFilter
    TopicFilter (..),
    FilterLevel (..),
    -- ** Basic Operations
    mkTopicFilter,
    childFilter,
    renderTopicFilter,
    -- ** Query
    matches,
    -- * TopicNameError
    TopicNameError (..),
    -- * TopicFilterError
    TopicFilterError (..)
  )
where

import Control.Monad (when)
import Control.Monad.Except (MonadError (..))

import Data.Bifunctor (first)
import Data.Hashable (Hashable)
import Data.List.NonEmpty (NonEmpty (..), (<|))
import Data.List.NonEmpty qualified as NonEmpty
import Data.String (IsString (..))
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Foreign (lengthWord8)
import GHC.Generics (Generic)

-- TopicLevel ------------------------------------------------------------------

-- | One level of a topic name or topic filter: the text between two @/@
-- characters. A level may be empty, and it contains no @/@, @+@, @#@ or U+0000.
newtype TopicLevel = TopicLevel
  { getTopicLevel :: Text }
  deriving newtype (Eq, Hashable, Ord, Show)

-- TopicLevel - Basic Operations -----------------------------------------------

-- | Validate a topic level. It must contain no U+0000, @+@, @#@ or @/@.
mkTopicLevel :: MonadError TopicNameError m => Text -> m TopicLevel
mkTopicLevel text = do
  when (Text.any (== '\0') text) (throwError TopicNameContainsNull)
  when (Text.any (== '/') text) (throwError TopicNameContainsSeparator)
  when (Text.any (\c -> c == '+' || c == '#') text) (throwError TopicNameContainsWildcard)
  pure TopicLevel { getTopicLevel = text }

-- TopicName -------------------------------------------------------------------

-- | Topic name: a non-empty sequence of levels, with no wildcards (v3 §4.7.3).
newtype TopicName = TopicName
  { topicLevels :: NonEmpty TopicLevel }
  deriving newtype (Eq, Hashable, Ord)

-- | Join two topic names, the levels of the second after those of the first.
-- The result is not checked against the 65,535-byte limit, which the encoder
-- checks when the topic is sent.
--
-- @since 1.0.0
instance Semigroup TopicName where
  TopicName a <> TopicName b = TopicName (a <> b)

-- | Parse a literal. An invalid literal is an 'error', since 'fromString' cannot
-- report one; use 'mkTopicName' to check text at run time.
--
-- @since 1.0.0
instance IsString TopicName where
  fromString = either (error . show) id . mkTopicName . Text.pack

instance Show TopicName where
  showsPrec d = showsPrec d . renderTopicName

-- TopicName - Basic Operations ------------------------------------------------

-- | Validate a topic name. It must be non-empty, contain no U+0000 and no
-- wildcard character, and encode to at most 65,535 bytes of UTF-8 (v3 §4.7.3;
-- v5 MQTT-4.7.3-1 to MQTT-4.7.3-3, MQTT-3.3.2-2).
mkTopicName :: MonadError TopicNameError m => Text -> m TopicName
mkTopicName text = do
  when (Text.null text) (throwError TopicNameEmpty)
  when (Text.any (== '\0') text) (throwError TopicNameContainsNull)
  when (len > 65535) (throwError (TopicNameTooLong len))
  when (Text.any invalidChar text) (throwError TopicNameContainsWildcard)
  levels <- traverse mkTopicLevel (splitLevels text)
  pure TopicName { topicLevels = levels }
  where
    len :: Int
    len = lengthWord8 text

    invalidChar :: Char -> Bool
    invalidChar c = c == '+' || c == '#'

-- | The text of a topic name, with its levels joined by @/@.
renderTopicName :: TopicName -> Text
renderTopicName = joinLevels . map getTopicLevel . NonEmpty.toList . topicLevels

-- | Append a level to a topic name. The result must still encode to at most
-- 65,535 bytes.
childTopic :: MonadError TopicNameError m => TopicName -> TopicLevel -> m TopicName
childTopic parent level = do
  when (bytes > 65535) (throwError (TopicNameTooLong bytes))
  pure child
  where
    child :: TopicName
    child = parent </> level

    bytes :: Int
    bytes = topicNameBytes child

-- | Append a level to a topic name. The result is not checked against the
-- 65,535-byte limit of 'mkTopicName'; 'childTopic' does check it.
infixl 5 </>

(</>) :: TopicName -> TopicLevel -> TopicName
parent </> level = parent <> TopicName (level :| [])

-- | The last level of a topic name.
--
-- @since 1.0.0
topicLast :: TopicName -> TopicLevel
topicLast = NonEmpty.last . topicLevels

-- | The topic name without its last level, or 'Nothing' for a name of one
-- level.
--
-- @since 1.0.0
topicParent :: TopicName -> Maybe TopicName
topicParent name = TopicName <$> NonEmpty.nonEmpty (NonEmpty.init (topicLevels name))

-- | The filter that matches exactly the given topic name, and no other.
exactFilter :: TopicName -> TopicFilter
exactFilter name = TopicFilter
  { filterLevels = map Literal (NonEmpty.toList (topicLevels name))
  , filterMultiLevel = False
  }

-- TopicName - Query -----------------------------------------------------------

-- | Strip the levels of the first name from the front of the second, level by
-- level, as 'Data.List.stripPrefix' does. 'Nothing' if the first name is not a
-- prefix of the second; otherwise the levels left over, empty when the names
-- are equal.
stripTopicPrefix :: TopicName -> TopicName -> Maybe [TopicLevel]
stripTopicPrefix prefix name = go (NonEmpty.toList (topicLevels prefix)) (NonEmpty.toList (topicLevels name))
  where
    go :: [TopicLevel] -> [TopicLevel] -> Maybe [TopicLevel]
    go [] rest = Just rest
    go (p : ps) (r : rs)
      | p == r = go ps rs
    go _ _ = Nothing

-- | The length of the topic name's UTF-8 encoding, in bytes.
topicNameBytes :: TopicName -> Int
topicNameBytes = lengthWord8 . renderTopicName

-- | Whether the topic name begins with @$@, which excludes it from matching a
-- filter that begins with a wildcard (v3 §4.7.2; v5 MQTT-4.7.2-1).
isDollarTopic :: TopicName -> Bool
isDollarTopic = Text.isPrefixOf (Text.singleton '$') . getTopicLevel . NonEmpty.head . topicLevels

-- TopicFilter -----------------------------------------------------------------

-- | One level of a topic filter: either a literal level, or @+@.
data FilterLevel
  = Literal TopicLevel
    -- ^ a level that must match exactly
  | AnyLevel
    -- ^ @+@, which matches any one level
  deriving stock (Eq, Generic, Ord, Show)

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
  deriving stock (Eq, Generic, Ord)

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

-- | Append a level to a topic filter. 'Nothing' if the filter ends in @#@,
-- since nothing may follow a multi-level wildcard.
--
-- @since 1.0.0
childFilter :: TopicFilter -> FilterLevel -> Maybe TopicFilter
childFilter filt level
  | filterMultiLevel filt = Nothing
  | otherwise = Just filt {filterLevels = filterLevels filt <> [level]}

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

-- TopicFilter - Query ---------------------------------------------------------

-- | Whether a topic name matches a topic filter. @+@ matches exactly one
-- level and @#@ matches its parent and any number of child levels, so
-- @sport/#@ matches @sport@ (v3 §4.7.1.2, §4.7.1.3; v5 §4.7.1.2, §4.7.1.3).
-- A filter whose first level is @+@ or @#@ does not match a topic name that
-- begins with @$@ (v3 §4.7.2; v5 MQTT-4.7.2-1).
matches :: TopicFilter -> TopicName -> Bool
matches filt name
  | isDollarTopic name && dollarBlocked = False
  | otherwise = go (filterLevels filt) (NonEmpty.toList (topicLevels name))
  where
    dollarBlocked :: Bool
    dollarBlocked = case filterLevels filt of
      AnyLevel : _ -> True
      [] -> filterMultiLevel filt
      _ -> False

    go :: [FilterLevel] -> [TopicLevel] -> Bool
    go [] levels = filterMultiLevel filt || null levels
    go _ [] = False
    go (f : fs) (level : levels) = levelMatches f level && go fs levels

    levelMatches :: FilterLevel -> TopicLevel -> Bool
    levelMatches AnyLevel _ = True
    levelMatches (Literal expected) level = expected == level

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
  deriving stock (Eq, Show)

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
  deriving stock (Eq, Show)
