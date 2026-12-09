module Network.MQTT.Topic
  ( -- * SubscriptionFilterError
    SubscriptionFilterError (..),
    -- * Parsing
    parseSubscriptionFilter,
    -- * Matching
    matches
  )
where

import Control.Applicative (optional)
import Control.Monad.Except (MonadError (..), liftEither, modifyError)
import Data.Attoparsec.Text qualified as AP
import Data.Bifunctor (first)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Text qualified as Text

import Network.MQTT.SubscriptionFilter
  ( SharedFilterError,
    SubscriptionFilter (..),
    TopicFilter (..),
    TopicFilterError,
    mkSharedFilter,
    mkTopicFilter,
  )
import Network.MQTT.TopicName (TopicName (..))

-- SubscriptionFilterError -----------------------------------------------------

-- | The reason a 'Text' is not a valid subscription filter.
data SubscriptionFilterError
  = SubscriptionFilterInvalidFilter TopicFilterError
    -- ^ the topic filter, or the filter after @$share/{name}/@, is invalid
  | SubscriptionFilterInvalidShareName SharedFilterError
    -- ^ the share name is empty or contains @/@, @+@ or @#@
  | SubscriptionFilterShareWithoutFilter
    -- ^ the text is @$share/{name}@ with no @/{filter}@ after the name
  deriving stock (Eq, Show)

-- Parsing ---------------------------------------------------------------------

-- | Parse the text of a SUBSCRIBE or UNSUBSCRIBE filter. Text beginning with
-- @$share/@ is a 'SharedSubscription' (v5 §4.8.2, MQTT-4.8.2-2); anything
-- else is a 'PlainFilter'. This follows the literal reading of @$share@
-- (implementation-plan §8, row "Shared subscription @$share/g/#@ and
-- @$@-topics"): the prefix is parsed here, and the inner filter is matched
-- like any other.
parseSubscriptionFilter ::
  MonadError SubscriptionFilterError m =>
  Text ->
  m SubscriptionFilter
parseSubscriptionFilter txt = do
  -- The shape parser fails only for a shared subscription with no filter
  -- after its group name.
  shape <-
    liftEither
      (first (const SubscriptionFilterShareWithoutFilter) (AP.parseOnly shapeParser txt))
  case shape of
    Plain t -> PlainFilter <$> plain t
    Shared name t -> do
      filt <- plain t
      shared <- modifyError SubscriptionFilterInvalidShareName (mkSharedFilter name filt)
      pure (SharedSubscription shared)
  where
    plain :: MonadError SubscriptionFilterError n => Text -> n TopicFilter
    plain t = modifyError SubscriptionFilterInvalidFilter (mkTopicFilter t)

-- The shape of a filter, before its parts are checked: a shared subscription
-- with its group name and filter, or a plain filter. The group name runs to the
-- first @/@, which must be present.
data Shape
  = Plain Text
  | Shared Text Text

shapeParser :: AP.Parser Shape
shapeParser = do
  shared <- isJust <$> optional (AP.string (Text.pack "$share/"))
  if shared
    then do
      name <- AP.takeWhile (/= '/')
      AP.char '/' *> (Shared name <$> AP.takeText)
    else Plain <$> AP.takeText

-- Matching --------------------------------------------------------------------

-- | Whether a topic name matches a topic filter. @+@ matches exactly one
-- level and @#@ matches its parent and any number of child levels, so
-- @sport/#@ matches @sport@ (v3 §4.7.1.2, §4.7.1.3; v5 §4.7.1.2, §4.7.1.3).
-- A filter whose first level is @+@ or @#@ does not match a topic name that
-- begins with @$@ (v3 §4.7.2; v5 MQTT-4.7.2-1).
matches :: TopicFilter -> TopicName -> Bool
matches (TopicFilter f) (TopicName t)
  | Text.isPrefixOf (Text.pack "$") t, firstWild = False
  | otherwise = go (split f) (split t)
  where
    split = Text.splitOn (Text.pack "/")
    firstWild = Text.takeWhile (/= '/') f `elem` [Text.pack "+", Text.pack "#"]

    go [] [] = True
    go [l] _ | l == Text.pack "#" = True
    go (l : fs) (x : xs)
      | l == Text.pack "+" || l == x = go fs xs
    go _ _ = False
