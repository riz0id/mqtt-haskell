module Network.MQTT.TopicName
  ( -- * TopicName
    TopicName (..),
    -- ** Basic Operations
    mkTopicName,
    -- ** Query
    lengthTopicName,
    matches,
    -- * TopicNameError
    TopicNameError (..)
  )
where

import Control.Monad (when)
import Control.Monad.Except (MonadError (..))

import Data.ByteString qualified as ByteString
import Data.Coerce (coerce)
import Data.String (IsString)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Encoding qualified as Text

import Network.MQTT.SubscriptionFilter (TopicFilter (..))

-- TopicName -------------------------------------------------------------------

-- | Topic name: UTF-8, no wildcards, at least one character (v3 §4.7.3).
newtype TopicName = TopicName
  { getTopicName :: Text }
  deriving newtype (Eq, IsString, Ord, Show)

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
  pure TopicName { getTopicName = text }
  where
    len :: Int
    len = ByteString.length (Text.encodeUtf8 text)

    invalidChar :: Char -> Bool
    invalidChar c = c == '+' || c == '#'

-- TopicName - Query -----------------------------------------------------------

-- | Obtain the length of the 'TopicName' in characters.
lengthTopicName :: TopicName -> Int
lengthTopicName = coerce Text.length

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
    split :: Text -> [Text]
    split = Text.splitOn (Text.pack "/")

    firstWild :: Bool
    firstWild = Text.takeWhile (/= '/') f `elem` [Text.pack "+", Text.pack "#"]

    go :: [Text] -> [Text] -> Bool
    go [] [] = True
    go [l] _ | l == Text.pack "#" = True
    go (l : fs) (x : xs)
      | l == Text.pack "+" || l == x = go fs xs
    go _ _ = False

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
  deriving stock (Eq, Show)
