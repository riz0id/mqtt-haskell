module Network.MQTT.TopicName
  ( -- * TopicName
    TopicName (..),
    -- ** Basic Operations
    mkTopicName,
    -- * TopicNameError
    TopicNameError (..)
  )
where

import Control.Monad (when)
import Control.Monad.Except (MonadError (..))

import Data.ByteString qualified as ByteString
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Text.Encoding qualified as Text

-- TopicName -------------------------------------------------------------------

-- | Topic name: UTF-8, no wildcards, at least one character (v3 §4.7.3).
newtype TopicName = TopicName
  { getTopicName :: Text }
  deriving stock (Eq, Ord, Show)

-- TopicName - Basic Operations ------------------------------------------------

-- | Validate a topic name. It must be non-empty, contain no U+0000 and no
-- wildcard character, and encode to at most 65,535 bytes of UTF-8 (v3 §4.7.3;
-- v5 MQTT-4.7.3-1 to MQTT-4.7.3-3, MQTT-3.3.2-2).
mkTopicName :: MonadError TopicNameError m => Text -> m TopicName
mkTopicName txt = do
  when (Text.null txt) (throwError TopicNameEmpty)
  when (Text.any (== '\0') txt) (throwError TopicNameContainsNull)
  when (len > 65535) (throwError (TopicNameTooLong len))
  when (Text.any invalidChar txt) (throwError TopicNameContainsWildcard)
  pure TopicName { getTopicName = txt }
  where
    len :: Int
    len = ByteString.length (Text.encodeUtf8 txt)

    invalidChar :: Char -> Bool
    invalidChar c = c == '+' || c == '#'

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
