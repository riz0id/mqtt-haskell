module Network.MQTT.TopicName
  ( -- * TopicName
    TopicName (..)
  )
where

import Data.Text (Text)

-- TopicName -------------------------------------------------------------------

-- | Topic name: UTF-8, no wildcards, at least one character (v3 §4.7.3).
newtype TopicName = TopicName
  { getTopicName :: Text }
  deriving stock (Eq, Ord, Show)
