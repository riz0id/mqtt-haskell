module Network.MQTT.Message
  ( -- * Payload
    Payload (..),
    -- ** Basic Operations
    defaultPayload,
    -- * Message
    Message (..)
  )
where

import Control.DeepSeq (NFData)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Coerce (coerce)
import Data.Data (Data)
import Data.Default (Default (..))
import Data.String (IsString (..))

import Data.Bifunctor (Bifunctor (..))
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Core (QoS)

-- Payload ---------------------------------------------------------------------

-- | Application message body. May be empty.
newtype Payload = Payload
  { getPayload :: ByteString }
  deriving anyclass (NFData)
  deriving newtype (Eq, IsString, Monoid, Ord, Read, Semigroup, Show)
  deriving stock (Data, Generic, Lift)

-- | Implemented via 'defaultPayload'.
--
-- @since 1.0.0
instance Default Payload where
  def = defaultPayload


-- Payload - Basic Operations --------------------------------------------------

defaultPayload :: Payload
defaultPayload = coerce ByteString.empty

-- Message ---------------------------------------------------------------------

-- | An application message. Also used for the Will message in CONNECT. The
-- topic type is 'Network.MQTT.Topic.Topic' for a message the application
-- sees, and a PUBLISH topic on the wire.
data Message topic props = Message
  { messageTopic      :: topic
    -- ^ topic the message is published to
  , messagePayload    :: Payload
    -- ^ application data
  , messageQoS        :: QoS
    -- ^ delivery guarantee
  , messageRetain     :: Bool
    -- ^ whether the server keeps this as the retained message for the topic
  , messageProperties :: props
    -- ^ the properties of the packet the message travels in
  }
  deriving anyclass (NFData)
  deriving stock (Data, Eq, Functor, Generic, Lift, Ord, Read, Show)

-- | @since 1.0.0
instance Bifunctor Message where
  bimap f g message =
    message
      { messageTopic = f (messageTopic message)
      , messageProperties = g (messageProperties message)
      }

