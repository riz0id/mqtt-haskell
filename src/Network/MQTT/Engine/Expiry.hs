module Network.MQTT.Engine.Expiry
  ( expiryInterval,
    withExpiry,
    remainingExpiry,
    ageMessage
  )
where

import Data.Word (Word32)

import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.State (Engine (..), nanosPerSecond)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet.Publish (PublishProperties (..))
import Network.MQTT.Property (MessageExpiryInterval (..))

expiryInterval :: Message PublishProperties -> Maybe Word32
expiryInterval = getMessageExpiryInterval . propMessageExpiryInterval . messageProperties

withExpiry :: Integer -> Message PublishProperties -> Message PublishProperties
withExpiry seconds message =
  message
    { messageProperties =
        (messageProperties message)
          {propMessageExpiryInterval = MessageExpiryInterval (Just (fromInteger seconds))}
    }

remainingExpiry :: Engine -> Maybe MonoTime -> Word32 -> Integer
remainingExpiry engine requested interval =
  toInteger interval - toInteger (elapsedNanos `div` nanosPerSecond)
  where
    elapsedNanos =
      case (requested, engineClock engine) of
        (Just (MonoTime before), Just (MonoTime now)) | now >= before -> now - before
        _ -> 0

-- | The message with its Message Expiry Interval set to the seconds left, given
-- by @remaining@ for that interval; 'Nothing' when none are left. A PUBLISH
-- awaiting PUBREC keeps at least one second, since it no longer expires once
-- sent (v5 [MQTT-4.3.3-7]).
ageMessage :: Bool -> (Word32 -> Integer) -> Message PublishProperties -> Maybe (Message PublishProperties)
ageMessage awaitingRec remaining message =
  case expiryInterval message of
    Nothing -> Just message
    Just interval
      | seconds > 0 -> Just (withExpiry seconds message)
      | otherwise -> Nothing
      where
        left = remaining interval
        seconds = if awaitingRec then max 1 left else left
