module Network.MQTT.Engine.Expiry
  ( expiryInterval,
    expiryDeadline,
    remainingExpiry,
    ageMessage
  )
where

import Data.Coerce (coerce)
import Data.Word (Word32, Word64)
import Nanotime (MonoTime, addTime, diffTime, tdMag, timeDeltaFromNanos)

import Network.MQTT.Engine.State (Engine (..), nanosPerSecond)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet.Publish (PublishProperties (..))
import Network.MQTT.Property (MessageExpiryInterval (..))

--------------------------------------------------------------------------------

expiryInterval :: Message PublishProperties -> Maybe Word32
expiryInterval = coerce (propMessageExpiryInterval . messageProperties)

withExpiry :: Integer -> Message PublishProperties -> Message PublishProperties
withExpiry seconds message =
  message
    { messageProperties =
        (messageProperties message)
          {propMessageExpiryInterval = MessageExpiryInterval { getMessageExpiryInterval = Just (fromInteger seconds) }}
    }

-- | When a message requested at this time expires. 'Nothing' when the
-- message has no Message Expiry Interval.
expiryDeadline :: MonoTime -> Message PublishProperties -> Maybe MonoTime
expiryDeadline now message =
  (\interval -> addTime now (timeDeltaFromNanos (fromIntegral interval * nanosPerSecond))) <$> expiryInterval message

-- | The seconds left before the deadline, rounded up and never more than the
-- interval; zero once the deadline has passed. With no deadline, the whole
-- interval.
remainingExpiry :: Engine -> Maybe MonoTime -> Word32 -> Integer
remainingExpiry engine deadline interval =
  case deadline of
    Just end
      | now >= end -> 0
      | otherwise -> min (toInteger interval) (toInteger ((nanos - 1) `div` nanosPerSecond) + 1)
      where
        nanos :: Word64
        nanos = tdMag (diffTime end now)
    Nothing -> toInteger interval
  where
    now :: MonoTime
    now = engineClock engine

-- | The message with its Message Expiry Interval set to the seconds left, given
-- by @remaining@ for that interval; 'Nothing' when none are left. A PUBLISH
-- awaiting PUBREC keeps at least one second, since it no longer expires once
-- sent (v5 [MQTT-4.3.3-7]).
ageMessage ::
  -- | Whether the PUBLISH is awaiting PUBREC, which keeps at least one second.
  Bool ->
  -- | The seconds left for an expiry interval in seconds; zero or less means
  -- expired.
  (Word32 -> Integer) ->
  -- | The message to age.
  Message PublishProperties ->
  -- | The aged message, or 'Nothing' when it has expired.
  Maybe (Message PublishProperties)
ageMessage awaitingRec remaining message =
  case expiryInterval message of
    Nothing -> Just message
    Just interval
      | seconds > 0 -> Just (withExpiry seconds message)
      | otherwise -> Nothing
      where
        left :: Integer
        left = remaining interval

        seconds :: Integer
        seconds
          | awaitingRec = max 1 left
          | otherwise = left
