module Network.MQTT.Engine.Expiry
  ( expiryInterval,
    expiryDeadline,
    remainingExpiry,
    ageMessage,
    ageSent
  )
where

import Data.Word (Word32, Word64)
import Nanotime (MonoTime, addTime, diffTime, tdMag)

import Network.MQTT.Engine.State (Engine (..), PublishWait (..), nanosPerSecond,
                                  seconds)
import Network.MQTT.Message (Message (..))
import Network.MQTT.Packet.Publish (PublishProperties (..))
import Network.MQTT.Property (MessageExpiryInterval (..),
                              getMessageExpiryInterval)

--------------------------------------------------------------------------------

expiryInterval :: Message topic PublishProperties -> Maybe Word32
expiryInterval = getMessageExpiryInterval . propMessageExpiryInterval . messageProperties

withExpiry :: Integer -> Message topic PublishProperties -> Message topic PublishProperties
withExpiry left message =
  message
    { messageProperties =
        (messageProperties message)
          {propMessageExpiryInterval = MessageExpiryInterval (fromInteger left)}
    }

-- | When a message requested at this time expires. 'Nothing' when the
-- message has no Message Expiry Interval.
expiryDeadline :: MonoTime -> Message topic PublishProperties -> Maybe MonoTime
expiryDeadline now message =
  addTime now . seconds <$> expiryInterval message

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
-- by @remaining@ for that interval; 'Nothing' when none are left.
ageMessage ::
  -- | The seconds left for an expiry interval in seconds; zero or less means
  -- expired.
  (Word32 -> Integer) ->
  -- | The message to age.
  Message topic PublishProperties ->
  -- | The aged message, or 'Nothing' when it has expired.
  Maybe (Message topic PublishProperties)
ageMessage = ageWith id

-- | 'ageMessage' for the message of a PUBLISH that has been sent. One
-- awaiting PUBREC keeps at least one second, since it no longer expires once
-- sent (v5 [MQTT-4.3.3-7]).
ageSent ::
  PublishWait ->
  (Word32 -> Integer) ->
  Message topic PublishProperties ->
  Maybe (Message topic PublishProperties)
ageSent AwaitingAck = ageWith id
ageSent AwaitingRec = ageWith (max 1)

ageWith ::
  (Integer -> Integer) ->
  (Word32 -> Integer) ->
  Message topic PublishProperties ->
  Maybe (Message topic PublishProperties)
ageWith kept remaining message =
  case expiryInterval message of
    Nothing -> Just message
    Just interval
      | left > 0 -> Just (withExpiry left message)
      | otherwise -> Nothing
      where
        left :: Integer
        left = kept (remaining interval)
