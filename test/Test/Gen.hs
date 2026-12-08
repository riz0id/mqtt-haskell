module Test.Gen
  ( genPacketId,
    genPacketSize,
    genMessageExpiryInterval,
  )
where

import Hedgehog qualified
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range

import Network.MQTT.PacketId (PacketId (..))
import Network.MQTT.Property (MessageExpiryInterval (..), PacketSize (..))

--------------------------------------------------------------------------------

genPacketId :: Hedgehog.MonadGen m => m PacketId
genPacketId =
  PacketId
    <$> Gen.word16 (Range.linear (getPacketId minBound) (getPacketId maxBound))

genPacketSize :: Hedgehog.MonadGen m => m PacketSize
genPacketSize = PacketSize <$> Gen.word32 (Range.linear minBound maxBound)

genMessageExpiryInterval :: Hedgehog.MonadGen m => m MessageExpiryInterval
genMessageExpiryInterval =
  Gen.choice
    [ pure NoMessageExpiryInterval,
      MessageExpiryInterval . Just <$> Gen.word32 (Range.linear minBound maxBound)
    ]
