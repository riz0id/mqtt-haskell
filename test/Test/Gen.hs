module Test.Gen
  ( genPacketId,
    genPacketSize,
    genMessageExpiryInterval,
  )
where

import Test.QuickCheck (Gen, arbitrarySizedBoundedIntegral, oneof)

import Network.MQTT.Core (PacketId (..))
import Network.MQTT.Property (MessageExpiryInterval (..), PacketSize (..))

--------------------------------------------------------------------------------

genPacketId :: Gen PacketId
genPacketId = PacketId . max (getPacketId minBound) <$> arbitrarySizedBoundedIntegral

genPacketSize :: Gen PacketSize
genPacketSize = PacketSize <$> arbitrarySizedBoundedIntegral

genMessageExpiryInterval :: Gen MessageExpiryInterval
genMessageExpiryInterval =
  oneof
    [ pure NoMessageExpiryInterval,
      MessageExpiryInterval . Just <$> arbitrarySizedBoundedIntegral
    ]
