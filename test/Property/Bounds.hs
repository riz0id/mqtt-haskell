module Property.Bounds
  ( tests,
  )
where

import Data.Word (Word32)
import Hedgehog ((===))
import Hedgehog qualified
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.Hedgehog (testProperty)

import Network.MQTT.PacketId (PacketId)
import Network.MQTT.Property
  ( MessageExpiryInterval (..),
    PacketSize,
    ReceiveMaximum,
    SubscriptionIdentifier,
    integralToMessageExpiryInterval,
  )

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Bounds"
    [ testProperty "[x ..] ends at maxBound: PacketId" (endsAtMaxBound (maxBound :: PacketId)),
      testProperty "[x ..] ends at maxBound: ReceiveMaximum" (endsAtMaxBound (maxBound :: ReceiveMaximum)),
      testProperty "[x ..] ends at maxBound: SubscriptionIdentifier" (endsAtMaxBound (maxBound :: SubscriptionIdentifier)),
      testProperty "[x ..] ends at maxBound: PacketSize" (endsAtMaxBound (maxBound :: PacketSize)),
      testProperty "integralToMessageExpiryInterval refuses a value out of range" expiryRange
    ]

endsAtMaxBound :: (Enum a, Eq a, Show a) => a -> Hedgehog.Property
endsAtMaxBound greatest =
  once do
    [pred greatest ..] === [pred greatest, greatest]
    [pred greatest, greatest ..] === [pred greatest, greatest]
    [greatest ..] === [greatest]

expiryRange :: Hedgehog.Property
expiryRange =
  once do
    integralToMessageExpiryInterval (-1 :: Integer) === (Nothing :: Maybe MessageExpiryInterval)
    integralToMessageExpiryInterval (2 ^ (32 :: Int) :: Integer) === (Nothing :: Maybe MessageExpiryInterval)
    integralToMessageExpiryInterval (maxBound :: Word32)
      === Just MessageExpiryInterval { getMessageExpiryInterval = Just maxBound }

once :: Hedgehog.PropertyT IO () -> Hedgehog.Property
once = Hedgehog.withTests 1 . Hedgehog.property
