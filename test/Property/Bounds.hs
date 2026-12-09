module Property.Bounds
  ( tests,
  )
where

import Data.Text qualified as Text
import Data.Word (Word32)
import Hedgehog ((===))
import Hedgehog qualified
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.Hedgehog (testProperty)

import Network.MQTT.ClientId (ClientId (..), emptyClientId, mkClientId)
import Network.MQTT.Packet.ConnAck (ConnectReturnCode (..))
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
      testProperty "[x ..] ends at maxBound: ConnectReturnCode" (endsAtMaxBound (maxBound :: ConnectReturnCode)),
      testProperty "ConnectReturnCode: each byte is one value, toEnum . fromEnum is the identity, and the order is the byte's" returnCodeEnum,
      testProperty "integralToMessageExpiryInterval refuses a value out of range" expiryRange,
      testProperty "mkClientId refuses U+0000 and more than 65,535 bytes" clientIdLimits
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

returnCodeEnum :: Hedgehog.Property
returnCodeEnum =
  once do
    codes === [minBound .. maxBound]
    map fromEnum codes === [0 .. 255]
    map (toEnum . fromEnum) codes === codes
    [compare a b | a <- codes, b <- codes] === [compare (fromEnum a) (fromEnum b) | a <- codes, b <- codes]
  where
    codes :: [ConnectReturnCode]
    codes = map ConnectReturnCode [minBound .. maxBound]

clientIdLimits :: Hedgehog.Property
clientIdLimits =
  once do
    mkClientId (Text.pack "a\0b") === (Nothing :: Maybe ClientId)
    mkClientId (Text.replicate 65536 letter) === (Nothing :: Maybe ClientId)
    mkClientId (Text.replicate 65535 letter) === Just (ClientId (Text.replicate 65535 letter))
    mkClientId Text.empty === Just emptyClientId
  where
    letter :: Text.Text
    letter = Text.pack "a"

once :: Hedgehog.PropertyT IO () -> Hedgehog.Property
once = Hedgehog.withTests 1 . Hedgehog.property
