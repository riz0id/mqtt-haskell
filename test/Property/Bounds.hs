module Property.Bounds
  ( tests,
  )
where

import Data.Default (def)
import Data.Text qualified as Text
import Data.Word (Word32)
import Test.QuickCheck (Property, conjoin, once, (===))
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.QuickCheck (testProperty)

import Network.MQTT.Codec.Property
  ( ackFromEntries,
    authFromEntries,
    connAckFromEntries,
    connectFromEntries,
    disconnectFromEntries,
    publishFromEntries,
    subscribeFromEntries,
    unsubscribeFromEntries,
    willFromEntries,
  )
import Network.MQTT.Core (ClientId (..), ClientIdError (..), PacketId, emptyClientId, mkClientId)
import Network.MQTT.Packet.ConnAck (ConnectReturnCode (..))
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
      testProperty "mkClientId refuses U+0000 and more than 65,535 bytes" clientIdLimits,
      testProperty "the default of each properties record is the record with every property absent" defaultsAreAbsent
    ]

endsAtMaxBound :: (Enum a, Eq a, Show a) => a -> Property
endsAtMaxBound greatest =
  once $
    conjoin
      [ [pred greatest ..] === [pred greatest, greatest]
      , [pred greatest, greatest ..] === [pred greatest, greatest]
      , [greatest ..] === [greatest]
      ]

expiryRange :: Property
expiryRange =
  once $
    conjoin
      [ integralToMessageExpiryInterval (-1 :: Integer) === (Nothing :: Maybe MessageExpiryInterval)
      , integralToMessageExpiryInterval (2 ^ (32 :: Int) :: Integer) === (Nothing :: Maybe MessageExpiryInterval)
      , integralToMessageExpiryInterval (maxBound :: Word32)
          === Just MessageExpiryInterval { getMessageExpiryInterval = Just maxBound }
      ]

returnCodeEnum :: Property
returnCodeEnum =
  once $
    conjoin
      [ codes === [minBound .. maxBound]
      , map fromEnum codes === [0 .. 255]
      , map (toEnum . fromEnum) codes === codes
      , [compare a b | a <- codes, b <- codes] === [compare (fromEnum a) (fromEnum b) | a <- codes, b <- codes]
      ]
  where
    codes :: [ConnectReturnCode]
    codes = map ConnectReturnCode [minBound .. maxBound]

clientIdLimits :: Property
clientIdLimits =
  once $
    conjoin
      [ mkClientId (Text.pack "a\0b") === Left ClientIdContainsNull
      , mkClientId (Text.replicate 65536 letter) === Left (ClientIdTooLong 65536)
      , mkClientId (Text.replicate 65535 letter) === Right (ClientId (Text.replicate 65535 letter))
      , mkClientId Text.empty === Right emptyClientId
      ]
  where
    letter :: Text.Text
    letter = Text.pack "a"

-- | What the codec decodes from an empty property list is each record's
-- default.
defaultsAreAbsent :: Property
defaultsAreAbsent =
  once $
    conjoin
      [ connectFromEntries [] === Right def
      , willFromEntries [] === Right def
      , connAckFromEntries [] === Right def
      , publishFromEntries [] === Right def
      , ackFromEntries [] === Right def
      , subscribeFromEntries [] === Right def
      , unsubscribeFromEntries [] === Right def
      , disconnectFromEntries [] === Right def
      , authFromEntries [] === Right def
      ]
