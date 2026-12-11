-- | Tests for "Network.MQTT.Codec.Property".
module MQTT.Codec.Property
  ( tests,
    -- * Properties
    prop_fieldsRoundTrip,
    prop_emptyIsDefault,
  )
where

import Data.Default (def)
import Data.Text qualified as Text
import Hedgehog (Gen, Property, PropertyT, annotate, evalEither, forAll, property, withTests, (===))
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Codec.Error (DecodeError)
import Network.MQTT.Codec.Primitive (parseWhole)
import Network.MQTT.Codec.Property
import Test.Gen.Property
import Test.Tree (example, hex, prop)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Property"
    [ prop "fieldsRoundTrip" prop_fieldsRoundTrip,
      example "emptyIsDefault" prop_emptyIsDefault
    ]

-- | Each packet type's properties, written as fields and read back as
-- entries, give the record back (v5 §2.2.2.2).
prop_fieldsRoundTrip :: Property
prop_fieldsRoundTrip = withTests 1000 $ property do
  roundTrip ForConnect connectFields connectFromEntries genConnectProperties
  roundTrip ForWill willFields willFromEntries genWillProperties
  roundTrip ForConnack connAckFields connAckFromEntries genConnAckProperties
  roundTrip ForPublish (publishFields Nothing) publishFromEntries genPublishProperties
  roundTrip ForAck ackFields ackFromEntries genAckProperties
  roundTrip ForSubscribe subscribeFields subscribeFromEntries genSubscribeProperties
  roundTrip ForUnsubscribe unsubscribeFields unsubscribeFromEntries genUnsubscribeProperties
  roundTrip ForDisconnect disconnectFields disconnectFromEntries genDisconnectProperties
  roundTrip ForAuth authFields authFromEntries genAuthProperties
  where
    roundTrip ::
      (Eq p, Show p) =>
      PropertyContext ->
      (p -> [Field]) ->
      ([Entry] -> Either DecodeError p) ->
      Gen p ->
      PropertyT IO ()
    roundTrip ctx fields fromEntries gen = do
      p <- forAll gen
      encoded <- evalEither (encodeFields (Text.pack (show ctx)) (fields p))
      annotate (show ctx <> ": " <> hex encoded)
      entries <- evalEither (parseWhole (parseEntries ctx) encoded)
      fromEntries entries === Right p

-- | An empty property list decodes to each record's default.
prop_emptyIsDefault :: Property
prop_emptyIsDefault = property do
  connectFromEntries [] === Right def
  willFromEntries [] === Right def
  connAckFromEntries [] === Right def
  publishFromEntries [] === Right def
  ackFromEntries [] === Right def
  subscribeFromEntries [] === Right def
  unsubscribeFromEntries [] === Right def
  disconnectFromEntries [] === Right def
  authFromEntries [] === Right def
