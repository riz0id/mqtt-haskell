-- | Tests for "Network.MQTT.Codec.Property".
module MQTT.Codec.Property
  ( tests,
    -- * Properties
    prop_schemaIdentifiers,
    prop_fieldsRoundTrip,
    prop_emptyIsDefault,
  )
where

import Data.ByteString qualified as ByteString
import Data.Default (def)
import Data.Text qualified as Text
import Hedgehog (Gen, Property, PropertyT, annotate, evalEither, forAll,
                 property, withTests, (===))
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Codec.Encoding (encodingToByteString)
import Network.MQTT.Codec.Primitive (parseWhole)
import Network.MQTT.Codec.Property (Properties (..), Schema (..), encodeFields,
                                    fieldProperty, parseProperties,
                                    propertyFields)
import Network.MQTT.Packet.Ack (AckProperties)
import Network.MQTT.Packet.Auth (AuthProperties)
import Network.MQTT.Packet.ConnAck (ConnAckProperties)
import Network.MQTT.Packet.Connect (ConnectProperties, WillProperties)
import Network.MQTT.Packet.Disconnect (DisconnectProperties)
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.Packet.Subscribe (SubscribeProperties)
import Network.MQTT.Packet.Unsubscribe (UnsubscribeProperties)
import Network.MQTT.Property (Authentication, PropertyIdentifier (..))
import Test.Gen.Property
import Test.Tree (example, hex, prop)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Property"
    [ example "schemaIdentifiers" prop_schemaIdentifiers,
      prop "fieldsRoundTrip" prop_fieldsRoundTrip,
      example "emptyIsDefault" prop_emptyIsDefault
    ]

-- | Each record holds the properties its packet allows, in the order they
-- are written (v5 Table 2-4). An 'Authentication' writes its method first,
-- wherever it is nested. A schema is built from the names and types of
-- a record's fields when it is first used, so this is where a field that
-- names no property, or cannot hold its property, is found.
prop_schemaIdentifiers :: Property
prop_schemaIdentifiers = property do
  identifiers (schema :: Schema ConnectProperties)
    === [ PropSessionExpiryInterval,
          PropAuthenticationMethod,
          PropAuthenticationData,
          PropRequestProblemInformation,
          PropRequestResponseInformation,
          PropReceiveMaximum,
          PropTopicAliasMaximum,
          PropUserProperty,
          PropMaximumPacketSize
        ]
  identifiers (schema :: Schema WillProperties)
    === [ PropPayloadFormatIndicator,
          PropMessageExpiryInterval,
          PropContentType,
          PropResponseTopic,
          PropCorrelationData,
          PropWillDelayInterval,
          PropUserProperty
        ]
  identifiers (schema :: Schema ConnAckProperties)
    === [ PropSessionExpiryInterval,
          PropAssignedClientIdentifier,
          PropServerKeepAlive,
          PropAuthenticationMethod,
          PropAuthenticationData,
          PropResponseInformation,
          PropServerReference,
          PropReasonString,
          PropReceiveMaximum,
          PropTopicAliasMaximum,
          PropMaximumQoS,
          PropRetainAvailable,
          PropUserProperty,
          PropMaximumPacketSize,
          PropWildcardSubscriptionAvailable,
          PropSubscriptionIdentifierAvailable,
          PropSharedSubscriptionAvailable
        ]
  identifiers (schema :: Schema PublishProperties)
    === [ PropPayloadFormatIndicator,
          PropMessageExpiryInterval,
          PropContentType,
          PropResponseTopic,
          PropCorrelationData,
          PropSubscriptionIdentifier,
          PropUserProperty
        ]
  identifiers (schema :: Schema AckProperties) === [PropReasonString, PropUserProperty]
  identifiers (schema :: Schema SubscribeProperties) === [PropSubscriptionIdentifier, PropUserProperty]
  identifiers (schema :: Schema UnsubscribeProperties) === [PropUserProperty]
  identifiers (schema :: Schema DisconnectProperties)
    === [PropSessionExpiryInterval, PropServerReference, PropReasonString, PropUserProperty]
  identifiers (schema :: Schema AuthProperties)
    === [PropAuthenticationMethod, PropAuthenticationData, PropReasonString, PropUserProperty]
  identifiers (schema :: Schema Authentication) === [PropAuthenticationMethod, PropAuthenticationData]
  where
    identifiers :: Schema p -> [PropertyIdentifier]
    identifiers = map fieldProperty . schemaFields

-- | Each packet type's properties, written and read back, give the record
-- back (v5 §2.2.2.2).
prop_fieldsRoundTrip :: Property
prop_fieldsRoundTrip = withTests 1000 $ property do
  roundTrip "CONNECT" genConnectProperties
  roundTrip "Will" genWillProperties
  roundTrip "CONNACK" genConnAckProperties
  roundTrip "PUBLISH" genPublishProperties
  roundTrip "ack" genAckProperties
  roundTrip "SUBSCRIBE" genSubscribeProperties
  roundTrip "UNSUBSCRIBE" genUnsubscribeProperties
  roundTrip "DISCONNECT" genDisconnectProperties
  roundTrip "AUTH" genAuthProperties
  roundTrip "Authentication" genAuthentication
  where
    roundTrip :: (Eq p, Properties p, Show p) => String -> Gen p -> PropertyT IO ()
    roundTrip name gen = do
      p <- forAll gen
      encoded <- encodingToByteString <$> evalEither (propertyFields p >>= encodeFields (Text.pack name))
      annotate (name <> ": " <> hex encoded)
      parseWhole parseProperties encoded === Right p

-- | An empty property list decodes to each record's default.
prop_emptyIsDefault :: Property
prop_emptyIsDefault = property do
  emptyIs (def :: ConnectProperties)
  emptyIs (def :: WillProperties)
  emptyIs (def :: ConnAckProperties)
  emptyIs (def :: PublishProperties)
  emptyIs (def :: AckProperties)
  emptyIs (def :: SubscribeProperties)
  emptyIs (def :: UnsubscribeProperties)
  emptyIs (def :: DisconnectProperties)
  emptyIs (def :: AuthProperties)
  emptyIs (def :: Authentication)
  where
    emptyIs :: (Eq p, Properties p, Show p) => p -> PropertyT IO ()
    emptyIs p = parseWhole parseProperties (ByteString.singleton 0x00) === Right p
