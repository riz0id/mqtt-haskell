-- | Tests for "Network.MQTT.Diagnostics".
module MQTT.Diagnostics
  ( tests,
    -- * Properties
    prop_protocolErrorValues,
    prop_protocolErrorReasons,
  )
where

import Data.Set qualified as Set
import Hedgehog (Gen, Property, property, (===))
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Diagnostics (ProtocolError (..), protocolErrorReason,
                                 protocolErrorText)
import Network.MQTT.Property (PropertyIdentifier)
import Network.MQTT.ReasonCode (ReasonCode (..))
import Test.Gen.Core (enumerated)
import Test.Laws (laws)
import Test.Tree (example)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Diagnostics"
    [ laws "ProtocolError" (enumerated :: Gen ProtocolError),
      example "protocolErrorValues" prop_protocolErrorValues,
      example "protocolErrorReasons" prop_protocolErrorReasons
    ]

--------------------------------------------------------------------------------

-- | The enumeration has every Protocol Error once: the 40 without a property,
-- then two for each property. No two have the same message.
prop_protocolErrorValues :: Property
prop_protocolErrorValues = property do
  length everything === 40 + 2 * length properties
  Set.size (Set.fromList everything) === length everything
  [e | InvalidPropertyValue e <- everything] === properties
  [e | DuplicateProperty e <- everything] === properties
  Set.size (Set.fromList (map protocolErrorText everything)) === length everything
  where
    everything :: [ProtocolError]
    everything = [minBound .. maxBound]

    properties :: [PropertyIdentifier]
    properties = [minBound .. maxBound]

-- | Every Protocol Error closes with 0x82, except the five the specification
-- gives a Reason Code of their own (v5 Table 2-6).
prop_protocolErrorReasons :: Property
prop_protocolErrorReasons = property do
  [(e, protocolErrorReason e) | e <- [minBound .. maxBound], protocolErrorReason e /= ReasonProtocolError]
    === [ (TopicAliasZero, ReasonTopicAliasInvalid),
          (TopicAliasAboveMaximum, ReasonTopicAliasInvalid),
          (ReceiveMaximumExceeded, ReasonReceiveMaximumExceeded),
          (InboundPacketTooLarge, ReasonPacketTooLarge),
          (PayloadFormatInvalid, ReasonPayloadFormatInvalid)
        ]
