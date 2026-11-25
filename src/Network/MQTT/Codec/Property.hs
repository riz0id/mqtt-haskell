{-# LANGUAGE OverloadedStrings #-}

-- | MQTT 5.0 property codec (v5 §2.2.2). A property set is a Variable Byte
-- Integer length, then each property as identifier and value.
module Network.MQTT.Codec.Property
  ( -- * PropertyContext
    PropertyContext (..),
    -- * Properties
    emptyProperties,
    encodeProperties,
    decodeProperties,
    parseProperties
  )
where

import Control.Monad (unless, when)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Except (throwE)
import qualified Data.Attoparsec.ByteString as AP
import Data.Bits (shiftR)
import Data.ByteString (ByteString)
import qualified Data.ByteString as ByteString
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Word (Word16, Word32, Word8)

import Network.MQTT.Codec.Error
  ( DecodeError (..),
    ErrorClass (..)
  )
import Network.MQTT.Codec.Primitive
  ( Parsed,
    Parser,
    encodeBinary,
    encodeString,
    encodeStringPair,
    encodeVarInt,
    parseBinary,
    parseString,
    parseStringPair,
    parseVarInt,
    parseWhole,
    parseWord16,
    parseWord32,
    parseWord8,
    parsedWith
  )
import Network.MQTT.Property (Properties (..))

-- PropertyContext -------------------------------------------------------------

-- | Where a property set sits. It selects the set of properties that may
-- appear (v5 §2.2.2.2, Table 2-4).
data PropertyContext
  = ForConnect
    -- ^ CONNECT variable header
  | ForWill
    -- ^ CONNECT Will Properties (v5 §3.1.3.2)
  | ForConnack
    -- ^ CONNACK variable header
  | ForPublish
    -- ^ PUBLISH variable header
  | ForPublishAck
    -- ^ PUBACK, PUBREC, PUBREL or PUBCOMP; Table 2-4 gives them the same set
  | ForSubscribe
    -- ^ SUBSCRIBE variable header
  | ForSuback
    -- ^ SUBACK variable header
  | ForUnsubscribe
    -- ^ UNSUBSCRIBE variable header
  | ForUnsuback
    -- ^ UNSUBACK variable header
  | ForDisconnect
    -- ^ DISCONNECT variable header
  | ForAuth
    -- ^ AUTH variable header
  deriving stock (Bounded, Enum, Eq, Show)

-- Properties ------------------------------------------------------------------

-- | A property set with no property present. Its wire form is the single byte
-- 0x00 (v5 [MQTT-2.2.2-1]).
emptyProperties :: Properties
emptyProperties =
  Properties
    { propPayloadFormatIndicator = Nothing,
      propMessageExpiryInterval = Nothing,
      propContentType = Nothing,
      propResponseTopic = Nothing,
      propCorrelationData = Nothing,
      propSubscriptionIdentifiers = [],
      propSessionExpiryInterval = Nothing,
      propAssignedClientIdentifier = Nothing,
      propServerKeepAlive = Nothing,
      propAuthenticationMethod = Nothing,
      propAuthenticationData = Nothing,
      propRequestProblemInformation = Nothing,
      propWillDelayInterval = Nothing,
      propRequestResponseInformation = Nothing,
      propResponseInformation = Nothing,
      propServerReference = Nothing,
      propReasonString = Nothing,
      propReceiveMaximum = Nothing,
      propTopicAliasMaximum = Nothing,
      propTopicAlias = Nothing,
      propMaximumQoS = Nothing,
      propRetainAvailable = Nothing,
      propUserProperties = [],
      propMaximumPacketSize = Nothing,
      propWildcardSubscriptionAvailable = Nothing,
      propSubscriptionIdentifierAvailable = Nothing,
      propSharedSubscriptionAvailable = Nothing
    }

-- | Encode a property set: Property Length, then each present property in
-- identifier order, repeatable ones once per entry (v5 §2.2.2). 'Nothing' if
-- a property is not allowed in the given context (v5 §2.2.2.2), a string or
-- binary value cannot be encoded (v5 §1.5.4, §1.5.6), a Subscription
-- Identifier is above 268,435,455, the total length is above 268,435,455
-- (v5 §1.5.5), or a value is one that 'propertyStep' refuses to read (see
-- 'valuesAllowed'). A packet this library would refuse to read is not sent.
encodeProperties :: PropertyContext -> Properties -> Maybe ByteString
encodeProperties ctx p
  | not (all (allowed ctx . fst) entries && valuesAllowed p) = Nothing
  | otherwise = do
      body <- traverse encodeEntry entries
      let body' = ByteString.concat body
      len <- encodeVarInt (ByteString.length body')
      Just (len <> body')
  where
    entries = presentProperties p
    encodeEntry (ident, value) = do
      v <- value
      Just (ByteString.cons ident v)

-- | The value rules of 'propertyStep', checked when a property set is encoded:
-- the Protocol Error values (v5 §3.1.2.11.3, §3.1.2.11.4, §3.3.2.3.4,
-- §3.1.2.11.6, §3.1.2.11.7, §3.2.2.3.4, §3.2.2.3.5, §3.2.2.3.11 to §3.2.2.3.13)
-- and Payload Format Indicator above 1 (Malformed on decode). Subscription
-- Identifier values are checked when a SUBSCRIBE is built (see the engine).
valuesAllowed :: Properties -> Bool
valuesAllowed p =
  and
    [ propReceiveMaximum p /= Just 0
    , propMaximumPacketSize p /= Just 0
    , propTopicAlias p /= Just 0
    , maybe True (<= 1) (propPayloadFormatIndicator p)
    , maybe True (<= 1) (propRequestProblemInformation p)
    , maybe True (<= 1) (propRequestResponseInformation p)
    , maybe True (<= 1) (propMaximumQoS p)
    , maybe True (<= 1) (propRetainAvailable p)
    , maybe True (<= 1) (propWildcardSubscriptionAvailable p)
    , maybe True (<= 1) (propSubscriptionIdentifierAvailable p)
    , maybe True (<= 1) (propSharedSubscriptionAvailable p)
    ]

-- | Decode a property set from the front of a buffer. 'Incomplete' while the
-- buffer is shorter than the declared Property Length. Inside that length:
--
-- * an identifier that is not in Table 2-4, a property not allowed in the
--   context, or a value that overruns the length or is badly formed is
--   Malformed Packet (v5 §2.2.2.2);
-- * a property other than User Property and Subscription Identifier that
--   appears twice is Protocol Error (each property's "more than once" rule
--   in v5 §3.1.2.11 to §3.15.2.2; implementation-plan §6 Phase 2).
decodeProperties :: PropertyContext -> ByteString -> Parsed Properties
decodeProperties ctx = parsedWith (parseProperties ctx)

-- | A property set: a Variable Byte Integer Property Length, then that many
-- bytes of properties. The bytes are decoded as a unit, so a property that
-- runs past the length is Malformed Packet.
parseProperties :: PropertyContext -> Parser Properties
parseProperties ctx = do
  n <- parseVarInt
  body <- lift (AP.take n)
  either throwE pure (parseWhole (propertyList ctx) body)

-- The properties in a complete property set, in the order they appear.
propertyList :: PropertyContext -> Parser Properties
propertyList ctx = go emptyProperties
  where
    go acc = do
      done <- lift AP.atEnd
      if done
        then pure (finish acc)
        else do
          ident <- parseVarInt
          step <- maybe (throwE (malformed "unknown property identifier")) pure (propertyStep ctx ident)
          unless (allowed ctx (fromIntegral ident)) (throwE (malformed "property not allowed in this packet"))
          go =<< step acc
    finish p =
      p
        { propSubscriptionIdentifiers = reverse (propSubscriptionIdentifiers p),
          propUserProperties = reverse (propUserProperties p)
        }

-- Helpers ---------------------------------------------------------------------

malformed :: Text -> DecodeError
malformed = DecodeError MalformedPacket

duplicate :: Text -> DecodeError
duplicate name = DecodeError ProtocolError (name <> " included more than once")

-- Decode one property's value and add it to the property set.
type Step = Properties -> Parser Properties

once ::
  Text ->
  (Properties -> Maybe a) ->
  (a -> Properties -> Properties) ->
  Parser a ->
  Step
once name get put dec p
  | isJust (get p) = throwE (duplicate name)
  | otherwise = do
      v <- dec
      pure (put v p)

-- A value outside its permitted range is Protocol Error; the rule for each
-- property is cited at 'propertyStep'.
require :: Text -> (a -> Bool) -> Parser a -> Parser a
require name ok dec = do
  v <- dec
  if ok v
    then pure v
    else throwE (DecodeError ProtocolError (name <> " has an invalid value"))

-- Topic Alias 0 is a Protocol Error whose reason is 0x94, Topic Alias invalid
-- (v5 §3.3.2.3.4).
requireTopicAlias :: Parser Word16 -> Parser Word16
requireTopicAlias dec = do
  v <- dec
  if v /= 0
    then pure v
    else throwE (DecodeError TopicAliasInvalid "Topic Alias has an invalid value")

requireMalformed :: Text -> (a -> Bool) -> Parser a -> Parser a
requireMalformed name ok dec = do
  v <- dec
  if ok v
    then pure v
    else throwE (malformed (name <> " has an invalid value"))

-- The step that decodes one property, by identifier (v5 §2.2.2.2, Table 2-4).
-- Value rules, all Protocol Error: Receive Maximum 0 (v5 §3.1.2.11.3);
-- Maximum Packet Size 0 (§3.1.2.11.4, §3.2.2.3.6); Request Response
-- Information and Request Problem Information above 1 (§3.1.2.11.6,
-- §3.1.2.11.7); Maximum QoS above 1 (§3.2.2.3.4); Retain Available,
-- Wildcard Subscription Available, Subscription Identifier Available and
-- Shared Subscription Available above 1 (§3.2.2.3.5, §3.2.2.3.11 to
-- §3.2.2.3.13); Topic Alias 0 ([MQTT-3.3.2-8], §3.3.4 item 1);
-- Subscription Identifier 0 (§3.3.2.3.8, §3.8.2.1.2), or repeated in
-- SUBSCRIBE (§3.8.2.1.2).
-- Payload Format Indicator above 1 is Malformed Packet (coordinator decision;
-- the value is "either of" 0 or 1 in v5 §3.3.2.3.2 and §3.1.3.2.3, and §2.2.2.2
-- makes a value not of the specified type Malformed).
propertyStep :: PropertyContext -> Int -> Maybe Step
propertyStep ctx ident = case ident of
  0x01 -> Just (once "Payload Format Indicator" propPayloadFormatIndicator (\v p -> p {propPayloadFormatIndicator = Just v}) (requireMalformed "Payload Format Indicator" (<= 1) parseWord8))
  0x02 -> Just (once "Message Expiry Interval" propMessageExpiryInterval (\v p -> p {propMessageExpiryInterval = Just v}) parseWord32)
  0x03 -> Just (once "Content Type" propContentType (\v p -> p {propContentType = Just v}) parseString)
  0x08 -> Just (once "Response Topic" propResponseTopic (\v p -> p {propResponseTopic = Just v}) parseString)
  0x09 -> Just (once "Correlation Data" propCorrelationData (\v p -> p {propCorrelationData = Just v}) parseBinary)
  0x0B -> Just $ \p -> do
    v <- require "Subscription Identifier" (>= 1) parseVarInt
    when (ctx == ForSubscribe && not (null (propSubscriptionIdentifiers p))) (throwE (duplicate "Subscription Identifier"))
    pure (p {propSubscriptionIdentifiers = fromIntegral v : propSubscriptionIdentifiers p})
  0x11 -> Just (once "Session Expiry Interval" propSessionExpiryInterval (\v p -> p {propSessionExpiryInterval = Just v}) parseWord32)
  0x12 -> Just (once "Assigned Client Identifier" propAssignedClientIdentifier (\v p -> p {propAssignedClientIdentifier = Just v}) parseString)
  0x13 -> Just (once "Server Keep Alive" propServerKeepAlive (\v p -> p {propServerKeepAlive = Just v}) parseWord16)
  0x15 -> Just (once "Authentication Method" propAuthenticationMethod (\v p -> p {propAuthenticationMethod = Just v}) parseString)
  0x16 -> Just (once "Authentication Data" propAuthenticationData (\v p -> p {propAuthenticationData = Just v}) parseBinary)
  0x17 -> Just (once "Request Problem Information" propRequestProblemInformation (\v p -> p {propRequestProblemInformation = Just v}) (require "Request Problem Information" (<= 1) parseWord8))
  0x18 -> Just (once "Will Delay Interval" propWillDelayInterval (\v p -> p {propWillDelayInterval = Just v}) parseWord32)
  0x19 -> Just (once "Request Response Information" propRequestResponseInformation (\v p -> p {propRequestResponseInformation = Just v}) (require "Request Response Information" (<= 1) parseWord8))
  0x1A -> Just (once "Response Information" propResponseInformation (\v p -> p {propResponseInformation = Just v}) parseString)
  0x1C -> Just (once "Server Reference" propServerReference (\v p -> p {propServerReference = Just v}) parseString)
  0x1F -> Just (once "Reason String" propReasonString (\v p -> p {propReasonString = Just v}) parseString)
  0x21 -> Just (once "Receive Maximum" propReceiveMaximum (\v p -> p {propReceiveMaximum = Just v}) (require "Receive Maximum" (/= 0) parseWord16))
  0x22 -> Just (once "Topic Alias Maximum" propTopicAliasMaximum (\v p -> p {propTopicAliasMaximum = Just v}) parseWord16)
  0x23 -> Just (once "Topic Alias" propTopicAlias (\v p -> p {propTopicAlias = Just v}) (requireTopicAlias parseWord16))
  0x24 -> Just (once "Maximum QoS" propMaximumQoS (\v p -> p {propMaximumQoS = Just v}) (require "Maximum QoS" (<= 1) parseWord8))
  0x25 -> Just (once "Retain Available" propRetainAvailable (\v p -> p {propRetainAvailable = Just v}) (require "Retain Available" (<= 1) parseWord8))
  0x26 -> Just $ \p -> do
    kv <- parseStringPair
    pure (p {propUserProperties = kv : propUserProperties p})
  0x27 -> Just (once "Maximum Packet Size" propMaximumPacketSize (\v p -> p {propMaximumPacketSize = Just v}) (require "Maximum Packet Size" (/= 0) parseWord32))
  0x28 -> Just (once "Wildcard Subscription Available" propWildcardSubscriptionAvailable (\v p -> p {propWildcardSubscriptionAvailable = Just v}) (require "Wildcard Subscription Available" (<= 1) parseWord8))
  0x29 -> Just (once "Subscription Identifier Available" propSubscriptionIdentifierAvailable (\v p -> p {propSubscriptionIdentifierAvailable = Just v}) (require "Subscription Identifier Available" (<= 1) parseWord8))
  0x2A -> Just (once "Shared Subscription Available" propSharedSubscriptionAvailable (\v p -> p {propSharedSubscriptionAvailable = Just v}) (require "Shared Subscription Available" (<= 1) parseWord8))
  _ -> Nothing

-- Which contexts may carry an identifier (v5 §2.2.2.2, Table 2-4).
allowed :: PropertyContext -> Word8 -> Bool
allowed ctx ident = ctx `elem` contexts
  where
    contexts = case ident of
      0x01 -> [ForPublish, ForWill]
      0x02 -> [ForPublish, ForWill]
      0x03 -> [ForPublish, ForWill]
      0x08 -> [ForPublish, ForWill]
      0x09 -> [ForPublish, ForWill]
      0x0B -> [ForPublish, ForSubscribe]
      0x11 -> [ForConnect, ForConnack, ForDisconnect]
      0x12 -> [ForConnack]
      0x13 -> [ForConnack]
      0x15 -> [ForConnect, ForConnack, ForAuth]
      0x16 -> [ForConnect, ForConnack, ForAuth]
      0x17 -> [ForConnect]
      0x18 -> [ForWill]
      0x19 -> [ForConnect]
      0x1A -> [ForConnack]
      0x1C -> [ForConnack, ForDisconnect]
      0x1F -> [ForConnack, ForPublishAck, ForSuback, ForUnsuback, ForDisconnect, ForAuth]
      0x21 -> [ForConnect, ForConnack]
      0x22 -> [ForConnect, ForConnack]
      0x23 -> [ForPublish]
      0x24 -> [ForConnack]
      0x25 -> [ForConnack]
      0x26 -> [minBound .. maxBound]
      0x27 -> [ForConnect, ForConnack]
      0x28 -> [ForConnack]
      0x29 -> [ForConnack]
      0x2A -> [ForConnack]
      _ -> []

-- Present properties, in identifier order, with encoded values.
presentProperties :: Properties -> [(Word8, Maybe ByteString)]
presentProperties p =
  concat
    [ opt 0x01 byte (propPayloadFormatIndicator p),
      opt 0x02 word32 (propMessageExpiryInterval p),
      opt 0x03 encodeString (propContentType p),
      opt 0x08 encodeString (propResponseTopic p),
      opt 0x09 encodeBinary (propCorrelationData p),
      [(0x0B, encodeVarInt (fromIntegral v)) | v <- propSubscriptionIdentifiers p],
      opt 0x11 word32 (propSessionExpiryInterval p),
      opt 0x12 encodeString (propAssignedClientIdentifier p),
      opt 0x13 word16 (propServerKeepAlive p),
      opt 0x15 encodeString (propAuthenticationMethod p),
      opt 0x16 encodeBinary (propAuthenticationData p),
      opt 0x17 byte (propRequestProblemInformation p),
      opt 0x18 word32 (propWillDelayInterval p),
      opt 0x19 byte (propRequestResponseInformation p),
      opt 0x1A encodeString (propResponseInformation p),
      opt 0x1C encodeString (propServerReference p),
      opt 0x1F encodeString (propReasonString p),
      opt 0x21 word16 (propReceiveMaximum p),
      opt 0x22 word16 (propTopicAliasMaximum p),
      opt 0x23 word16 (propTopicAlias p),
      opt 0x24 byte (propMaximumQoS p),
      opt 0x25 byte (propRetainAvailable p),
      [(0x26, encodeStringPair kv) | kv <- propUserProperties p],
      opt 0x27 word32 (propMaximumPacketSize p),
      opt 0x28 byte (propWildcardSubscriptionAvailable p),
      opt 0x29 byte (propSubscriptionIdentifierAvailable p),
      opt 0x2A byte (propSharedSubscriptionAvailable p)
    ]
  where
    opt ident enc = maybe [] (\v -> [(ident, enc v)])
    byte = Just . ByteString.singleton
    word16 :: Word16 -> Maybe ByteString
    word16 v = Just (ByteString.pack [fromIntegral (v `shiftR` 8), fromIntegral v])
    word32 :: Word32 -> Maybe ByteString
    word32 v =
      Just
        ( ByteString.pack
            [ fromIntegral (v `shiftR` 24),
              fromIntegral (v `shiftR` 16),
              fromIntegral (v `shiftR` 8),
              fromIntegral v
            ]
        )
