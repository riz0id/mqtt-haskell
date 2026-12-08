{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE OverloadedStrings #-}

module Network.MQTT.Codec.Property
  (
    PropertyContext (..),
    Field,
    encodeFields,
    connectFields,
    willFields,
    connAckFields,
    publishFields,
    ackFields,
    subscribeFields,
    unsubscribeFields,
    disconnectFields,
    authFields,
    Entry,
    parseEntries,
    connectFromEntries,
    willFromEntries,
    connAckFromEntries,
    publishFromEntries,
    ackFromEntries,
    subscribeFromEntries,
    unsubscribeFromEntries,
    disconnectFromEntries,
    authFromEntries
  )
where

import Control.Monad (unless)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Except (throwE)
import Data.Attoparsec.ByteString qualified as AP
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Default (def)
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16, Word32, Word8)

import Network.MQTT.Codec.Error
  ( DecodeError (..),
    ErrorClass (..),
    malformed,
    protocolError
  )
import Network.MQTT.Codec.Primitive
  ( Parser,
    encodeBinary,
    encodeString,
    encodeStringPair,
    encodeVarInt,
    encodeWord16,
    encodeWord32,
    parseBinary,
    parseString,
    parseStringPair,
    parseVarInt,
    parseWhole,
    parseWord16,
    parseWord32,
    parseWord8
  )
import Network.MQTT.Packet.Ack qualified as Ack
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect qualified as Disconnect
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe qualified as Subscribe
import Network.MQTT.Packet.Unsubscribe qualified as Unsubscribe
import Network.MQTT.Property
  ( KeepAlive (..),
    MessageExpiryInterval (..),
    PacketSize (..),
    ReceiveMaximum (..),
    SessionExpiryInterval (..),
    SubscriptionIdentifier (..),
    TopicAlias (..),
    integralToSubscriptionIdentifier
  )
import Network.MQTT.QoS (QoS (..))

data PropertyContext
  = ForConnect
  | ForWill
  | ForConnack
  | ForPublish
  | ForAck
  | ForSubscribe
  | ForUnsubscribe
  | ForDisconnect
  | ForAuth
  deriving stock (Bounded, Enum, Eq, Show)

type Field = (Word8, Maybe ByteString)

encodeFields :: [Field] -> Maybe ByteString
encodeFields fields = do
  body <- ByteString.concat <$> traverse entry fields
  len <- encodeVarInt (ByteString.length body)
  Just (len <> body)
  where
    entry (ident, value) = ByteString.cons ident <$> value

whenNot :: Eq a => a -> Word8 -> (a -> Maybe ByteString) -> a -> [Field]
whenNot d ident enc x
  | x == d = []
  | otherwise = [(ident, enc x)]

whenJust :: Word8 -> (a -> Maybe ByteString) -> Maybe a -> [Field]
whenJust ident enc = maybe [] (\x -> [(ident, enc x)])

each :: Word8 -> (a -> Maybe ByteString) -> [a] -> [Field]
each ident enc xs = [(ident, enc x) | x <- xs]

connectFields :: Connect.ConnectProperties -> [Field]
connectFields c@Connect.ConnectProperties {Connect.propUserProperties = users} =
  concat
    [ whenNot SessionEndsOnClose 0x11 sessionExpiry (Connect.propSessionExpiryInterval c),
      whenNot Text.empty 0x15 encodeString (Connect.propAuthenticationMethod c),
      whenNot ByteString.empty 0x16 encodeBinary (Connect.propAuthenticationData c),
      whenNot True 0x17 flag (Connect.propRequestProblemInformation c),
      whenNot False 0x19 flag (Connect.propRequestResponseInformation c),
      whenNot def 0x21 receiveMaximum (Connect.propReceiveMaximum c),
      whenNot 0 0x22 word16 (Connect.propTopicAliasMaximum c),
      each 0x26 encodeStringPair users,
      whenNot def 0x27 packetSize (Connect.propMaximumPacketSize c)
    ]

willFields :: Connect.WillProperties -> [Field]
willFields w@Connect.WillProperties {Connect.propUserProperties = users} =
  concat
    [ whenNot False 0x01 flag (Connect.propPayloadFormatIndicator w),
      whenNot def 0x02 messageExpiry (Connect.propMessageExpiryInterval w),
      whenJust 0x03 encodeString (Connect.propContentType w),
      whenJust 0x08 encodeString (Connect.propResponseTopic w),
      whenJust 0x09 encodeBinary (Connect.propCorrelationData w),
      whenNot 0 0x18 word32 (Connect.propWillDelayInterval w),
      each 0x26 encodeStringPair users
    ]

connAckFields :: ConnAck.ConnAckProperties -> [Field]
connAckFields a =
  concat
    [ whenNot SessionEndsOnClose 0x11 sessionExpiry (ConnAck.propSessionExpiryInterval a),
      whenNot Text.empty 0x12 encodeString (ConnAck.propAssignedClientIdentifier a),
      whenNot def 0x13 keepAlive (ConnAck.propServerKeepAlive a),
      whenNot Text.empty 0x15 encodeString (ConnAck.propAuthenticationMethod a),
      whenNot ByteString.empty 0x16 encodeBinary (ConnAck.propAuthenticationData a),
      whenNot Text.empty 0x1A encodeString (ConnAck.propResponseInformation a),
      whenNot Text.empty 0x1C encodeString (ConnAck.propServerReference a),
      whenNot Text.empty 0x1F encodeString (ConnAck.propReasonString a),
      whenNot def 0x21 receiveMaximum (ConnAck.propReceiveMaximum a),
      whenNot 0 0x22 word16 (ConnAck.propTopicAliasMaximum a),
      whenNot ExactlyOnce 0x24 qosByte (ConnAck.propMaximumQoS a),
      whenNot True 0x25 flag (ConnAck.propRetainAvailable a),
      each 0x26 encodeStringPair (ConnAck.propUserProperties a),
      whenNot def 0x27 packetSize (ConnAck.propMaximumPacketSize a),
      whenNot True 0x28 flag (ConnAck.propWildcardSubscriptionAvailable a),
      whenNot True 0x29 flag (ConnAck.propSubscriptionIdentifierAvailable a),
      whenNot True 0x2A flag (ConnAck.propSharedSubscriptionAvailable a)
    ]

publishFields :: Publish.PublishProperties -> [Field]
publishFields p =
  concat
    [ whenNot False 0x01 flag (Publish.propPayloadFormatIndicator p),
      whenNot def 0x02 messageExpiry (Publish.propMessageExpiryInterval p),
      whenJust 0x03 encodeString (Publish.propContentType p),
      whenJust 0x08 encodeString (Publish.propResponseTopic p),
      whenJust 0x09 encodeBinary (Publish.propCorrelationData p),
      each 0x0B subscriptionIdentifier (Publish.propSubscriptionIdentifiers p),
      whenNot def 0x23 topicAlias (Publish.propTopicAlias p),
      each 0x26 encodeStringPair (Publish.propUserProperties p)
    ]

ackFields :: Ack.AckProperties -> [Field]
ackFields a =
  whenJust 0x1F encodeString (Ack.propReasonString a)
    ++ each 0x26 encodeStringPair (Ack.propUserProperties a)

subscribeFields :: Subscribe.SubscribeProperties -> [Field]
subscribeFields s =
  whenJust 0x0B subscriptionIdentifier (Subscribe.propSubscriptionIdentifier s)
    ++ each 0x26 encodeStringPair (Subscribe.propUserProperties s)

unsubscribeFields :: Unsubscribe.UnsubscribeProperties -> [Field]
unsubscribeFields u = each 0x26 encodeStringPair (Unsubscribe.propUserProperties u)

disconnectFields :: Disconnect.DisconnectProperties -> [Field]
disconnectFields d =
  concat
    [ whenNot 0 0x11 word32 (Disconnect.propSessionExpiryInterval d),
      whenNot Text.empty 0x1C encodeString (Disconnect.propServerReference d),
      whenJust 0x1F encodeString (Disconnect.propReasonString d),
      each 0x26 encodeStringPair (Disconnect.propUserProperties d)
    ]

authFields :: Auth.AuthProperties -> [Field]
authFields a =
  concat
    [ whenNot Text.empty 0x15 encodeString (Auth.propAuthenticationMethod a),
      whenNot ByteString.empty 0x16 encodeBinary (Auth.propAuthenticationData a),
      whenJust 0x1F encodeString (Auth.propReasonString a),
      each 0x26 encodeStringPair (Auth.propUserProperties a)
    ]

flag :: Bool -> Maybe ByteString
flag b = Just (ByteString.singleton (if b then 1 else 0))

qosByte :: QoS -> Maybe ByteString
qosByte q = Just (ByteString.singleton (fromIntegral (fromEnum q)))

word16 :: Word16 -> Maybe ByteString
word16 = Just . encodeWord16

word32 :: Word32 -> Maybe ByteString
word32 = Just . encodeWord32

sessionExpiry :: SessionExpiryInterval -> Maybe ByteString
sessionExpiry = word32 . getSessionExpiryInterval

keepAlive :: KeepAlive -> Maybe ByteString
keepAlive = word16 . getKeepAlive

receiveMaximum :: ReceiveMaximum -> Maybe ByteString
receiveMaximum (ReceiveMaximum 0) = Nothing
receiveMaximum r = word16 (getReceiveMaximum r)

packetSize :: PacketSize -> Maybe ByteString
packetSize = word32 . getPacketSize

topicAlias :: TopicAlias -> Maybe ByteString
topicAlias = word16 . getTopicAlias

messageExpiry :: MessageExpiryInterval -> Maybe ByteString
messageExpiry = word32 . fromMaybe 0 . getMessageExpiryInterval

subscriptionIdentifier :: SubscriptionIdentifier -> Maybe ByteString
subscriptionIdentifier = encodeVarInt . fromIntegral . getSubscriptionIdentifier

data PropertyValue
  = PByte Word8
  | PWord16 Word16
  | PWord32 Word32
  | PVarInt Int
  | PString Text
  | PBinary ByteString
  | PStringPair Text Text

type Entry = (Word8, PropertyValue)

parseEntries :: PropertyContext -> Parser [Entry]
parseEntries ctx = do
  n <- parseVarInt
  body <- lift (AP.take n)
  either throwE pure (parseWhole (entries ctx) body)

entries :: PropertyContext -> Parser [Entry]
entries ctx = do
  done <- lift AP.atEnd
  if done
    then pure []
    else do
      ident <- parseVarInt
      (contexts, parseValue) <- maybe (throwE (malformed "unknown property identifier")) pure (propertyRule ident)
      unless (ctx `elem` contexts) (throwE (malformed "property not allowed in this packet"))
      value <- parseValue
      ((fromIntegral ident, value) :) <$> entries ctx

-- | The contexts a property may appear in, and the parser of its value.
propertyRule :: Int -> Maybe ([PropertyContext], Parser PropertyValue)
propertyRule ident =
  case ident of
    0x01 -> Just ([ForPublish, ForWill], PByte <$> parseWord8)
    0x02 -> Just ([ForPublish, ForWill], PWord32 <$> parseWord32)
    0x03 -> Just ([ForPublish, ForWill], PString <$> parseString)
    0x08 -> Just ([ForPublish, ForWill], PString <$> parseString)
    0x09 -> Just ([ForPublish, ForWill], PBinary <$> parseBinary)
    0x0B -> Just ([ForPublish, ForSubscribe], PVarInt <$> parseVarInt)
    0x11 -> Just ([ForConnect, ForConnack, ForDisconnect], PWord32 <$> parseWord32)
    0x12 -> Just ([ForConnack], PString <$> parseString)
    0x13 -> Just ([ForConnack], PWord16 <$> parseWord16)
    0x15 -> Just ([ForConnect, ForConnack, ForAuth], PString <$> parseString)
    0x16 -> Just ([ForConnect, ForConnack, ForAuth], PBinary <$> parseBinary)
    0x17 -> Just ([ForConnect], PByte <$> parseWord8)
    0x18 -> Just ([ForWill], PWord32 <$> parseWord32)
    0x19 -> Just ([ForConnect], PByte <$> parseWord8)
    0x1A -> Just ([ForConnack], PString <$> parseString)
    0x1C -> Just ([ForConnack, ForDisconnect], PString <$> parseString)
    0x1F -> Just ([ForConnack, ForAck, ForDisconnect, ForAuth], PString <$> parseString)
    0x21 -> Just ([ForConnect, ForConnack], PWord16 <$> parseWord16)
    0x22 -> Just ([ForConnect, ForConnack], PWord16 <$> parseWord16)
    0x23 -> Just ([ForPublish], PWord16 <$> parseWord16)
    0x24 -> Just ([ForConnack], PByte <$> parseWord8)
    0x25 -> Just ([ForConnack], PByte <$> parseWord8)
    0x26 -> Just ([minBound .. maxBound], uncurry PStringPair <$> parseStringPair)
    0x27 -> Just ([ForConnect, ForConnack], PWord32 <$> parseWord32)
    0x28 -> Just ([ForConnack], PByte <$> parseWord8)
    0x29 -> Just ([ForConnack], PByte <$> parseWord8)
    0x2A -> Just ([ForConnack], PByte <$> parseWord8)
    _ -> Nothing

once :: Text -> (PropertyValue -> Either DecodeError a) -> Word8 -> [Entry] -> Either DecodeError (Maybe a)
once name p ident es = case [v | (i, v) <- es, i == ident] of
  [] -> Right Nothing
  [v] -> Just <$> p v
  _ -> Left (duplicate name)

repeated :: (PropertyValue -> Either DecodeError a) -> Word8 -> [Entry] -> Either DecodeError [a]
repeated p ident es = traverse p [v | (i, v) <- es, i == ident]

asByte :: PropertyValue -> Either DecodeError Word8
asByte (PByte b) = Right b
asByte _ = Left unexpectedShape

asWord16 :: PropertyValue -> Either DecodeError Word16
asWord16 (PWord16 n) = Right n
asWord16 _ = Left unexpectedShape

asWord32 :: PropertyValue -> Either DecodeError Word32
asWord32 (PWord32 n) = Right n
asWord32 _ = Left unexpectedShape

asVarInt :: PropertyValue -> Either DecodeError Int
asVarInt (PVarInt n) = Right n
asVarInt _ = Left unexpectedShape

asText :: PropertyValue -> Either DecodeError Text
asText (PString t) = Right t
asText _ = Left unexpectedShape

asBinary :: PropertyValue -> Either DecodeError ByteString
asBinary (PBinary b) = Right b
asBinary _ = Left unexpectedShape

asStringPair :: PropertyValue -> Either DecodeError (Text, Text)
asStringPair (PStringPair k v) = Right (k, v)
asStringPair _ = Left unexpectedShape

-- | A value of the wrong shape for its identifier. 'propertyRule' gives each
-- identifier one shape, so this is not reached.
unexpectedShape :: DecodeError
unexpectedShape = malformed "unexpected property value"

sessionExpiryValue :: PropertyValue -> Either DecodeError SessionExpiryInterval
sessionExpiryValue = fmap SessionExpiryInterval . asWord32

keepAliveValue :: PropertyValue -> Either DecodeError KeepAlive
keepAliveValue = fmap KeepAlive . asWord16

messageExpiryValue :: PropertyValue -> Either DecodeError MessageExpiryInterval
messageExpiryValue = fmap (MessageExpiryInterval . Just) . asWord32

receiveMaximumValue :: PropertyValue -> Either DecodeError ReceiveMaximum
receiveMaximumValue v = ReceiveMaximum <$> (asWord16 v >>= require "Receive Maximum" (/= 0))

packetSizeValue :: PropertyValue -> Either DecodeError PacketSize
packetSizeValue v = PacketSize <$> (asWord32 v >>= require "Maximum Packet Size" (/= 0))

topicAliasValue :: PropertyValue -> Either DecodeError TopicAlias
topicAliasValue v = TopicAlias <$> (asWord16 v >>= requireTopicAlias)

subscriptionIdentifierValue :: PropertyValue -> Either DecodeError SubscriptionIdentifier
subscriptionIdentifierValue v = do
  n <- asVarInt v
  maybe (Left (protocolError "Subscription Identifier has an invalid value")) pure (integralToSubscriptionIdentifier n)

connectFromEntries :: [Entry] -> Either DecodeError Connect.ConnectProperties
connectFromEntries es = do
  sessionExpiryV <- once "Session Expiry Interval" sessionExpiryValue 0x11 es
  authMethod <- once "Authentication Method" asText 0x15 es
  authData <- once "Authentication Data" asBinary 0x16 es
  problemInfo <- once "Request Problem Information" (flagValue protocolError "Request Problem Information") 0x17 es
  responseInfo <- once "Request Response Information" (flagValue protocolError "Request Response Information") 0x19 es
  receiveMax <- once "Receive Maximum" receiveMaximumValue 0x21 es
  aliasMax <- once "Topic Alias Maximum" asWord16 0x22 es
  users <- repeated asStringPair 0x26 es
  maxPacket <- once "Maximum Packet Size" packetSizeValue 0x27 es
  pure
    Connect.ConnectProperties
      { Connect.propSessionExpiryInterval = fromMaybe SessionEndsOnClose sessionExpiryV,
        Connect.propAuthenticationMethod = fromMaybe Text.empty authMethod,
        Connect.propAuthenticationData = fromMaybe ByteString.empty authData,
        Connect.propRequestProblemInformation = fromMaybe True problemInfo,
        Connect.propRequestResponseInformation = fromMaybe False responseInfo,
        Connect.propReceiveMaximum = fromMaybe def receiveMax,
        Connect.propTopicAliasMaximum = fromMaybe 0 aliasMax,
        Connect.propUserProperties = users,
        Connect.propMaximumPacketSize = fromMaybe def maxPacket
      }

willFromEntries :: [Entry] -> Either DecodeError Connect.WillProperties
willFromEntries es = do
  payloadFormat <- once "Payload Format Indicator" (flagValue malformed "Payload Format Indicator") 0x01 es
  expiry <- once "Message Expiry Interval" messageExpiryValue 0x02 es
  contentType <- once "Content Type" asText 0x03 es
  responseTopic <- once "Response Topic" asText 0x08 es
  correlation <- once "Correlation Data" asBinary 0x09 es
  willDelay <- once "Will Delay Interval" asWord32 0x18 es
  users <- repeated asStringPair 0x26 es
  pure
    Connect.WillProperties
      { Connect.propPayloadFormatIndicator = fromMaybe False payloadFormat,
        Connect.propMessageExpiryInterval = fromMaybe NoMessageExpiryInterval expiry,
        Connect.propContentType = contentType,
        Connect.propResponseTopic = responseTopic,
        Connect.propCorrelationData = correlation,
        Connect.propWillDelayInterval = fromMaybe 0 willDelay,
        Connect.propUserProperties = users
      }

connAckFromEntries :: [Entry] -> Either DecodeError ConnAck.ConnAckProperties
connAckFromEntries es = do
  sessionExpiryV <- once "Session Expiry Interval" sessionExpiryValue 0x11 es
  clientId <- once "Assigned Client Identifier" asText 0x12 es
  serverKeepAlive <- once "Server Keep Alive" keepAliveValue 0x13 es
  authMethod <- once "Authentication Method" asText 0x15 es
  authData <- once "Authentication Data" asBinary 0x16 es
  responseInfo <- once "Response Information" asText 0x1A es
  serverRef <- once "Server Reference" asText 0x1C es
  reasonString <- once "Reason String" asText 0x1F es
  receiveMax <- once "Receive Maximum" receiveMaximumValue 0x21 es
  aliasMax <- once "Topic Alias Maximum" asWord16 0x22 es
  maxQoS <- once "Maximum QoS" maximumQoSValue 0x24 es
  retain <- once "Retain Available" (flagValue protocolError "Retain Available") 0x25 es
  users <- repeated asStringPair 0x26 es
  maxPacket <- once "Maximum Packet Size" packetSizeValue 0x27 es
  wildcard <- once "Wildcard Subscription Available" (flagValue protocolError "Wildcard Subscription Available") 0x28 es
  subIdAvailable <- once "Subscription Identifier Available" (flagValue protocolError "Subscription Identifier Available") 0x29 es
  shared <- once "Shared Subscription Available" (flagValue protocolError "Shared Subscription Available") 0x2A es
  pure
    ConnAck.ConnAckProperties
      { ConnAck.propSessionExpiryInterval = fromMaybe SessionEndsOnClose sessionExpiryV,
        ConnAck.propAssignedClientIdentifier = fromMaybe Text.empty clientId,
        ConnAck.propServerKeepAlive = fromMaybe def serverKeepAlive,
        ConnAck.propAuthenticationMethod = fromMaybe Text.empty authMethod,
        ConnAck.propAuthenticationData = fromMaybe ByteString.empty authData,
        ConnAck.propResponseInformation = fromMaybe Text.empty responseInfo,
        ConnAck.propServerReference = fromMaybe Text.empty serverRef,
        ConnAck.propReasonString = fromMaybe Text.empty reasonString,
        ConnAck.propReceiveMaximum = fromMaybe def receiveMax,
        ConnAck.propTopicAliasMaximum = fromMaybe 0 aliasMax,
        ConnAck.propMaximumQoS = fromMaybe ExactlyOnce maxQoS,
        ConnAck.propRetainAvailable = fromMaybe True retain,
        ConnAck.propUserProperties = users,
        ConnAck.propMaximumPacketSize = fromMaybe def maxPacket,
        ConnAck.propWildcardSubscriptionAvailable = fromMaybe True wildcard,
        ConnAck.propSubscriptionIdentifierAvailable = fromMaybe True subIdAvailable,
        ConnAck.propSharedSubscriptionAvailable = fromMaybe True shared
      }

publishFromEntries :: [Entry] -> Either DecodeError Publish.PublishProperties
publishFromEntries es = do
  payloadFormat <- once "Payload Format Indicator" (flagValue malformed "Payload Format Indicator") 0x01 es
  expiry <- once "Message Expiry Interval" messageExpiryValue 0x02 es
  contentType <- once "Content Type" asText 0x03 es
  responseTopic <- once "Response Topic" asText 0x08 es
  correlation <- once "Correlation Data" asBinary 0x09 es
  subIds <- repeated subscriptionIdentifierValue 0x0B es
  alias <- once "Topic Alias" topicAliasValue 0x23 es
  users <- repeated asStringPair 0x26 es
  pure
    Publish.PublishProperties
      { Publish.propPayloadFormatIndicator = fromMaybe False payloadFormat,
        Publish.propMessageExpiryInterval = fromMaybe NoMessageExpiryInterval expiry,
        Publish.propContentType = contentType,
        Publish.propResponseTopic = responseTopic,
        Publish.propCorrelationData = correlation,
        Publish.propSubscriptionIdentifiers = subIds,
        Publish.propTopicAlias = fromMaybe NoTopicAlias alias,
        Publish.propUserProperties = users
      }

ackFromEntries :: [Entry] -> Either DecodeError Ack.AckProperties
ackFromEntries es = do
  reasonString <- once "Reason String" asText 0x1F es
  users <- repeated asStringPair 0x26 es
  pure Ack.AckProperties {Ack.propReasonString = reasonString, Ack.propUserProperties = users}

subscribeFromEntries :: [Entry] -> Either DecodeError Subscribe.SubscribeProperties
subscribeFromEntries es = do
  subId <- once "Subscription Identifier" subscriptionIdentifierValue 0x0B es
  users <- repeated asStringPair 0x26 es
  pure Subscribe.SubscribeProperties {Subscribe.propSubscriptionIdentifier = subId, Subscribe.propUserProperties = users}

unsubscribeFromEntries :: [Entry] -> Either DecodeError Unsubscribe.UnsubscribeProperties
unsubscribeFromEntries es = do
  users <- repeated asStringPair 0x26 es
  pure Unsubscribe.UnsubscribeProperties {Unsubscribe.propUserProperties = users}

disconnectFromEntries :: [Entry] -> Either DecodeError Disconnect.DisconnectProperties
disconnectFromEntries es = do
  sessionExpiryV <- once "Session Expiry Interval" asWord32 0x11 es
  serverRef <- once "Server Reference" asText 0x1C es
  reasonString <- once "Reason String" asText 0x1F es
  users <- repeated asStringPair 0x26 es
  pure
    Disconnect.DisconnectProperties
      { Disconnect.propSessionExpiryInterval = fromMaybe 0 sessionExpiryV,
        Disconnect.propServerReference = fromMaybe Text.empty serverRef,
        Disconnect.propReasonString = reasonString,
        Disconnect.propUserProperties = users
      }

authFromEntries :: [Entry] -> Either DecodeError Auth.AuthProperties
authFromEntries es = do
  authMethod <- once "Authentication Method" asText 0x15 es
  authData <- once "Authentication Data" asBinary 0x16 es
  reasonString <- once "Reason String" asText 0x1F es
  users <- repeated asStringPair 0x26 es
  pure
    Auth.AuthProperties
      { Auth.propAuthenticationMethod = fromMaybe Text.empty authMethod,
        Auth.propAuthenticationData = fromMaybe ByteString.empty authData,
        Auth.propReasonString = reasonString,
        Auth.propUserProperties = users
      }

duplicate :: Text -> DecodeError
duplicate name = DecodeError ProtocolError (name <> " included more than once")

require :: Text -> (a -> Bool) -> a -> Either DecodeError a
require name ok v =
  if ok v
    then pure v
    else Left (DecodeError ProtocolError (name <> " has an invalid value"))

requireTopicAlias :: Word16 -> Either DecodeError Word16
requireTopicAlias v =
  if v /= 0
    then pure v
    else Left (DecodeError TopicAliasInvalid "Topic Alias has an invalid value")

flagValue :: (Text -> DecodeError) -> Text -> PropertyValue -> Either DecodeError Bool
flagValue err name v = do
  b <- asByte v
  case b of
    0 -> pure False
    1 -> pure True
    _ -> Left (err (name <> " has an invalid value"))

maximumQoSValue :: PropertyValue -> Either DecodeError QoS
maximumQoSValue v = do
  b <- asByte v
  case b of
    0 -> pure AtMostOnce
    1 -> pure AtLeastOnce
    _ -> Left (protocolError "Maximum QoS has an invalid value")
