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
    topicAliasFromEntries,
    ackFromEntries,
    subscribeFromEntries,
    unsubscribeFromEntries,
    disconnectFromEntries,
    authFromEntries
  )
where

import Control.Monad (unless)
import Control.Monad.Except (MonadError (..), liftEither)
import Control.Monad.Trans.Class (lift)
import Data.Attoparsec.ByteString qualified as AP
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Default (def)
import Data.IntMap.Strict (IntMap)
import Data.IntMap.Strict qualified as IntMap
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
import Network.MQTT.Core (ClientId (..), ClientIdError, QoS (..), mkClientId, qosToWord8)
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Topic (TopicName (..), TopicNameError, mkTopicName, renderTopicName)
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
    ReasonString (..),
    ReceiveMaximum (..),
    getMessageExpiryInterval,
    SessionExpiryInterval (..),
    SubscriptionIdentifier (..),
    TopicAlias (..),
    TopicAliasMaximum (..),
    WillDelayInterval (..),
    integralToSubscriptionIdentifier
  )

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

data Property
  = PropPayloadFormatIndicator
  | PropMessageExpiryInterval
  | PropContentType
  | PropResponseTopic
  | PropCorrelationData
  | PropSubscriptionIdentifier
  | PropSessionExpiryInterval
  | PropAssignedClientIdentifier
  | PropServerKeepAlive
  | PropAuthenticationMethod
  | PropAuthenticationData
  | PropRequestProblemInformation
  | PropWillDelayInterval
  | PropRequestResponseInformation
  | PropResponseInformation
  | PropServerReference
  | PropReasonString
  | PropReceiveMaximum
  | PropTopicAliasMaximum
  | PropTopicAlias
  | PropMaximumQoS
  | PropRetainAvailable
  | PropUserProperty
  | PropMaximumPacketSize
  | PropWildcardSubscriptionAvailable
  | PropSubscriptionIdentifierAvailable
  | PropSharedSubscriptionAvailable
  deriving stock (Bounded, Enum, Eq, Show)

type Field = (Word8, Maybe ByteString)

encodeFields :: [Field] -> Maybe ByteString
encodeFields fields = do
  body <- ByteString.concat <$> traverse entry fields
  len <- encodeVarInt (ByteString.length body)
  Just (len <> body)
  where
    entry (ident, value) = ByteString.cons ident <$> value

whenNot :: Eq a => a -> Property -> (a -> Maybe ByteString) -> a -> [Field]
whenNot d property enc x
  | x == d = []
  | otherwise = [(propertyId property, enc x)]

whenJust :: Property -> (a -> Maybe ByteString) -> Maybe a -> [Field]
whenJust property enc = maybe [] (\x -> [(propertyId property, enc x)])

each :: Property -> (a -> Maybe ByteString) -> [a] -> [Field]
each property enc xs = [(propertyId property, enc x) | x <- xs]

connectFields :: Connect.ConnectProperties -> [Field]
connectFields c@Connect.ConnectProperties {Connect.propUserProperties = users} =
  concat
    [ whenNot SessionEndsOnClose PropSessionExpiryInterval sessionExpiry (Connect.propSessionExpiryInterval c),
      whenNot Text.empty PropAuthenticationMethod encodeString (Connect.propAuthenticationMethod c),
      whenNot ByteString.empty PropAuthenticationData encodeBinary (Connect.propAuthenticationData c),
      whenNot True PropRequestProblemInformation flag (Connect.propRequestProblemInformation c),
      whenNot False PropRequestResponseInformation flag (Connect.propRequestResponseInformation c),
      whenNot def PropReceiveMaximum receiveMaximum (Connect.propReceiveMaximum c),
      whenNot def PropTopicAliasMaximum topicAliasMaximum (Connect.propTopicAliasMaximum c),
      each PropUserProperty encodeStringPair users,
      whenNot def PropMaximumPacketSize packetSize (Connect.propMaximumPacketSize c)
    ]

willFields :: Connect.WillProperties -> [Field]
willFields w@Connect.WillProperties {Connect.propUserProperties = users} =
  concat
    [ whenNot False PropPayloadFormatIndicator flag (Connect.propPayloadFormatIndicator w),
      whenNot def PropMessageExpiryInterval messageExpiry (Connect.propMessageExpiryInterval w),
      whenJust PropContentType encodeString (Connect.propContentType w),
      whenJust PropResponseTopic topicNameString (Connect.propResponseTopic w),
      whenJust PropCorrelationData encodeBinary (Connect.propCorrelationData w),
      whenNot def PropWillDelayInterval willDelayInterval (Connect.propWillDelayInterval w),
      each PropUserProperty encodeStringPair users
    ]

connAckFields :: ConnAck.ConnAckProperties -> [Field]
connAckFields a =
  concat
    [ whenJust PropSessionExpiryInterval sessionExpiry (ConnAck.propSessionExpiryInterval a),
      whenNot def PropAssignedClientIdentifier clientIdString (ConnAck.propAssignedClientIdentifier a),
      whenJust PropServerKeepAlive keepAlive (ConnAck.propServerKeepAlive a),
      whenNot Text.empty PropAuthenticationMethod encodeString (ConnAck.propAuthenticationMethod a),
      whenNot ByteString.empty PropAuthenticationData encodeBinary (ConnAck.propAuthenticationData a),
      whenNot Text.empty PropResponseInformation encodeString (ConnAck.propResponseInformation a),
      whenNot Text.empty PropServerReference encodeString (ConnAck.propServerReference a),
      whenJust PropReasonString encodeString (getReasonString (ConnAck.propReasonString a)),
      whenNot def PropReceiveMaximum receiveMaximum (ConnAck.propReceiveMaximum a),
      whenNot def PropTopicAliasMaximum topicAliasMaximum (ConnAck.propTopicAliasMaximum a),
      whenNot ExactlyOnce PropMaximumQoS qosByte (ConnAck.propMaximumQoS a),
      whenNot True PropRetainAvailable flag (ConnAck.propRetainAvailable a),
      each PropUserProperty encodeStringPair (ConnAck.propUserProperties a),
      whenNot def PropMaximumPacketSize packetSize (ConnAck.propMaximumPacketSize a),
      whenNot True PropWildcardSubscriptionAvailable flag (ConnAck.propWildcardSubscriptionAvailable a),
      whenNot True PropSubscriptionIdentifierAvailable flag (ConnAck.propSubscriptionIdentifierAvailable a),
      whenNot True PropSharedSubscriptionAvailable flag (ConnAck.propSharedSubscriptionAvailable a)
    ]

publishFields :: Maybe TopicAlias -> Publish.PublishProperties -> [Field]
publishFields alias p =
  concat
    [ whenNot False PropPayloadFormatIndicator flag (Publish.propPayloadFormatIndicator p),
      whenNot def PropMessageExpiryInterval messageExpiry (Publish.propMessageExpiryInterval p),
      whenJust PropContentType encodeString (Publish.propContentType p),
      whenJust PropResponseTopic topicNameString (Publish.propResponseTopic p),
      whenJust PropCorrelationData encodeBinary (Publish.propCorrelationData p),
      each PropSubscriptionIdentifier subscriptionIdentifier (Publish.propSubscriptionIdentifiers p),
      whenNot NoTopicAlias PropTopicAlias topicAlias (fromMaybe NoTopicAlias alias),
      each PropUserProperty encodeStringPair (Publish.propUserProperties p)
    ]

ackFields :: Ack.AckProperties -> [Field]
ackFields a =
  whenJust PropReasonString encodeString (getReasonString (Ack.propReasonString a))
    ++ each PropUserProperty encodeStringPair (Ack.propUserProperties a)

subscribeFields :: Subscribe.SubscribeProperties -> [Field]
subscribeFields s =
  whenNot NoSubscriptionIdentifier PropSubscriptionIdentifier subscriptionIdentifier (Subscribe.propSubscriptionIdentifier s)
    ++ each PropUserProperty encodeStringPair (Subscribe.propUserProperties s)

unsubscribeFields :: Unsubscribe.UnsubscribeProperties -> [Field]
unsubscribeFields u = each PropUserProperty encodeStringPair (Unsubscribe.propUserProperties u)

disconnectFields :: Disconnect.DisconnectProperties -> [Field]
disconnectFields d =
  concat
    [ whenJust PropSessionExpiryInterval sessionExpiry (Disconnect.propSessionExpiryInterval d),
      whenNot Text.empty PropServerReference encodeString (Disconnect.propServerReference d),
      whenJust PropReasonString encodeString (getReasonString (Disconnect.propReasonString d)),
      each PropUserProperty encodeStringPair (Disconnect.propUserProperties d)
    ]

authFields :: Auth.AuthProperties -> [Field]
authFields a =
  concat
    [ whenNot Text.empty PropAuthenticationMethod encodeString (Auth.propAuthenticationMethod a),
      whenNot ByteString.empty PropAuthenticationData encodeBinary (Auth.propAuthenticationData a),
      whenJust PropReasonString encodeString (getReasonString (Auth.propReasonString a)),
      each PropUserProperty encodeStringPair (Auth.propUserProperties a)
    ]

flag :: Bool -> Maybe ByteString
flag b = Just (ByteString.singleton (if b then 1 else 0))

qosByte :: QoS -> Maybe ByteString
qosByte = Just . ByteString.singleton . qosToWord8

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

topicAliasMaximum :: TopicAliasMaximum -> Maybe ByteString
topicAliasMaximum = word16 . getTopicAliasMaximum

willDelayInterval :: WillDelayInterval -> Maybe ByteString
willDelayInterval = word32 . getWillDelayInterval

clientIdString :: ClientId -> Maybe ByteString
clientIdString = encodeString . getClientId

topicNameString :: TopicName -> Maybe ByteString
topicNameString = encodeString . renderTopicName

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
  liftEither (parseWhole (entries ctx) body)

entries :: PropertyContext -> Parser [Entry]
entries ctx = do
  done <- lift AP.atEnd
  if done
    then pure []
    else do
      ident <- parseVarInt
      rule <- maybe (throwError (malformed "unknown property identifier")) pure (IntMap.lookup ident rules)
      unless (ctx `elem` ruleContexts rule) (throwError (malformed "property not allowed in this packet"))
      value <- ruleParser rule
      ((ruleId rule, value) :) <$> entries ctx

data Rule = Rule
  { ruleId :: Word8
  , ruleName :: Text
  , ruleContexts :: [PropertyContext]
  , ruleParser :: Parser PropertyValue
  }

-- | The identifier and name of a property, the contexts it may appear in, and
-- the parser of its value.
propertyRule :: Property -> Rule
propertyRule property =
  case property of
    PropPayloadFormatIndicator -> Rule 0x01 "Payload Format Indicator" [ForPublish, ForWill] (PByte <$> parseWord8)
    PropMessageExpiryInterval -> Rule 0x02 "Message Expiry Interval" [ForPublish, ForWill] (PWord32 <$> parseWord32)
    PropContentType -> Rule 0x03 "Content Type" [ForPublish, ForWill] (PString <$> parseString)
    PropResponseTopic -> Rule 0x08 "Response Topic" [ForPublish, ForWill] (PString <$> parseString)
    PropCorrelationData -> Rule 0x09 "Correlation Data" [ForPublish, ForWill] (PBinary <$> parseBinary)
    PropSubscriptionIdentifier -> Rule 0x0B "Subscription Identifier" [ForPublish, ForSubscribe] (PVarInt <$> parseVarInt)
    PropSessionExpiryInterval -> Rule 0x11 "Session Expiry Interval" [ForConnect, ForConnack, ForDisconnect] (PWord32 <$> parseWord32)
    PropAssignedClientIdentifier -> Rule 0x12 "Assigned Client Identifier" [ForConnack] (PString <$> parseString)
    PropServerKeepAlive -> Rule 0x13 "Server Keep Alive" [ForConnack] (PWord16 <$> parseWord16)
    PropAuthenticationMethod -> Rule 0x15 "Authentication Method" [ForConnect, ForConnack, ForAuth] (PString <$> parseString)
    PropAuthenticationData -> Rule 0x16 "Authentication Data" [ForConnect, ForConnack, ForAuth] (PBinary <$> parseBinary)
    PropRequestProblemInformation -> Rule 0x17 "Request Problem Information" [ForConnect] (PByte <$> parseWord8)
    PropWillDelayInterval -> Rule 0x18 "Will Delay Interval" [ForWill] (PWord32 <$> parseWord32)
    PropRequestResponseInformation -> Rule 0x19 "Request Response Information" [ForConnect] (PByte <$> parseWord8)
    PropResponseInformation -> Rule 0x1A "Response Information" [ForConnack] (PString <$> parseString)
    PropServerReference -> Rule 0x1C "Server Reference" [ForConnack, ForDisconnect] (PString <$> parseString)
    PropReasonString -> Rule 0x1F "Reason String" [ForConnack, ForAck, ForDisconnect, ForAuth] (PString <$> parseString)
    PropReceiveMaximum -> Rule 0x21 "Receive Maximum" [ForConnect, ForConnack] (PWord16 <$> parseWord16)
    PropTopicAliasMaximum -> Rule 0x22 "Topic Alias Maximum" [ForConnect, ForConnack] (PWord16 <$> parseWord16)
    PropTopicAlias -> Rule 0x23 "Topic Alias" [ForPublish] (PWord16 <$> parseWord16)
    PropMaximumQoS -> Rule 0x24 "Maximum QoS" [ForConnack] (PByte <$> parseWord8)
    PropRetainAvailable -> Rule 0x25 "Retain Available" [ForConnack] (PByte <$> parseWord8)
    PropUserProperty -> Rule 0x26 "User Property" [minBound .. maxBound] (uncurry PStringPair <$> parseStringPair)
    PropMaximumPacketSize -> Rule 0x27 "Maximum Packet Size" [ForConnect, ForConnack] (PWord32 <$> parseWord32)
    PropWildcardSubscriptionAvailable -> Rule 0x28 "Wildcard Subscription Available" [ForConnack] (PByte <$> parseWord8)
    PropSubscriptionIdentifierAvailable -> Rule 0x29 "Subscription Identifier Available" [ForConnack] (PByte <$> parseWord8)
    PropSharedSubscriptionAvailable -> Rule 0x2A "Shared Subscription Available" [ForConnack] (PByte <$> parseWord8)

propertyId :: Property -> Word8
propertyId = ruleId . propertyRule

propertyName :: Property -> Text
propertyName = ruleName . propertyRule

rules :: IntMap Rule
rules = IntMap.fromList [(fromIntegral (ruleId rule), rule) | rule <- map propertyRule [minBound .. maxBound]]

once :: Property -> (PropertyValue -> Either DecodeError a) -> [Entry] -> Either DecodeError (Maybe a)
once property p es = case [v | (i, v) <- es, i == propertyId property] of
  [] -> Right Nothing
  [v] -> Just <$> p v
  _ -> Left (duplicate property)

repeated :: Property -> (PropertyValue -> Either DecodeError a) -> [Entry] -> Either DecodeError [a]
repeated property p es = traverse p [v | (i, v) <- es, i == propertyId property]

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
messageExpiryValue = fmap MessageExpiryInterval . asWord32

topicAliasMaximumValue :: PropertyValue -> Either DecodeError TopicAliasMaximum
topicAliasMaximumValue = fmap TopicAliasMaximum . asWord16

willDelayIntervalValue :: PropertyValue -> Either DecodeError WillDelayInterval
willDelayIntervalValue = fmap WillDelayInterval . asWord32

-- | A Response Topic must be a valid topic name, so one with a wildcard is a
-- Protocol Error (v5 §3.3.2.3.5).
responseTopicValue :: PropertyValue -> Either DecodeError TopicName
responseTopicValue v = do
  txt <- asText v
  case mkTopicName txt :: Either TopicNameError TopicName of
    Left _ -> Left (protocolError ResponseTopicInvalid)
    Right topic -> pure topic

assignedClientIdValue :: PropertyValue -> Either DecodeError ClientId
assignedClientIdValue v = do
  txt <- asText v
  case mkClientId txt :: Either ClientIdError ClientId of
    Left _ -> Left (invalid malformed PropAssignedClientIdentifier)
    Right cid -> pure cid

receiveMaximumValue :: PropertyValue -> Either DecodeError ReceiveMaximum
receiveMaximumValue v = ReceiveMaximum <$> (asWord16 v >>= require ReceiveMaximumInvalid (/= 0))

packetSizeValue :: PropertyValue -> Either DecodeError PacketSize
packetSizeValue v = PacketSize <$> (asWord32 v >>= require MaximumPacketSizeInvalid (/= 0))

topicAliasValue :: PropertyValue -> Either DecodeError TopicAlias
topicAliasValue v = TopicAlias <$> (asWord16 v >>= requireTopicAlias)

subscriptionIdentifierValue :: PropertyValue -> Either DecodeError SubscriptionIdentifier
subscriptionIdentifierValue v = do
  n <- asVarInt v
  maybe (Left (protocolError SubscriptionIdentifierInvalid)) pure (integralToSubscriptionIdentifier n)

connectFromEntries :: [Entry] -> Either DecodeError Connect.ConnectProperties
connectFromEntries es = do
  sessionExpiryV <- once PropSessionExpiryInterval sessionExpiryValue es
  authMethod <- once PropAuthenticationMethod asText es
  authData <- once PropAuthenticationData asBinary es
  requireAuthMethod authMethod authData
  problemInfo <- once PropRequestProblemInformation (flagValue (protocolError RequestProblemInformationInvalid)) es
  responseInfo <- once PropRequestResponseInformation (flagValue (protocolError RequestResponseInformationInvalid)) es
  receiveMax <- once PropReceiveMaximum receiveMaximumValue es
  aliasMax <- once PropTopicAliasMaximum topicAliasMaximumValue es
  users <- repeated PropUserProperty asStringPair es
  maxPacket <- once PropMaximumPacketSize packetSizeValue es
  pure
    Connect.ConnectProperties
      { Connect.propSessionExpiryInterval = fromMaybe SessionEndsOnClose sessionExpiryV,
        Connect.propAuthenticationMethod = fromMaybe Text.empty authMethod,
        Connect.propAuthenticationData = fromMaybe ByteString.empty authData,
        Connect.propRequestProblemInformation = fromMaybe True problemInfo,
        Connect.propRequestResponseInformation = fromMaybe False responseInfo,
        Connect.propReceiveMaximum = fromMaybe def receiveMax,
        Connect.propTopicAliasMaximum = fromMaybe def aliasMax,
        Connect.propUserProperties = users,
        Connect.propMaximumPacketSize = fromMaybe def maxPacket
      }

willFromEntries :: [Entry] -> Either DecodeError Connect.WillProperties
willFromEntries es = do
  payloadFormat <- once PropPayloadFormatIndicator (flagValue (invalid malformed PropPayloadFormatIndicator)) es
  expiry <- once PropMessageExpiryInterval messageExpiryValue es
  contentType <- once PropContentType asText es
  responseTopic <- once PropResponseTopic responseTopicValue es
  correlation <- once PropCorrelationData asBinary es
  willDelay <- once PropWillDelayInterval willDelayIntervalValue es
  users <- repeated PropUserProperty asStringPair es
  pure
    Connect.WillProperties
      { Connect.propPayloadFormatIndicator = fromMaybe False payloadFormat,
        Connect.propMessageExpiryInterval = fromMaybe NoMessageExpiryInterval expiry,
        Connect.propContentType = contentType,
        Connect.propResponseTopic = responseTopic,
        Connect.propCorrelationData = correlation,
        Connect.propWillDelayInterval = fromMaybe def willDelay,
        Connect.propUserProperties = users
      }

connAckFromEntries :: [Entry] -> Either DecodeError ConnAck.ConnAckProperties
connAckFromEntries es = do
  sessionExpiryV <- once PropSessionExpiryInterval sessionExpiryValue es
  clientId <- once PropAssignedClientIdentifier assignedClientIdValue es
  serverKeepAlive <- once PropServerKeepAlive keepAliveValue es
  authMethod <- once PropAuthenticationMethod asText es
  authData <- once PropAuthenticationData asBinary es
  requireAuthMethod authMethod authData
  responseInfo <- once PropResponseInformation asText es
  serverRef <- once PropServerReference asText es
  reasonString <- once PropReasonString asText es
  receiveMax <- once PropReceiveMaximum receiveMaximumValue es
  aliasMax <- once PropTopicAliasMaximum topicAliasMaximumValue es
  maxQoS <- once PropMaximumQoS maximumQoSValue es
  retain <- once PropRetainAvailable (flagValue (protocolError RetainAvailableInvalid)) es
  users <- repeated PropUserProperty asStringPair es
  maxPacket <- once PropMaximumPacketSize packetSizeValue es
  wildcard <- once PropWildcardSubscriptionAvailable (flagValue (protocolError WildcardSubscriptionAvailableInvalid)) es
  subIdAvailable <- once PropSubscriptionIdentifierAvailable (flagValue (protocolError SubscriptionIdentifierAvailableInvalid)) es
  shared <- once PropSharedSubscriptionAvailable (flagValue (protocolError SharedSubscriptionAvailableInvalid)) es
  pure
    ConnAck.ConnAckProperties
      { ConnAck.propSessionExpiryInterval = sessionExpiryV,
        ConnAck.propAssignedClientIdentifier = fromMaybe def clientId,
        ConnAck.propServerKeepAlive = serverKeepAlive,
        ConnAck.propAuthenticationMethod = fromMaybe Text.empty authMethod,
        ConnAck.propAuthenticationData = fromMaybe ByteString.empty authData,
        ConnAck.propResponseInformation = fromMaybe Text.empty responseInfo,
        ConnAck.propServerReference = fromMaybe Text.empty serverRef,
        ConnAck.propReasonString = ReasonString reasonString,
        ConnAck.propReceiveMaximum = fromMaybe def receiveMax,
        ConnAck.propTopicAliasMaximum = fromMaybe def aliasMax,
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
  payloadFormat <- once PropPayloadFormatIndicator (flagValue (invalid malformed PropPayloadFormatIndicator)) es
  expiry <- once PropMessageExpiryInterval messageExpiryValue es
  contentType <- once PropContentType asText es
  responseTopic <- once PropResponseTopic responseTopicValue es
  correlation <- once PropCorrelationData asBinary es
  subIds <- repeated PropSubscriptionIdentifier subscriptionIdentifierValue es
  users <- repeated PropUserProperty asStringPair es
  pure
    Publish.PublishProperties
      { Publish.propPayloadFormatIndicator = fromMaybe False payloadFormat,
        Publish.propMessageExpiryInterval = fromMaybe NoMessageExpiryInterval expiry,
        Publish.propContentType = contentType,
        Publish.propResponseTopic = responseTopic,
        Publish.propCorrelationData = correlation,
        Publish.propSubscriptionIdentifiers = subIds,
        Publish.propUserProperties = users
      }

-- | The Topic Alias of a PUBLISH, which is kept apart from its properties.
topicAliasFromEntries :: [Entry] -> Either DecodeError (Maybe TopicAlias)
topicAliasFromEntries = once PropTopicAlias topicAliasValue

ackFromEntries :: [Entry] -> Either DecodeError Ack.AckProperties
ackFromEntries es = do
  reasonString <- once PropReasonString asText es
  users <- repeated PropUserProperty asStringPair es
  pure Ack.AckProperties {Ack.propReasonString = ReasonString reasonString, Ack.propUserProperties = users}

subscribeFromEntries :: [Entry] -> Either DecodeError Subscribe.SubscribeProperties
subscribeFromEntries es = do
  subId <- once PropSubscriptionIdentifier subscriptionIdentifierValue es
  users <- repeated PropUserProperty asStringPair es
  pure Subscribe.SubscribeProperties {Subscribe.propSubscriptionIdentifier = fromMaybe NoSubscriptionIdentifier subId, Subscribe.propUserProperties = users}

unsubscribeFromEntries :: [Entry] -> Either DecodeError Unsubscribe.UnsubscribeProperties
unsubscribeFromEntries es = do
  users <- repeated PropUserProperty asStringPair es
  pure Unsubscribe.UnsubscribeProperties {Unsubscribe.propUserProperties = users}

disconnectFromEntries :: [Entry] -> Either DecodeError Disconnect.DisconnectProperties
disconnectFromEntries es = do
  sessionExpiryV <- once PropSessionExpiryInterval sessionExpiryValue es
  serverRef <- once PropServerReference asText es
  reasonString <- once PropReasonString asText es
  users <- repeated PropUserProperty asStringPair es
  pure
    Disconnect.DisconnectProperties
      { Disconnect.propSessionExpiryInterval = sessionExpiryV,
        Disconnect.propServerReference = fromMaybe Text.empty serverRef,
        Disconnect.propReasonString = ReasonString reasonString,
        Disconnect.propUserProperties = users
      }

authFromEntries :: [Entry] -> Either DecodeError Auth.AuthProperties
authFromEntries es = do
  authMethod <- once PropAuthenticationMethod asText es
  authData <- once PropAuthenticationData asBinary es
  requireAuthMethod authMethod authData
  reasonString <- once PropReasonString asText es
  users <- repeated PropUserProperty asStringPair es
  pure
    Auth.AuthProperties
      { Auth.propAuthenticationMethod = fromMaybe Text.empty authMethod,
        Auth.propAuthenticationData = fromMaybe ByteString.empty authData,
        Auth.propReasonString = ReasonString reasonString,
        Auth.propUserProperties = users
      }

duplicate :: Property -> DecodeError
duplicate property = DecodeError ProtocolViolation (propertyName property <> " included more than once")

invalid :: (Text -> DecodeError) -> Property -> DecodeError
invalid err property = err (propertyName property <> " has an invalid value")

require :: ProtocolError -> (a -> Bool) -> a -> Either DecodeError a
require err ok v =
  if ok v
    then pure v
    else Left (protocolError err)

requireAuthMethod :: Maybe Text -> Maybe ByteString -> Either DecodeError ()
requireAuthMethod method authData
  | maybe True Text.null method, Just _ <- authData = Left (protocolError AuthDataWithoutMethod)
  | otherwise = pure ()

requireTopicAlias :: Word16 -> Either DecodeError Word16
requireTopicAlias v =
  if v /= 0
    then pure v
    else Left (invalid (DecodeError TopicAliasInvalid) PropTopicAlias)

flagValue :: DecodeError -> PropertyValue -> Either DecodeError Bool
flagValue err v = do
  b <- asByte v
  case b of
    0 -> pure False
    1 -> pure True
    _ -> Left err

maximumQoSValue :: PropertyValue -> Either DecodeError QoS
maximumQoSValue v = do
  b <- asByte v
  case b of
    0 -> pure AtMostOnce
    1 -> pure AtLeastOnce
    _ -> Left (protocolError MaximumQoSInvalid)
