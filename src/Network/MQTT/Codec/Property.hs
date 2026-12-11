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

import Control.DeepSeq (NFData (..))
import Control.Monad (unless)
import Control.Monad.Except (MonadError (..), liftEither)
import Control.Monad.Trans.Class (lift)
import Data.Attoparsec.ByteString qualified as AP
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Data (Data)
import Data.Default (def)
import Data.IntMap.Strict (IntMap)
import Data.IntMap.Strict qualified as IntMap
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16, Word32, Word8)

import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Codec.Error (DecodeError (..), EncodeError (..))
import Network.MQTT.Codec.Primitive
  ( Parser,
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
    parseWord8,
    putBinary,
    putString,
    putStringPair
  )
import Network.MQTT.Core (ClientId (..), ClientIdError, QoS (..), mkClientId, qosToWord8)
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Topic (Topic (..), TopicNameError, mkTopicName, renderTopicName)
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
    PropertyIdentifier (..),
    ReasonString (..),
    ReceiveMaximum (..),
    getMessageExpiryInterval,
    SessionExpiryInterval (..),
    SubscriptionIdentifier (..),
    TopicAlias (..),
    TopicAliasMaximum (..),
    WillDelayInterval (..),
    integralToSubscriptionIdentifier,
    mkSubscriptionIdentifier,
    propertyName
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
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | A property to encode, and its value, or the reason the value cannot be
-- encoded.
type Field = (PropertyIdentifier, Either EncodeError ByteString)

-- | The properties of a packet, with their length before them. The first
-- argument names them in the error.
encodeFields :: MonadError EncodeError m => Text -> [Field] -> m ByteString
encodeFields name fields = do
  body <- ByteString.concat <$> traverse entry fields
  len <- maybe (throwError (PropertiesTooLong name (ByteString.length body))) pure (encodeVarInt (ByteString.length body))
  pure (len <> body)
  where
    entry :: MonadError EncodeError n => Field -> n ByteString
    entry (property, value) = ByteString.cons (propertyId property) <$> liftEither value

-- | The encoder of a property's value. Its first argument names the property
-- in the error.
type Encoder a = Text -> a -> Either EncodeError ByteString

whenNot :: Eq a => a -> PropertyIdentifier -> Encoder a -> a -> [Field]
whenNot d property enc x
  | x == d = []
  | otherwise = [field property enc x]

whenJust :: PropertyIdentifier -> Encoder a -> Maybe a -> [Field]
whenJust property enc = maybe [] (\x -> [field property enc x])

each :: PropertyIdentifier -> Encoder a -> [a] -> [Field]
each property enc = map (field property enc)

field :: PropertyIdentifier -> Encoder a -> a -> Field
field property enc x = (property, enc (propertyName property) x)

connectFields :: Connect.ConnectProperties -> [Field]
connectFields c@Connect.ConnectProperties {Connect.propUserProperties = users} =
  concat
    [ whenNot SessionEndsOnClose PropSessionExpiryInterval sessionExpiry (Connect.propSessionExpiryInterval c),
      whenNot Text.empty PropAuthenticationMethod putString (Connect.propAuthenticationMethod c),
      whenNot ByteString.empty PropAuthenticationData putBinary (Connect.propAuthenticationData c),
      whenNot True PropRequestProblemInformation flag (Connect.propRequestProblemInformation c),
      whenNot False PropRequestResponseInformation flag (Connect.propRequestResponseInformation c),
      whenNot def PropReceiveMaximum receiveMaximum (Connect.propReceiveMaximum c),
      whenNot def PropTopicAliasMaximum topicAliasMaximum (Connect.propTopicAliasMaximum c),
      each PropUserProperty putStringPair users,
      whenNot def PropMaximumPacketSize packetSize (Connect.propMaximumPacketSize c)
    ]

willFields :: Connect.WillProperties -> [Field]
willFields w@Connect.WillProperties {Connect.propUserProperties = users} =
  concat
    [ whenNot False PropPayloadFormatIndicator flag (Connect.propPayloadFormatIndicator w),
      whenNot def PropMessageExpiryInterval messageExpiry (Connect.propMessageExpiryInterval w),
      whenJust PropContentType putString (Connect.propContentType w),
      whenJust PropResponseTopic topicNameString (Connect.propResponseTopic w),
      whenJust PropCorrelationData putBinary (Connect.propCorrelationData w),
      whenNot def PropWillDelayInterval willDelayInterval (Connect.propWillDelayInterval w),
      each PropUserProperty putStringPair users
    ]

connAckFields :: ConnAck.ConnAckProperties -> [Field]
connAckFields a =
  concat
    [ whenJust PropSessionExpiryInterval sessionExpiry (ConnAck.propSessionExpiryInterval a),
      whenNot def PropAssignedClientIdentifier clientIdString (ConnAck.propAssignedClientIdentifier a),
      whenJust PropServerKeepAlive keepAlive (ConnAck.propServerKeepAlive a),
      whenNot Text.empty PropAuthenticationMethod putString (ConnAck.propAuthenticationMethod a),
      whenNot ByteString.empty PropAuthenticationData putBinary (ConnAck.propAuthenticationData a),
      whenNot Text.empty PropResponseInformation putString (ConnAck.propResponseInformation a),
      whenNot Text.empty PropServerReference putString (ConnAck.propServerReference a),
      whenJust PropReasonString putString (getReasonString (ConnAck.propReasonString a)),
      whenNot def PropReceiveMaximum receiveMaximum (ConnAck.propReceiveMaximum a),
      whenNot def PropTopicAliasMaximum topicAliasMaximum (ConnAck.propTopicAliasMaximum a),
      whenNot ExactlyOnce PropMaximumQoS qosByte (ConnAck.propMaximumQoS a),
      whenNot True PropRetainAvailable flag (ConnAck.propRetainAvailable a),
      each PropUserProperty putStringPair (ConnAck.propUserProperties a),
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
      whenJust PropContentType putString (Publish.propContentType p),
      whenJust PropResponseTopic topicNameString (Publish.propResponseTopic p),
      whenJust PropCorrelationData putBinary (Publish.propCorrelationData p),
      each PropSubscriptionIdentifier subscriptionIdentifier (Publish.propSubscriptionIdentifiers p),
      whenNot NoTopicAlias PropTopicAlias topicAlias (fromMaybe NoTopicAlias alias),
      each PropUserProperty putStringPair (Publish.propUserProperties p)
    ]

ackFields :: Ack.AckProperties -> [Field]
ackFields a =
  whenJust PropReasonString putString (getReasonString (Ack.propReasonString a))
    ++ each PropUserProperty putStringPair (Ack.propUserProperties a)

subscribeFields :: Subscribe.SubscribeProperties -> [Field]
subscribeFields s =
  whenNot NoSubscriptionIdentifier PropSubscriptionIdentifier subscriptionIdentifier (Subscribe.propSubscriptionIdentifier s)
    ++ each PropUserProperty putStringPair (Subscribe.propUserProperties s)

unsubscribeFields :: Unsubscribe.UnsubscribeProperties -> [Field]
unsubscribeFields u = each PropUserProperty putStringPair (Unsubscribe.propUserProperties u)

disconnectFields :: Disconnect.DisconnectProperties -> [Field]
disconnectFields d =
  concat
    [ whenJust PropSessionExpiryInterval sessionExpiry (Disconnect.propSessionExpiryInterval d),
      whenNot Text.empty PropServerReference putString (Disconnect.propServerReference d),
      whenJust PropReasonString putString (getReasonString (Disconnect.propReasonString d)),
      each PropUserProperty putStringPair (Disconnect.propUserProperties d)
    ]

authFields :: Auth.AuthProperties -> [Field]
authFields a =
  concat
    [ whenNot Text.empty PropAuthenticationMethod putString (Auth.propAuthenticationMethod a),
      whenNot ByteString.empty PropAuthenticationData putBinary (Auth.propAuthenticationData a),
      whenJust PropReasonString putString (getReasonString (Auth.propReasonString a)),
      each PropUserProperty putStringPair (Auth.propUserProperties a)
    ]

flag :: Encoder Bool
flag _ b = Right (ByteString.singleton (if b then 1 else 0))

qosByte :: Encoder QoS
qosByte _ = Right . ByteString.singleton . qosToWord8

word16 :: Encoder Word16
word16 _ = Right . encodeWord16

word32 :: Encoder Word32
word32 _ = Right . encodeWord32

sessionExpiry :: Encoder SessionExpiryInterval
sessionExpiry name = word32 name . getSessionExpiryInterval

keepAlive :: Encoder KeepAlive
keepAlive name = word16 name . getKeepAlive

-- | A Receive Maximum of 0 is a Protocol Error (v5 §3.1.2.11.3).
receiveMaximum :: Encoder ReceiveMaximum
receiveMaximum _ (ReceiveMaximum 0) = Left (EncodeViolation (InvalidPropertyValue PropReceiveMaximum))
receiveMaximum name r = word16 name (getReceiveMaximum r)

packetSize :: Encoder PacketSize
packetSize name = word32 name . getPacketSize

topicAlias :: Encoder TopicAlias
topicAlias name = word16 name . getTopicAlias

messageExpiry :: Encoder MessageExpiryInterval
messageExpiry name = word32 name . fromMaybe 0 . getMessageExpiryInterval

-- | A Subscription Identifier is from 1 to 268,435,455 (v5 §3.8.2.1.2).
subscriptionIdentifier :: Encoder SubscriptionIdentifier
subscriptionIdentifier _ identifier =
  maybe (Left (EncodeViolation (InvalidPropertyValue PropSubscriptionIdentifier))) Right do
    valid <- mkSubscriptionIdentifier (getSubscriptionIdentifier identifier)
    encodeVarInt (fromIntegral (getSubscriptionIdentifier valid))

topicAliasMaximum :: Encoder TopicAliasMaximum
topicAliasMaximum name = word16 name . getTopicAliasMaximum

willDelayInterval :: Encoder WillDelayInterval
willDelayInterval name = word32 name . getWillDelayInterval

clientIdString :: Encoder ClientId
clientIdString name = putString name . getClientId

topicNameString :: Encoder Topic
topicNameString name = putString name . renderTopicName

data PropertyValue
  = PByte Word8
  | PWord16 Word16
  | PWord32 Word32
  | PVarInt Int
  | PString Text
  | PBinary ByteString
  | PStringPair Text Text
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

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
      rule <- maybe (throwError (MalformedPacket "unknown property identifier")) pure (IntMap.lookup ident rules)
      unless (ctx `elem` ruleContexts rule) (throwError (MalformedPacket "property not allowed in this packet"))
      value <- ruleParser rule
      ((ruleId rule, value) :) <$> entries ctx

data Rule = Rule
  { ruleId :: Word8
  , ruleContexts :: [PropertyContext]
  , ruleParser :: Parser PropertyValue
  }
  deriving stock (Generic)

-- | The parser is a function, so only its outermost constructor is forced.
instance NFData Rule where
  rnf (Rule i cs p) = rnf i `seq` rnf cs `seq` p `seq` ()

-- | The identifier of a property, the contexts it may appear in, and the
-- parser of its value.
propertyRule :: PropertyIdentifier -> Rule
propertyRule property =
  case property of
    PropPayloadFormatIndicator -> Rule 0x01 [ForPublish, ForWill] (PByte <$> parseWord8)
    PropMessageExpiryInterval -> Rule 0x02 [ForPublish, ForWill] (PWord32 <$> parseWord32)
    PropContentType -> Rule 0x03 [ForPublish, ForWill] (PString <$> parseString)
    PropResponseTopic -> Rule 0x08 [ForPublish, ForWill] (PString <$> parseString)
    PropCorrelationData -> Rule 0x09 [ForPublish, ForWill] (PBinary <$> parseBinary)
    PropSubscriptionIdentifier -> Rule 0x0B [ForPublish, ForSubscribe] (PVarInt <$> parseVarInt)
    PropSessionExpiryInterval -> Rule 0x11 [ForConnect, ForConnack, ForDisconnect] (PWord32 <$> parseWord32)
    PropAssignedClientIdentifier -> Rule 0x12 [ForConnack] (PString <$> parseString)
    PropServerKeepAlive -> Rule 0x13 [ForConnack] (PWord16 <$> parseWord16)
    PropAuthenticationMethod -> Rule 0x15 [ForConnect, ForConnack, ForAuth] (PString <$> parseString)
    PropAuthenticationData -> Rule 0x16 [ForConnect, ForConnack, ForAuth] (PBinary <$> parseBinary)
    PropRequestProblemInformation -> Rule 0x17 [ForConnect] (PByte <$> parseWord8)
    PropWillDelayInterval -> Rule 0x18 [ForWill] (PWord32 <$> parseWord32)
    PropRequestResponseInformation -> Rule 0x19 [ForConnect] (PByte <$> parseWord8)
    PropResponseInformation -> Rule 0x1A [ForConnack] (PString <$> parseString)
    PropServerReference -> Rule 0x1C [ForConnack, ForDisconnect] (PString <$> parseString)
    PropReasonString -> Rule 0x1F [ForConnack, ForAck, ForDisconnect, ForAuth] (PString <$> parseString)
    PropReceiveMaximum -> Rule 0x21 [ForConnect, ForConnack] (PWord16 <$> parseWord16)
    PropTopicAliasMaximum -> Rule 0x22 [ForConnect, ForConnack] (PWord16 <$> parseWord16)
    PropTopicAlias -> Rule 0x23 [ForPublish] (PWord16 <$> parseWord16)
    PropMaximumQoS -> Rule 0x24 [ForConnack] (PByte <$> parseWord8)
    PropRetainAvailable -> Rule 0x25 [ForConnack] (PByte <$> parseWord8)
    PropUserProperty -> Rule 0x26 [minBound .. maxBound] (uncurry PStringPair <$> parseStringPair)
    PropMaximumPacketSize -> Rule 0x27 [ForConnect, ForConnack] (PWord32 <$> parseWord32)
    PropWildcardSubscriptionAvailable -> Rule 0x28 [ForConnack] (PByte <$> parseWord8)
    PropSubscriptionIdentifierAvailable -> Rule 0x29 [ForConnack] (PByte <$> parseWord8)
    PropSharedSubscriptionAvailable -> Rule 0x2A [ForConnack] (PByte <$> parseWord8)

propertyId :: PropertyIdentifier -> Word8
propertyId = ruleId . propertyRule

rules :: IntMap Rule
rules = IntMap.fromList [(fromIntegral (ruleId rule), rule) | rule <- map propertyRule [minBound .. maxBound]]

once :: PropertyIdentifier -> (PropertyValue -> Either DecodeError a) -> [Entry] -> Either DecodeError (Maybe a)
once property p es = case [v | (i, v) <- es, i == propertyId property] of
  [] -> Right Nothing
  [v] -> Just <$> p v
  _ -> Left (duplicate property)

repeated :: PropertyIdentifier -> (PropertyValue -> Either DecodeError a) -> [Entry] -> Either DecodeError [a]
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
unexpectedShape = MalformedPacket "unexpected property value"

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
responseTopicValue :: PropertyValue -> Either DecodeError Topic
responseTopicValue v = do
  txt <- asText v
  case mkTopicName txt :: Either TopicNameError Topic of
    Left _ -> Left (ProtocolViolation (InvalidPropertyValue PropResponseTopic))
    Right topic -> pure topic

assignedClientIdValue :: PropertyValue -> Either DecodeError ClientId
assignedClientIdValue v = do
  txt <- asText v
  case mkClientId txt :: Either ClientIdError ClientId of
    Left _ -> Left (invalid PropAssignedClientIdentifier)
    Right cid -> pure cid

receiveMaximumValue :: PropertyValue -> Either DecodeError ReceiveMaximum
receiveMaximumValue v = ReceiveMaximum <$> (asWord16 v >>= require (InvalidPropertyValue PropReceiveMaximum) (/= 0))

packetSizeValue :: PropertyValue -> Either DecodeError PacketSize
packetSizeValue v = PacketSize <$> (asWord32 v >>= require (InvalidPropertyValue PropMaximumPacketSize) (/= 0))

topicAliasValue :: PropertyValue -> Either DecodeError TopicAlias
topicAliasValue v = TopicAlias <$> (asWord16 v >>= requireTopicAlias)

subscriptionIdentifierValue :: PropertyValue -> Either DecodeError SubscriptionIdentifier
subscriptionIdentifierValue v = do
  n <- asVarInt v
  maybe (Left (ProtocolViolation (InvalidPropertyValue PropSubscriptionIdentifier))) pure (integralToSubscriptionIdentifier n)

connectFromEntries :: [Entry] -> Either DecodeError Connect.ConnectProperties
connectFromEntries es = do
  sessionExpiryV <- once PropSessionExpiryInterval sessionExpiryValue es
  authMethod <- once PropAuthenticationMethod asText es
  authData <- once PropAuthenticationData asBinary es
  requireAuthMethod authMethod authData
  problemInfo <- once PropRequestProblemInformation (flagValue (ProtocolViolation (InvalidPropertyValue PropRequestProblemInformation))) es
  responseInfo <- once PropRequestResponseInformation (flagValue (ProtocolViolation (InvalidPropertyValue PropRequestResponseInformation))) es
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
  payloadFormat <- once PropPayloadFormatIndicator (flagValue (invalid PropPayloadFormatIndicator)) es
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
  retain <- once PropRetainAvailable (flagValue (ProtocolViolation (InvalidPropertyValue PropRetainAvailable))) es
  users <- repeated PropUserProperty asStringPair es
  maxPacket <- once PropMaximumPacketSize packetSizeValue es
  wildcard <- once PropWildcardSubscriptionAvailable (flagValue (ProtocolViolation (InvalidPropertyValue PropWildcardSubscriptionAvailable))) es
  subIdAvailable <- once PropSubscriptionIdentifierAvailable (flagValue (ProtocolViolation (InvalidPropertyValue PropSubscriptionIdentifierAvailable))) es
  shared <- once PropSharedSubscriptionAvailable (flagValue (ProtocolViolation (InvalidPropertyValue PropSharedSubscriptionAvailable))) es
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
  payloadFormat <- once PropPayloadFormatIndicator (flagValue (invalid PropPayloadFormatIndicator)) es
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

duplicate :: PropertyIdentifier -> DecodeError
duplicate property = ProtocolViolation (DuplicateProperty property)

-- | A value that cannot be parsed as its property's.
invalid :: PropertyIdentifier -> DecodeError
invalid property = MalformedPacket (propertyName property <> " has an invalid value")

require :: ProtocolError -> (a -> Bool) -> a -> Either DecodeError a
require err ok v =
  if ok v
    then pure v
    else Left (ProtocolViolation err)

requireAuthMethod :: Maybe Text -> Maybe ByteString -> Either DecodeError ()
requireAuthMethod method authData
  | maybe True Text.null method, Just _ <- authData = Left (ProtocolViolation AuthDataWithoutMethod)
  | otherwise = pure ()

requireTopicAlias :: Word16 -> Either DecodeError Word16
requireTopicAlias v =
  if v /= 0
    then pure v
    else Left (ProtocolViolation TopicAliasZero)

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
    _ -> Left (ProtocolViolation (InvalidPropertyValue PropMaximumQoS))
