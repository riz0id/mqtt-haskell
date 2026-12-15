{-# LANGUAGE DataKinds            #-}
{-# LANGUAGE GADTs                #-}
{-# LANGUAGE OverloadedStrings    #-}
{-# LANGUAGE UndecidableInstances #-}

module Network.MQTT.Codec.Property
  ( -- * Field
    Field,
    encodeFields,
    -- * Property
    Encoder,
    Property (..),
    SomeProperty (..),
    propertyOf,
    -- ** Properties
    payloadFormatIndicator,
    messageExpiryInterval,
    contentType,
    responseTopic,
    correlationData,
    subscriptionIdentifier,
    sessionExpiryInterval,
    assignedClientIdentifier,
    serverKeepAlive,
    authenticationMethod,
    authenticationData,
    requestProblemInformation,
    willDelayInterval,
    requestResponseInformation,
    responseInformation,
    serverReference,
    reasonString,
    receiveMaximum,
    topicAliasMaximum,
    topicAlias,
    maximumQoS,
    retainAvailable,
    userProperty,
    maximumPacketSize,
    wildcardSubscriptionAvailable,
    subscriptionIdentifierAvailable,
    sharedSubscriptionAvailable,
    -- * PropertyField
    PropertyField (..),
    fieldProperty,
    focus,
    insertBefore,
    -- * Schema
    Schema (..),
    schemaEncode,
    schemaParser,
    authRule,
    -- ** Generic
    genericSchema,
    GProperties (..),
    fieldProperties,
    fieldIdentifier,
    -- * Properties
    Properties (..),
    propertyFields,
    parseProperties
  )
where

import Control.Monad.Except (MonadError (..), liftEither)
import Control.Monad.Trans.Class (lift)
import Data.Attoparsec.ByteString qualified as AP
import Data.Bifunctor (first)
import Data.Bits (toIntegralSized)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Char (toUpper)
import Data.Coerce (coerce)
import Data.Default (Default (..))
import Data.Foldable (asum, toList)
import Data.Function (on)
import Data.List (find, groupBy, sortOn)
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Typeable (Proxy (..), Typeable, eqT, typeRep, (:~:) (..))
import Data.Word (Word16, Word32, Word8)
import GHC.Generics (C1, D1, Generic (..), Generically (..), K1 (..), M1 (..),
                     Meta (..), S1, (:*:) (..))
import GHC.TypeLits (KnownSymbol, symbolVal)

import Network.MQTT.Codec.Error (DecodeError (..), EncodeError (..))
import Network.MQTT.Codec.Primitive (Parser, encodeVarInt, encodeWord16,
                                     encodeWord32, parseBinary, parseString,
                                     parseStringPair, parseVarInt, parseWhole,
                                     parseWord16, parseWord32, parseWord8,
                                     putBinary, putString, putStringPair)
import Network.MQTT.Core (ClientId (..), ClientIdError, QoS (..), mkClientId,
                          qosToWord8)
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Property (Authentication (..), KeepAlive (..),
                              MessageExpiryInterval (..), PacketSize (..),
                              PropertyIdentifier (..), ReasonString (..),
                              ReceiveMaximum (..), SessionExpiryInterval (..),
                              SubscriptionIdentifier (..), TopicAlias (..),
                              TopicAliasMaximum (..), WillDelayInterval (..),
                              getMessageExpiryInterval,
                              integralToSubscriptionIdentifier,
                              mkSubscriptionIdentifier,
                              propertyIdentifierToWord8, propertyName,
                              word8ToPropertyIdentifier)
import Network.MQTT.Topic (Topic, TopicNameError, mkTopicName, renderTopicName)

-- Field -----------------------------------------------------------------------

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
    entry (property, value) = ByteString.cons (propertyIdentifierToWord8 property) <$> liftEither value

-- Property --------------------------------------------------------------------

-- | The encoder of a property's value. Its first argument names the property
-- in the error.
type Encoder a = Text -> a -> Either EncodeError ByteString

-- | A property of Table 2-4 (v5 §2.2.2.2): its identifier, and how its value
-- is written and read. The decoder parses the value and then checks it, so a
-- value that parses and breaks a rule is a 'Left' that the bytes after it
-- are still parsed past.
data Property a = Property
  { propertyIdentifier :: PropertyIdentifier
  , propertyEncode     :: Encoder a
  , propertyDecode     :: Parser (Either DecodeError a)
  }

-- | A property of some type of value.
data SomeProperty = forall v. (Eq v, Typeable v) => SomeProperty (Property v)

-- | The property with this identifier.
propertyOf :: PropertyIdentifier -> SomeProperty
propertyOf property =
  case property of
    PropPayloadFormatIndicator -> SomeProperty payloadFormatIndicator
    PropMessageExpiryInterval -> SomeProperty messageExpiryInterval
    PropContentType -> SomeProperty contentType
    PropResponseTopic -> SomeProperty responseTopic
    PropCorrelationData -> SomeProperty correlationData
    PropSubscriptionIdentifier -> SomeProperty subscriptionIdentifier
    PropSessionExpiryInterval -> SomeProperty sessionExpiryInterval
    PropAssignedClientIdentifier -> SomeProperty assignedClientIdentifier
    PropServerKeepAlive -> SomeProperty serverKeepAlive
    PropAuthenticationMethod -> SomeProperty authenticationMethod
    PropAuthenticationData -> SomeProperty authenticationData
    PropRequestProblemInformation -> SomeProperty requestProblemInformation
    PropWillDelayInterval -> SomeProperty willDelayInterval
    PropRequestResponseInformation -> SomeProperty requestResponseInformation
    PropResponseInformation -> SomeProperty responseInformation
    PropServerReference -> SomeProperty serverReference
    PropReasonString -> SomeProperty reasonString
    PropReceiveMaximum -> SomeProperty receiveMaximum
    PropTopicAliasMaximum -> SomeProperty topicAliasMaximum
    PropTopicAlias -> SomeProperty topicAlias
    PropMaximumQoS -> SomeProperty maximumQoS
    PropRetainAvailable -> SomeProperty retainAvailable
    PropUserProperty -> SomeProperty userProperty
    PropMaximumPacketSize -> SomeProperty maximumPacketSize
    PropWildcardSubscriptionAvailable -> SomeProperty wildcardSubscriptionAvailable
    PropSubscriptionIdentifierAvailable -> SomeProperty subscriptionIdentifierAvailable
    PropSharedSubscriptionAvailable -> SomeProperty sharedSubscriptionAvailable

-- A property that every value of its wire type is valid for.
plain :: PropertyIdentifier -> Encoder a -> Parser a -> Property a
plain property enc parser = Property property enc (Right <$> parser)

-- A property that some values of its wire type are not valid for.
checked :: PropertyIdentifier -> Encoder a -> Parser w -> (w -> Either DecodeError a) -> Property a
checked property enc parser check = Property property enc (check <$> parser)

-- A property that is 0 or 1. Any other value is a Protocol Error.
available :: PropertyIdentifier -> Property Bool
available property = checked property flag parseWord8 (flagValue (ProtocolViolation (InvalidPropertyValue property)))

-- Property - Properties -------------------------------------------------------

payloadFormatIndicator :: Property Bool
payloadFormatIndicator = checked PropPayloadFormatIndicator flag parseWord8 (flagValue (invalid PropPayloadFormatIndicator))

messageExpiryInterval :: Property MessageExpiryInterval
messageExpiryInterval = plain PropMessageExpiryInterval enc (MessageExpiryInterval <$> parseWord32)
  where
    enc :: Encoder MessageExpiryInterval
    enc name = word32 name . fromMaybe 0 . getMessageExpiryInterval

contentType :: Property Text
contentType = plain PropContentType putString parseString

-- | A Response Topic must be a valid topic name, so one with a wildcard is a
-- Protocol Error (v5 §3.3.2.3.5).
responseTopic :: Property Topic
responseTopic = checked PropResponseTopic enc parseString check
  where
    enc :: Encoder Topic
    enc name = putString name . renderTopicName

    check :: Text -> Either DecodeError Topic
    check txt = first (const (ProtocolViolation (InvalidPropertyValue PropResponseTopic))) (mkTopicName txt :: Either TopicNameError Topic)

correlationData :: Property ByteString
correlationData = plain PropCorrelationData putBinary parseBinary

-- | A Subscription Identifier is from 1 to 268,435,455 (v5 §3.8.2.1.2).
subscriptionIdentifier :: Property SubscriptionIdentifier
subscriptionIdentifier = checked PropSubscriptionIdentifier enc parseVarInt check
  where
    enc :: Encoder SubscriptionIdentifier
    enc _ identifier =
      maybe (Left (EncodeViolation (InvalidPropertyValue PropSubscriptionIdentifier))) Right do
        valid <- mkSubscriptionIdentifier (getSubscriptionIdentifier identifier)
        encodeVarInt (fromIntegral (getSubscriptionIdentifier valid))

    check :: Int -> Either DecodeError SubscriptionIdentifier
    check = maybe (Left (ProtocolViolation (InvalidPropertyValue PropSubscriptionIdentifier))) Right . integralToSubscriptionIdentifier

sessionExpiryInterval :: Property SessionExpiryInterval
sessionExpiryInterval = plain PropSessionExpiryInterval enc (SessionExpiryInterval <$> parseWord32)
  where
    enc :: Encoder SessionExpiryInterval
    enc name = word32 name . getSessionExpiryInterval

assignedClientIdentifier :: Property ClientId
assignedClientIdentifier = checked PropAssignedClientIdentifier enc parseString check
  where
    enc :: Encoder ClientId
    enc name = putString name . getClientId

    check :: Text -> Either DecodeError ClientId
    check txt = first (const (invalid PropAssignedClientIdentifier)) (mkClientId txt :: Either ClientIdError ClientId)

serverKeepAlive :: Property KeepAlive
serverKeepAlive = plain PropServerKeepAlive enc (KeepAlive <$> parseWord16)
  where
    enc :: Encoder KeepAlive
    enc name = word16 name . getKeepAlive

authenticationMethod :: Property Text
authenticationMethod = plain PropAuthenticationMethod putString parseString

authenticationData :: Property ByteString
authenticationData = plain PropAuthenticationData putBinary parseBinary

requestProblemInformation :: Property Bool
requestProblemInformation = available PropRequestProblemInformation

willDelayInterval :: Property WillDelayInterval
willDelayInterval = plain PropWillDelayInterval enc (WillDelayInterval <$> parseWord32)
  where
    enc :: Encoder WillDelayInterval
    enc name = word32 name . getWillDelayInterval

requestResponseInformation :: Property Bool
requestResponseInformation = available PropRequestResponseInformation

responseInformation :: Property Text
responseInformation = plain PropResponseInformation putString parseString

serverReference :: Property Text
serverReference = plain PropServerReference putString parseString

reasonString :: Property ReasonString
reasonString = plain PropReasonString enc (ReasonString . Just <$> parseString)
  where
    enc :: Encoder ReasonString
    enc name = putString name . fromMaybe Text.empty . getReasonString

-- | A Receive Maximum of 0 is a Protocol Error (v5 §3.1.2.11.3).
receiveMaximum :: Property ReceiveMaximum
receiveMaximum = checked PropReceiveMaximum enc parseWord16 (fmap ReceiveMaximum . require (InvalidPropertyValue PropReceiveMaximum) (/= 0))
  where
    enc :: Encoder ReceiveMaximum
    enc _ (ReceiveMaximum 0) = Left (EncodeViolation (InvalidPropertyValue PropReceiveMaximum))
    enc name r = word16 name (getReceiveMaximum r)

topicAliasMaximum :: Property TopicAliasMaximum
topicAliasMaximum = plain PropTopicAliasMaximum enc (TopicAliasMaximum <$> parseWord16)
  where
    enc :: Encoder TopicAliasMaximum
    enc name = word16 name . getTopicAliasMaximum

topicAlias :: Property TopicAlias
topicAlias = checked PropTopicAlias enc parseWord16 (fmap TopicAlias . require TopicAliasZero (/= 0))
  where
    enc :: Encoder TopicAlias
    enc name = word16 name . getTopicAlias

maximumQoS :: Property QoS
maximumQoS = checked PropMaximumQoS enc parseWord8 check
  where
    enc :: Encoder QoS
    enc _ = Right . ByteString.singleton . qosToWord8

    check :: Word8 -> Either DecodeError QoS
    check 0 = pure AtMostOnce
    check 1 = pure AtLeastOnce
    check _ = Left (ProtocolViolation (InvalidPropertyValue PropMaximumQoS))

retainAvailable :: Property Bool
retainAvailable = available PropRetainAvailable

userProperty :: Property (Text, Text)
userProperty = plain PropUserProperty putStringPair parseStringPair

maximumPacketSize :: Property PacketSize
maximumPacketSize = checked PropMaximumPacketSize enc parseWord32 (fmap PacketSize . require (InvalidPropertyValue PropMaximumPacketSize) (/= 0))
  where
    enc :: Encoder PacketSize
    enc name = word32 name . getPacketSize

wildcardSubscriptionAvailable :: Property Bool
wildcardSubscriptionAvailable = available PropWildcardSubscriptionAvailable

subscriptionIdentifierAvailable :: Property Bool
subscriptionIdentifierAvailable = available PropSubscriptionIdentifierAvailable

sharedSubscriptionAvailable :: Property Bool
sharedSubscriptionAvailable = available PropSharedSubscriptionAvailable

flag :: Encoder Bool
flag _ b = Right (ByteString.singleton (if b then 1 else 0))

word16 :: Encoder Word16
word16 _ = Right . encodeWord16

word32 :: Encoder Word32
word32 _ = Right . encodeWord32

flagValue :: DecodeError -> Word8 -> Either DecodeError Bool
flagValue _ 0   = pure False
flagValue _ 1   = pure True
flagValue err _ = Left err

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

-- PropertyField ---------------------------------------------------------------

-- | A property of a record: the property, and how the record holds its value.
data PropertyField r where
  -- | Absent from the wire when the field has the value it has in the
  -- default record.
  Defaulted :: Eq a => Property a -> (r -> a) -> (a -> r -> r) -> PropertyField r
  -- | Absent from the wire when the field is 'Nothing'.
  Optional :: Property a -> (r -> Maybe a) -> (Maybe a -> r -> r) -> PropertyField r
  -- | On the wire once for each element of the field.
  Repeated :: Property a -> (r -> [a]) -> ([a] -> r -> r) -> PropertyField r

fieldProperty :: PropertyField r -> PropertyIdentifier
fieldProperty (Defaulted p _ _) = propertyIdentifier p
fieldProperty (Optional p _ _)  = propertyIdentifier p
fieldProperty (Repeated p _ _)  = propertyIdentifier p

-- | A field of a part of a record, as a field of the record.
focus :: forall s r. (s -> r) -> (r -> s -> s) -> PropertyField r -> PropertyField s
focus view update field =
  case field of
    Defaulted p get set -> Defaulted p (get . view) (within set)
    Optional p get set  -> Optional p (get . view) (within set)
    Repeated p get set  -> Repeated p (get . view) (within set)
  where
    within :: (x -> r -> r) -> x -> s -> s
    within set x whole = update (set x (view whole)) whole

-- | Put a field before the field of this property, or last if there is none.
insertBefore :: forall r. PropertyIdentifier -> PropertyField r -> [PropertyField r] -> [PropertyField r]
insertBefore property field fields = before ++ field : after
  where
    before, after :: [PropertyField r]
    (before, after) = break ((== property) . fieldProperty) fields

-- Schema ----------------------------------------------------------------------

-- | The properties of a record, in the order they are written.
data Schema r = Schema
  { schemaFields  :: [PropertyField r]
  , schemaDefault :: r
    -- ^ the record an empty property list decodes to
  , schemaRule    :: (PropertyIdentifier -> Bool) -> r -> Maybe ProtocolError
    -- ^ a rule over the whole record; the first argument tells whether a
    -- property is on the wire
  }

-- | The properties of a record that are on the wire.
schemaEncode :: forall r. Schema r -> r -> Either EncodeError [Field]
schemaEncode s r = maybe (Right fields) (Left . EncodeViolation) (schemaRule s (`elem` map fst fields) r)
  where
    fields :: [Field]
    fields = concatMap emit (schemaFields s)

    emit :: PropertyField r -> [Field]
    emit (Defaulted p get _)
      | get r == get (schemaDefault s) = []
      | otherwise = [entry p (get r)]
    emit (Optional p get _) = map (entry p) (toList (get r))
    emit (Repeated p get _) = map (entry p) (get r)

    entry :: Property a -> a -> Field
    entry p x = (propertyIdentifier p, propertyEncode p (propertyName (propertyIdentifier p)) x)

-- A property read from the wire: the position of its field in the schema,
-- whether the field repeats, and the update of the record, or the rule its
-- value breaks.
data Found r = Found
  { foundField    :: Int
  , foundProperty :: PropertyIdentifier
  , foundRepeats  :: Bool
  , foundUpdate   :: Either DecodeError (r -> r)
  }

-- | The properties of a record, with their length before them. A property
-- list that cannot be parsed is Malformed Packet before any rule it breaks is
-- a Protocol Error (v5 §1.2).
schemaParser :: forall r. Schema r -> Parser r
schemaParser s = do
  n <- parseVarInt
  body <- lift (AP.take n)
  liftEither (parseWhole block body >>= settle s)
  where
    fields :: [(Int, PropertyField r)]
    fields = zip [0 ..] (schemaFields s)

    block :: Parser [Found r]
    block = do
      done <- lift AP.atEnd
      if done
        then pure []
        else (:) <$> entry <*> block

    entry :: Parser (Found r)
    entry = do
      ident <- parseVarInt
      property <- maybe (throwError (MalformedPacket "unknown property identifier")) pure (toIntegralSized ident >>= word8ToPropertyIdentifier)
      (i, field) <- maybe (throwError (MalformedPacket "property not allowed in this packet")) pure (find ((== property) . fieldProperty . snd) fields)
      case field of
        Defaulted p _ set -> Found i property False . fmap set <$> propertyDecode p
        Optional p _ set -> Found i property False . fmap (set . Just) <$> propertyDecode p
        Repeated p get set -> Found i property True . fmap (\x r -> set (x : get r) r) <$> propertyDecode p

-- The record of the properties read. The rules are checked field by field in
-- the order of the schema, a property given twice before the value of either.
settle :: forall r. Schema r -> [Found r] -> Either DecodeError r
settle s found = traverse updates (groupBy ((==) `on` foundField) (sortOn foundField found)) >>= check . foldr ($) (schemaDefault s) . concat
  where
    updates :: [Found r] -> Either DecodeError [r -> r]
    updates (x : _ : _) | not (foundRepeats x) = Left (duplicate (foundProperty x))
    updates xs = traverse foundUpdate xs

    check :: r -> Either DecodeError r
    check r = maybe (pure r) (Left . ProtocolViolation) (schemaRule s present r)

    present :: PropertyIdentifier -> Bool
    present property = any ((== property) . foundProperty) found

-- | It is a Protocol Error to include Authentication Data if there is no
-- Authentication Method (v5 §3.1.2.11.10).
authRule :: (PropertyIdentifier -> Bool) -> Authentication -> Maybe ProtocolError
authRule present authentication
  | Text.null (propAuthenticationMethod authentication), present PropAuthenticationData = Just AuthDataWithoutMethod
  | otherwise = Nothing

-- Schema - Generic ------------------------------------------------------------

-- | The schema of a record whose fields are named after their properties: a
-- field @propServerReference@ holds 'PropServerReference'. A field of the
-- type of the property's value is absent from the wire when it has the value
-- it has in the given default record; a 'Maybe' of it is absent when
-- 'Nothing'; a list of it repeats the property. The properties are written
-- in the order of the fields.
--
-- A field of the type 'Authentication', whatever its name, holds the
-- properties of that record, and the record's rule is a rule of the schema.
--
-- Any other field that names no property, or has a type its property cannot
-- be held in, is an 'error' when the schema is first used.
genericSchema :: forall r. (Generic r, GProperties (Rep r)) => r -> Schema r
genericSchema d =
  Schema
    { schemaFields = fields
    , schemaDefault = d
    , schemaRule = \present r -> asum [rule present r | rule <- rules]
    }
  where
    fields :: [PropertyField r]
    rules :: [(PropertyIdentifier -> Bool) -> r -> Maybe ProtocolError]
    (fields, rules) = gproperties from \x _ -> to x
{-# INLINE genericSchema #-}

-- | The fields of a record's generic representation, and the rules over
-- them, given how the record holds the representation. The accessors are
-- built as the representation is walked, so each one inlines to a field
-- selector or a record update.
class GProperties f where
  gproperties :: (r -> f p) -> (f p -> r -> r) -> ([PropertyField r], [(PropertyIdentifier -> Bool) -> r -> Maybe ProtocolError])

instance GProperties f => GProperties (D1 m f) where
  gproperties get set = gproperties (unM1 . get) (set . M1)
  {-# INLINE gproperties #-}

instance GProperties f => GProperties (C1 m f) where
  gproperties get set = gproperties (unM1 . get) (set . M1)
  {-# INLINE gproperties #-}

instance (GProperties f, GProperties g) => GProperties (f :*: g) where
  gproperties :: forall r p. (r -> (f :*: g) p) -> ((f :*: g) p -> r -> r) -> ([PropertyField r], [(PropertyIdentifier -> Bool) -> r -> Maybe ProtocolError])
  gproperties get set =
    gproperties (left . get) (\x r -> set (x :*: right (get r)) r)
      <> gproperties (right . get) (\y r -> set (left (get r) :*: y) r)
    where
      left :: (f :*: g) p -> f p
      left (x :*: _) = x

      right :: (f :*: g) p -> g p
      right (_ :*: y) = y
  {-# INLINE gproperties #-}

instance (KnownSymbol name, Typeable a) => GProperties (S1 ('MetaSel ('Just name) u s l) (K1 i a)) where
  gproperties get set = fieldProperties (symbolVal (Proxy :: Proxy name)) (unK1 . unM1 . get) (set . M1 . K1)
  {-# INLINE gproperties #-}

-- | The properties of the record field of this name, and the rules over
-- them, given how the record holds the field.
fieldProperties :: forall r a. Typeable a => String -> (r -> a) -> (a -> r -> r) -> ([PropertyField r], [(PropertyIdentifier -> Bool) -> r -> Maybe ProtocolError])
fieldProperties name get set
  | Just Refl <- eqT @a @Authentication = (map (focus get set) (schemaFields nested), [\present -> schemaRule nested present . get])
  | otherwise =
      case propertyOf <$> fieldIdentifier name of
        Nothing -> error ("genericSchema: no property for the field '" <> name <> "'")
        Just (SomeProperty (p :: Property v))
          | Just Refl <- eqT @a @v -> ([Defaulted p get set], [])
          | Just Refl <- eqT @a @(Maybe v) -> ([Optional p get set], [])
          | Just Refl <- eqT @a @[v] -> ([Repeated p get set], [])
          | otherwise -> error ("genericSchema: the field '" <> name <> "' cannot hold its property in a " <> show (typeRep (Proxy :: Proxy a)))
  where
    nested :: Schema Authentication
    nested = schema

-- | The property a record field is named after.
fieldIdentifier :: String -> Maybe PropertyIdentifier
fieldIdentifier "propUserProperties" = Just PropUserProperty
fieldIdentifier "propSubscriptionIdentifiers" = Just PropSubscriptionIdentifier
fieldIdentifier (c : cs) = find ((== toUpper c : cs) . show) [minBound .. maxBound]
fieldIdentifier [] = Nothing

-- Properties ------------------------------------------------------------------

-- | A record of the properties of a packet.
class Properties r where
  schema :: Schema r

-- | Implemented via 'genericSchema' of 'def'.
instance (Generic a, Default a, GProperties (Rep a)) => Properties (Generically a) where
  schema = coerce (genericSchema (def :: a))
  {-# INLINE schema #-}

-- | The Authentication Method is written before the Authentication Data.
--
-- @since 1.0.0
instance Properties Authentication where
  schema =
    Schema
      { schemaFields =
          [ Defaulted authenticationMethod propAuthenticationMethod \x r -> r {propAuthenticationMethod = x}
          , Defaulted authenticationData propAuthenticationData \x r -> r {propAuthenticationData = x}
          ]
      , schemaDefault = def
      , schemaRule = authRule
      }

-- | The properties of a record that are on the wire.
propertyFields :: Properties r => r -> Either EncodeError [Field]
propertyFields = schemaEncode schema

-- | The properties of a record, with their length before them.
parseProperties :: Properties r => Parser r
parseProperties = schemaParser schema
