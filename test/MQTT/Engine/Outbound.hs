{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Engine.Outbound": which requests go out, as what,
-- and in what order.
module MQTT.Engine.Outbound
  ( tests,
    -- * Properties
    prop_publishLimits,
    prop_maximumPacketSize,
    prop_subscribeValidation,
    prop_outboundAliases,
    prop_freedIdentifierOrder,
    prop_aliasSizeFallback,
    prop_aliasSizeBoundary,
    prop_waitingOrder,
    prop_quotaPubcomp,
    prop_pubcompErrorAcknowledged,
  )
where

import Control.DeepSeq (NFData)
import Data.ByteString qualified as ByteString
import Data.Data (Data)
import Data.Default (def)
import Data.Foldable (toList)
import Data.List (mapAccumL)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (isJust, isNothing)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word16, Word32)
import GHC.Generics (Generic)
import Hedgehog (Gen, Property, annotate, cover, failure, forAll, property,
                 withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Language.Haskell.TH.Syntax (Lift)
import Test.Tasty (TestTree, testGroup)
import Test.Vectors (named)

import Network.MQTT.Codec (EncodeError (..), encodePacket)
import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Engine (Engine (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckProperties)
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect)
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Disconnect qualified as Disconnect
import Network.MQTT.Packet.Publish (Publish (..), PublishProperties,
                                    PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe (Subscribe (..), SubscribeProperties (..))
import Network.MQTT.Packet.Unsubscribe (Unsubscribe (..))
import Network.MQTT.Property (Authentication (..), MessageExpiryInterval (..),
                              PacketSize (..), ReasonString (..),
                              ReceiveMaximum (..),
                              SubscriptionIdentifier (NoSubscriptionIdentifier),
                              TopicAlias (..), TopicAliasMaximum (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (RetainHandling (..), SharedFilter (..),
                                  SubscribeOptions (..), Subscription (..),
                                  SubscriptionFilter (..), TopicFilter (..))
import Network.MQTT.Topic (Topic (..), TopicLevel (..), mkTopicFilter,
                           renderTopicFilter)
import Test.Engine (Trace (..), accepting, ackOf, at, connectFor, connectedBy,
                    opening, outbound, refuses, renderTraces, run, runFrom,
                    sent)
import Test.Gen.Core (genBytes, genQoS, genVersion)
import Test.Gen.Engine (genHandshake, unlimited, withMethod)
import Test.Gen.Packet (genMessage, message)
import Test.Gen.Property (genPublishProperties, genRetainHandling,
                          genSubscriptionIdentifier)
import Test.Tree (example, prop, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Outbound"
    [ prop "publishLimits" prop_publishLimits,
      prop "maximumPacketSize" prop_maximumPacketSize,
      prop "subscribeValidation" prop_subscribeValidation,
      prop "outboundAliases" prop_outboundAliases,
      example "freedIdentifierOrder" prop_freedIdentifierOrder,
      example "aliasSizeFallback" prop_aliasSizeFallback,
      prop "aliasSizeBoundary" prop_aliasSizeBoundary,
      example "waitingOrder" prop_waitingOrder,
      example "quotaPubcomp" prop_quotaPubcomp,
      example "pubcompErrorAcknowledged" prop_pubcompErrorAcknowledged
    ]

--------------------------------------------------------------------------------

-- | A publish is refused, nothing sent, when it carries its own Topic Alias
-- or a Subscription Identifier, when its QoS is above the server's Maximum
-- QoS, or when it is retained and the server has no Retain Available.
-- Otherwise its PUBLISH goes out as requested: QoS 0 completes at once,
-- QoS 1 and 2 take the first packet identifier.
prop_publishLimits :: Property
prop_publishLimits = withTests 1000 $ property do
  spec "MQTT-3.2.2-11, MQTT-3.2.2-14, MQTT-3.3.4-6, v5 §3.3.2.3.4"
  version <- forAll genVersion
  (connect, connAck) <- forAll (plain . unlimited <$> genHandshake version)
  request <- forAll (genRequest version)
  let traces = runFrom (connectedBy connect connAck) (at 0 [Command (CmdPublish (RequestId 5) request)])
      properties = messageProperties request
      limits = connAckProperties connAck
      refusals =
        [SubscriptionIdentifierNotAllowed | not (null (Publish.propSubscriptionIdentifiers properties))]
          ++ [QoSNotSupported | messageQoS request > ConnAck.propMaximumQoS limits]
          ++ [RetainNotSupported | messageRetain request, not (ConnAck.propRetainAvailable limits)]
  cover 20 "sent" (null refusals)
  cover 3 "Subscription Identifier" (SubscriptionIdentifierNotAllowed `elem` refusals)
  cover 3 "above Maximum QoS" (QoSNotSupported `elem` refusals)
  cover 3 "retained without Retain Available" (RetainNotSupported `elem` refusals)
  annotate (renderTraces traces)
  case traces of
    [t]
      | not (null refusals) -> refuses (`elem` refusals) (RequestId 5) t
      | messageQoS request == AtMostOnce ->
          traceOutputs t === [Send (PublishPacket (Publish False Nothing (named request))), Complete (RequestId 5) PublishSent]
      | otherwise -> traceOutputs t === [Send (PublishPacket (Publish False (Just (PacketId 1)) (named request)))]
    _ -> failure
  where
    -- No Topic Alias Maximum, so the PUBLISH goes out as requested.
    plain :: (c, ConnAck) -> (c, ConnAck)
    plain (connect, connAck) = (connect, connAck {connAckProperties = (connAckProperties connAck) {ConnAck.propTopicAliasMaximum = TopicAliasMaximum 0}})

    -- On 5.0 a request sometimes carries a Subscription Identifier. No Message
    -- Expiry Interval, which could run out at once.
    genRequest :: ProtocolVersion -> Gen (Message Topic PublishProperties)
    genRequest MQTT311 = genMessage (const False) (pure def)
    genRequest MQTT50 = genMessage Publish.propPayloadFormatIndicator (callerSet <$> genPublishProperties <*> genIds)

    callerSet :: PublishProperties -> [SubscriptionIdentifier] -> PublishProperties
    callerSet properties ids =
      properties {Publish.propMessageExpiryInterval = NoMessageExpiryInterval, Publish.propSubscriptionIdentifiers = ids}

    genIds :: Gen [SubscriptionIdentifier]
    genIds = Gen.frequency [(5, pure []), (1, Gen.list (Range.linear 1 2) genSubscriptionIdentifier)]

-- | A request whose packet is larger than the server's Maximum Packet Size
-- fails with 'PacketTooLarge', or with another rule it breaks, and nothing is
-- sent. The size is that of the packet as it would go out: a PUBLISH with
-- its packet identifier and no Topic Alias, an AUTH with reason 0x19 and the
-- CONNECT's Authentication Method. One that fits goes out.
prop_maximumPacketSize :: Property
prop_maximumPacketSize = withTests 1000 $ property do
  spec "MQTT-3.2.2-15, MQTT-3.15.2-2, MQTT-3.15.2-3"
  limit <- forAll (Gen.word32 (Range.linear 2 80))
  request <- forAll genSized
  (connect, connAck) <- forAll (needs request . limited limit <$> genHandshake MQTT50)
  let traces = runFrom (connectedBy connect connAck) (at 0 [Command (command request)])
      limits = connAckProperties connAck
      wire = packet request
      size = either (const 0) (fromIntegral . ByteString.length) (encodePacket MQTT50 wire)
      refusals =
        [QoSNotSupported | Publishing m <- [request], messageQoS m > ConnAck.propMaximumQoS limits]
          ++ [RetainNotSupported | Publishing m <- [request], messageRetain m, not (ConnAck.propRetainAvailable limits)]
          ++ [PacketTooLarge | size > limit]
  cover 20 "sent" (null refusals)
  cover 20 "too large" (PacketTooLarge `elem` refusals)
  cover 3 "too large, and above Maximum QoS or retained" (PacketTooLarge `elem` refusals && length refusals > 1)
  cover 5 "PUBLISH too large" (isPublish request && PacketTooLarge `elem` refusals)
  cover 5 "AUTH too large" (isReauth request && PacketTooLarge `elem` refusals)
  cover 5 "DISCONNECT too large" (isDisconnect request && PacketTooLarge `elem` refusals)
  annotate ("size " <> show size)
  annotate (renderTraces traces)
  case traces of
    [t]
      | not (null refusals) -> refuses (`elem` refusals) (RequestId 5) t
      | otherwise -> traceOutputs t === Send wire : after request
    _ -> failure
  where
    limited :: Word32 -> (c, ConnAck) -> (c, ConnAck)
    limited n (connect, connAck) =
      (connect, connAck {connAckProperties = (connAckProperties connAck) {ConnAck.propMaximumPacketSize = PacketSize n, ConnAck.propTopicAliasMaximum = TopicAliasMaximum 0}})

    needs :: Sized -> (Connect, ConnAck) -> (Connect, ConnAck)
    needs (Reauthenticating _) = withMethod "M"
    needs _                    = id

    after :: Sized -> [Output]
    after (Publishing m) = [Complete (RequestId 5) PublishSent | messageQoS m == AtMostOnce]
    after (Disconnecting _) = [Complete (RequestId 5) DisconnectDone, Close ClosedByUser]
    after _ = []

    isPublish, isReauth, isDisconnect :: Sized -> Bool
    isPublish (Publishing _) = True
    isPublish _              = False
    isReauth (Reauthenticating _) = True
    isReauth _                    = False
    isDisconnect (Disconnecting _) = True
    isDisconnect _                 = False

-- | A request of 'prop_maximumPacketSize', whose packet varies in size.
data Sized
  = Publishing (Message Topic PublishProperties)
  | Subscribing Text
  | Unsubscribing Text
  | Disconnecting (Maybe Text)
  | Reauthenticating Auth.AuthProperties
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

genSized :: Gen Sized
genSized =
  Gen.choice
    [ Publishing <$> (message "t" <$> genBytes (Range.linear 0 60) <*> genQoS <*> Gen.bool),
      Subscribing <$> genFilterText,
      Unsubscribing <$> genFilterText,
      Disconnecting <$> Gen.maybe (Text.pack <$> Gen.string (Range.linear 0 60) Gen.alpha),
      Reauthenticating . (\bytes -> def {Auth.propAuthentication = def {propAuthenticationData = bytes}}) <$> genBytes (Range.linear 0 60)
    ]
  where
    genFilterText :: Gen Text
    genFilterText = Text.pack <$> Gen.string (Range.linear 1 40) Gen.alpha

command :: Sized -> Command
command request = case request of
  Publishing m -> CmdPublish r m
  Subscribing f -> CmdSubscribe r (Subscription (PlainFilter (filt f)) plainOptions :| []) def
  Unsubscribing f -> CmdUnsubscribe r (PlainFilter (filt f) :| []) def
  Disconnecting reason -> CmdDisconnect r (Disconnect (ReasonCode 0x00) def {Disconnect.propReasonString = ReasonString reason})
  Reauthenticating properties -> CmdReauthenticate r (Auth (ReasonCode 0x00) properties)
  where
    r :: RequestId
    r = RequestId 5

-- | The packet of a request as it goes out on a fresh connection whose
-- CONNECT's Authentication Method is @M@.
packet :: Sized -> Packet
packet request = case request of
  Publishing m -> PublishPacket (Publish False (PacketId 1 <$ guardQoS m) (named m))
  Subscribing f -> SubscribePacket (Subscribe (PacketId 1) def (Subscription (PlainFilter (filt f)) plainOptions :| []))
  Unsubscribing f -> UnsubscribePacket (Unsubscribe (PacketId 1) def (PlainFilter (filt f) :| []))
  Disconnecting reason -> DisconnectPacket (Disconnect (ReasonCode 0x00) def {Disconnect.propReasonString = ReasonString reason})
  Reauthenticating properties -> AuthPacket (Auth (ReasonCode 0x19) properties {Auth.propAuthentication = (Auth.propAuthentication properties) {propAuthenticationMethod = "M"}})
  where
    guardQoS :: Message Topic PublishProperties -> Maybe ()
    guardQoS m = if messageQoS m == AtMostOnce then Nothing else Just ()

plainOptions :: SubscribeOptions
plainOptions = SubscribeOptions AtMostOnce False False SendRetainedOnSubscribe

-- | Which filters of the catalogue are what.
data Filter = Filter
  { filterValue       :: SubscriptionFilter,
    filterWildcard    :: Bool,
    filterShared      :: Bool,
    filterSharePrefix :: Bool
  }
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | A SUBSCRIBE is refused, nothing sent, when it uses what the server's
-- CONNACK said it does not support (a wildcard, also inside a shared
-- filter; a shared subscription; a Subscription Identifier), when it sets No
-- Local on a shared subscription, or on 5.0 when a plain filter starts with
-- @$share/@. On 3.1.1 a shared filter, any option but the Maximum QoS, and a
-- Subscription Identifier cannot be encoded. An UNSUBSCRIBE has the
-- @$share/@ and 3.1.1 rules. Otherwise the packet goes out as requested.
prop_subscribeValidation :: Property
prop_subscribeValidation = withTests 1000 $ property do
  spec "MQTT-3.8.3-4, MQTT-4.8.2-1, v5 §3.2.2.3.11, v5 §3.2.2.3.12, v5 §3.2.2.3.13, v5 §3.8.3.1"
  version <- forAll genVersion
  (connect, connAck) <- forAll (unlimited <$> genHandshake version)
  subscribing <- forAll Gen.bool
  subscriptions <- forAll (nonEmpty ((,) <$> genFilter <*> genOptions))
  identifier <- forAll (Gen.frequency [(2, pure NoSubscriptionIdentifier), (1, genSubscriptionIdentifier)])
  let limits = connAckProperties connAck
      filters = fmap fst subscriptions
      properties = def {propSubscriptionIdentifier = identifier}
      requested = fmap (\(f, o) -> Subscription (filterValue f) o) subscriptions
      input
        | subscribing = CmdSubscribe (RequestId 7) requested properties
        | otherwise = CmdUnsubscribe (RequestId 7) (fmap filterValue filters) def
      traces = runFrom (connectedBy connect connAck) (at 0 [Command input])
      prefixed = [InvalidRequest (SharePrefixInPlainFilter (renderTopicFilter t)) | version == MQTT50, f <- toList filters, filterSharePrefix f, PlainFilter t <- [filterValue f]]
      refusals
        | subscribing =
            [SharedNotSupported | any filterShared filters, not (ConnAck.propSharedSubscriptionAvailable limits)]
              ++ [WildcardNotSupported | any filterWildcard filters, not (ConnAck.propWildcardSubscriptionAvailable limits)]
              ++ [SubscriptionIdentifierNotSupported | identifier /= NoSubscriptionIdentifier, not (ConnAck.propSubscriptionIdentifierAvailable limits)]
              ++ [InvalidRequest (EncodeViolation SharedSubscriptionWithNoLocal) | version == MQTT50, (f, o) <- toList subscriptions, filterShared f, subOptNoLocal o]
              ++ prefixed
        | otherwise = prefixed
      unencodable
        | version == MQTT50 = False
        | subscribing = any filterShared filters || any ((/= plainOptions) . withoutQoS . snd) subscriptions || identifier /= NoSubscriptionIdentifier
        | otherwise = any filterShared filters
      allowed err = err `elem` refusals || (unencodable && isInvalid err)
  cover 20 "sent" (null refusals && not unencodable)
  cover 5 "refused for what the server does not support" (any (`elem` [SharedNotSupported, WildcardNotSupported, SubscriptionIdentifierNotSupported]) refusals)
  cover 1 "No Local on a shared subscription" (InvalidRequest (EncodeViolation SharedSubscriptionWithNoLocal) `elem` refusals)
  cover 3 "a plain filter starting with $share/" (not (null prefixed))
  cover 5 "unencodable on 3.1.1" unencodable
  cover 3 "$share/ plain filter on 3.1.1, sent" (version == MQTT311 && any filterSharePrefix filters && not unencodable)
  annotate (renderTraces traces)
  case traces of
    [t]
      | null refusals && not unencodable ->
          sent (traceOutputs t)
            === [ if subscribing
                    then SubscribePacket (Subscribe (PacketId 1) properties requested)
                    else UnsubscribePacket (Unsubscribe (PacketId 1) def (fmap filterValue filters))
                ]
      | otherwise -> refuses allowed (RequestId 7) t
    _ -> failure
  where
    genFilter :: Gen Filter
    genFilter =
      Gen.element
        [ Filter (PlainFilter "a") False False False,
          Filter (PlainFilter "a/+") True False False,
          Filter (PlainFilter "a/#") True False False,
          Filter (SharedSubscription (SharedFilter "g" "a")) False True False,
          Filter (SharedSubscription (SharedFilter "g" "a/#")) True True False,
          Filter (PlainFilter "$share/g/a") False False True
        ]

    genOptions :: Gen SubscribeOptions
    genOptions =
      SubscribeOptions
        <$> genQoS
        <*> Gen.bool
        <*> Gen.frequency [(3, pure False), (1, pure True)]
        <*> Gen.frequency [(3, pure SendRetainedOnSubscribe), (1, genRetainHandling)]

    nonEmpty :: Gen a -> Gen (NonEmpty a)
    nonEmpty g = (:|) <$> g <*> Gen.list (Range.linear 0 2) g

    withoutQoS :: SubscribeOptions -> SubscribeOptions
    withoutQoS o = o {subOptMaxQoS = AtMostOnce}

    isInvalid :: LocalError -> Bool
    isInvalid (InvalidRequest _) = True
    isInvalid _                  = False

-- | Outbound Topic Aliases, first come, first served: the first PUBLISH on a
-- topic defines the next alias while the server's Topic Alias Maximum
-- allows, and carries the topic; later ones carry the alias and an empty
-- topic; a topic with no alias left goes in full. None on 3.1.1, none with
-- a maximum of 0, and none is kept with an in-flight message.
prop_outboundAliases :: Property
prop_outboundAliases = withTests 1000 $ property do
  spec "MQTT-3.3.2-8, MQTT-3.3.2-9, MQTT-3.2.2-17, MQTT-3.2.2-18, v5 §3.3.2.3.4"
  version <- forAll genVersion
  aliasMax <- forAll (if version == MQTT50 then Gen.word16 (Range.constant 0 3) else pure 0)
  (connect, connAck) <- forAll (open aliasMax . unlimited <$> genHandshake version)
  requests <- forAll (Gen.list (Range.linear 1 8) ((,) <$> Gen.element ["a", "b/c", "d", "e/f/g"] <*> Gen.element [AtMostOnce, AtLeastOnce]))
  let traces = runFrom (connectedBy connect connAck) (at 0 (zipWith publishing [10 ..] requests))
      expected = snd (mapAccumL (aliasFor aliasMax) [] (map fst requests))
  cover 10 "alias defined" (any (\(t, a) -> t /= emptyName && isJust a) expected)
  cover 5 "alias used alone" (any ((== emptyName) . fst) expected)
  cover 5 "no alias left" (aliasMax > 0 && any (\(t, a) -> t /= emptyName && isNothing a) expected)
  cover 10 "no aliases" (aliasMax == 0)
  annotate (renderTraces traces)
  map aliases traces === map (: []) expected
  where
    -- Quota and QoS enough for every request.
    open :: Word16 -> (c, ConnAck) -> (c, ConnAck)
    open n (connect, connAck) =
      ( connect,
        connAck
          { connAckProperties =
              (connAckProperties connAck)
                { ConnAck.propTopicAliasMaximum = TopicAliasMaximum n,
                  ConnAck.propReceiveMaximum = ReceiveMaximum maxBound,
                  ConnAck.propMaximumQoS = ExactlyOnce
                }
          }
      )

    publishing :: Word -> (Topic, QoS) -> Input
    publishing r (topic, qos) = Command (CmdPublish (RequestId (fromIntegral r)) (outbound qos) {messageTopic = topic})

    aliasFor :: Word16 -> [(Topic, Word16)] -> Topic -> ([(Topic, Word16)], (Topic, Maybe Word16))
    aliasFor n table topic = case lookup topic table of
      Just a -> (table, (emptyName, Just a))
      Nothing
        | length table < fromIntegral n -> (table ++ [(topic, next)], (topic, Just next))
        | otherwise -> (table, (topic, Nothing))
      where
        next :: Word16
        next = fromIntegral (length table) + 1

    aliases :: Trace -> [(Topic, Maybe Word16)]
    aliases t = [(nameOf (messageTopic (publishMessage p)), alias (publishMessage p)) | PublishPacket p <- sent (traceOutputs t)]

-- | The topic name a PUBLISH's topic goes out under; empty when an alias
-- stands for it.
nameOf :: PublishTopic -> Topic
nameOf (Named name)            = name
nameOf (NamedWithAlias name _) = name
nameOf (AliasOnly _)           = emptyName

alias :: Message PublishTopic PublishProperties -> Maybe Word16
alias m = case messageTopic m of
  Named _            -> Nothing
  NamedWithAlias _ a -> Just (getTopicAlias a)
  AliasOnly a        -> Just (getTopicAlias a)

--------------------------------------------------------------------------------

-- | All 65,535 packet identifiers are taken by SUBSCRIBEs awaiting SUBACK, and
-- a QoS 1 publish and then a subscribe wait for one. The SUBACK that frees
-- identifier 1 sends the waiting SUBSCRIBE, though the publish was asked for
-- first; the SUBACK that frees identifier 2 sends the PUBLISH.
prop_freedIdentifierOrder :: Property
prop_freedIdentifierOrder = property do
  let full = opening (connectFor MQTT50) (accepting MQTT50 False def) ++ at 0 (map subscribing [10 .. 65544])
      waiting = full ++ at 0 [Command (CmdPublish (RequestId 5) (outbound AtLeastOnce)), subscribing 6]
      traces = run MQTT50 (waiting ++ at 0 [subAck 1, subAck 2])
      queued = traceEngine (traces !! (length waiting - 1))
      first = traces !! length waiting
      second = last traces
  annotate (renderTraces [first, second])
  length (engineInFlight queued) === 65535
  length (engineWaitingPublishes queued) === 1
  length (engineWaitingRequests queued) === 1
  [subscribePacketId s | SubscribePacket s <- sent (traceOutputs first)] === [PacketId 1]
  [p | PublishPacket p <- sent (traceOutputs second)] === [Publish False (Just (PacketId 2)) (named (outbound AtLeastOnce))]
  [s | SubscribePacket s <- sent (traceOutputs second)] === []
  length (engineWaitingPublishes (traceEngine second)) === 0
  length (engineWaitingRequests (traceEngine second)) === 0
  where
    subscribing :: Word -> Input
    subscribing r = Command (CmdSubscribe (RequestId (fromIntegral r)) (Subscription (PlainFilter "a/#") plainOptions :| []) def)

    subAck :: Word16 -> Input
    subAck p = Received (SubAckPacket (ackOf p 0x00) {ackReason = ReasonCode 0x00 :| []})

-- | The aliased PUBLISH is the packet on the wire, so it is the one checked
-- against the server's Maximum Packet Size. A QoS 1 PUBLISH to @t@ with a
-- one-byte payload is 9 bytes, 12 with an alias definition, and with the
-- alias alone 11 plus the payload. With a limit of 10 the first send goes
-- with the full topic and defines no alias; with 12 it defines alias 1, and
-- a later three-byte payload goes with the full topic (11 bytes), not the
-- alias alone (13). A PUBLISH too large in every form is refused.
prop_aliasSizeFallback :: Property
prop_aliasSizeFallback = property do
  spec "MQTT-3.2.2-15"
  let small = run MQTT50 (opening (connectFor MQTT50) (accepting MQTT50 False (limits 10)) ++ at 0 [publishing 5 "x"])
      large = run MQTT50 (opening (connectFor MQTT50) (accepting MQTT50 False (limits 12)) ++ at 0 [publishing 5 "x", publishing 6 "xxx"])
      tooLarge = run MQTT50 (opening (connectFor MQTT50) (accepting MQTT50 False (limits 10)) ++ at 0 [publishing 5 "xxx"])
  annotate (renderTraces small)
  annotate (renderTraces large)
  wire (last small) === [("t", Nothing, 9)]
  length (engineAliasSend (traceEngine (last small))) === 0
  wire (large !! 2) === [("t", Just 1, 12)]
  wire (large !! 3) === [("t", Nothing, 11)]
  traceOutputs (last tooLarge) === [Complete (RequestId 5) (LocalFailure PacketTooLarge)]
  where
    limits :: Word32 -> ConnAckProperties
    limits n = def {ConnAck.propTopicAliasMaximum = TopicAliasMaximum 5, ConnAck.propMaximumPacketSize = PacketSize n}

    publishing :: Word -> ByteString.ByteString -> Input
    publishing r payload = Command (CmdPublish (RequestId (fromIntegral r)) (outbound AtLeastOnce) {messagePayload = Payload payload})

    wire :: Trace -> [(Topic, Maybe Word16, Int)]
    wire t =
      [ (nameOf (messageTopic (publishMessage p)), alias (publishMessage p), either (const 0) ByteString.length (encodePacket MQTT50 (PublishPacket p)))
      | PublishPacket p <- sent (traceOutputs t)
      ]

-- | With the server's Maximum Packet Size within eight bytes of a PUBLISH,
-- each of two publishes on a topic takes the alias form exactly when that
-- form encodes to no more than the limit, and is refused when the PUBLISH
-- with its full topic is too large.
prop_aliasSizeBoundary :: Property
prop_aliasSizeBoundary = withTests 1000 $ property do
  spec "MQTT-3.2.2-15"
  payload <- forAll (Gen.bytes (Range.linear 0 200))
  -- The smallest PUBLISH here is 8 bytes, and a limit of 0 is no limit.
  offset <- forAll (Gen.int (Range.constant (-7) 8))
  let m = (outbound AtLeastOnce) {messagePayload = Payload payload}
      sizeOf topic = either (const 0) ByteString.length (encodePacket MQTT50 (PublishPacket (Publish False (Just (PacketId 1)) (named m) {messageTopic = topic})))
      limit = sizeOf (Named "t") + offset
      fitting topic = sizeOf topic <= limit
      defining = NamedWithAlias "t" (TopicAlias 1)
      expected
        | not (fitting (Named "t")) = []
        | not (fitting defining) = [Named "t", Named "t"]
        | fitting (AliasOnly (TopicAlias 1)) = [defining, AliasOnly (TopicAlias 1)]
        | otherwise = [defining, Named "t"]
      traces = run MQTT50 (opening (connectFor MQTT50) (accepting MQTT50 False (limits limit)) ++ at 0 [Command (CmdPublish (RequestId r) m) | r <- [5, 6]])
  cover 10 "refused" (null expected)
  cover 10 "no room for an alias" (take 1 expected == [Named "t"])
  cover 5 "alias fits within the margin" (take 1 expected == [defining] && offset < 5)
  cover 10 "alias fits beyond the margin" (offset >= 5)
  annotate (renderTraces traces)
  [messageTopic (publishMessage p) | t <- traces, PublishPacket p <- sent (traceOutputs t)] === expected
  where
    limits :: Int -> ConnAckProperties
    limits n = def {ConnAck.propTopicAliasMaximum = TopicAliasMaximum 1, ConnAck.propMaximumPacketSize = PacketSize (fromIntegral n)}

-- | Publishes waiting for the quota go out in request order as it is
-- replenished; QoS 0 is not held back by them.
prop_waitingOrder :: Property
prop_waitingOrder = property do
  spec "MQTT-4.6.0-1"
  let traces =
        run
          MQTT50
          ( opening (connectFor MQTT50) (accepting MQTT50 False def {ConnAck.propReceiveMaximum = ReceiveMaximum 1})
              ++ at
                0
                [ publishing 5 AtLeastOnce 1,
                  publishing 6 AtLeastOnce 2,
                  publishing 7 AtLeastOnce 3,
                  publishing 8 AtMostOnce 4,
                  Received (PubAckPacket (ackOf 1 0x00)),
                  Received (PubAckPacket (ackOf 1 0x00))
                ]
          )
  annotate (renderTraces traces)
  map sizes (drop 2 traces) === [[1], [], [], [4], [2], [3]]
  where
    publishing :: Word -> QoS -> Int -> Input
    publishing r qos n = Command (CmdPublish (RequestId (fromIntegral r)) (outbound qos) {messagePayload = Payload (ByteString.replicate n 0x78)})

    sizes :: Trace -> [Int]
    sizes t = [ByteString.length (getPayload (messagePayload (publishMessage p))) | PublishPacket p <- sent (traceOutputs t)]

-- | With Receive Maximum 1 and a QoS 2 flow in progress, PUBREC 0x00 sends
-- PUBREL at once although the quota is 0, and releases nothing; PUBCOMP
-- releases the unit and the waiting publish goes out.
prop_quotaPubcomp :: Property
prop_quotaPubcomp = property do
  spec "MQTT-4.9.0-3, v5 §4.9"
  let traces =
        run
          MQTT50
          ( opening (connectFor MQTT50) (accepting MQTT50 False def {ConnAck.propReceiveMaximum = ReceiveMaximum 1})
              ++ at
                0
                [ Command (CmdPublish (RequestId 5) (outbound ExactlyOnce)),
                  Command (CmdPublish (RequestId 6) (outbound AtLeastOnce)),
                  Received (PubRecPacket (ackOf 1 0x00)),
                  Received (PubCompPacket (ackOf 1 0x00))
                ]
          )
  annotate (renderTraces traces)
  traceOutputs (traces !! 3) === []
  sent (traceOutputs (traces !! 4)) === [PubRelPacket (ackOf 1 0x00)]
  sent (traceOutputs (traces !! 5)) === [PublishPacket (Publish False (Just (PacketId 1)) (named (outbound AtLeastOnce)))]

-- | PUBCOMP with a reason of 0x80 or more still acknowledges the publish: the
-- server took the message when it answered with PUBREC, and 0x92 says only
-- that it no longer knows the identifier.
prop_pubcompErrorAcknowledged :: Property
prop_pubcompErrorAcknowledged = property do
  spec "v5 §3.7.2.1"
  let traces =
        run
          MQTT50
          ( opening (connectFor MQTT50) (accepting MQTT50 False def)
              ++ at
                0
                [ Command (CmdPublish (RequestId 5) (outbound ExactlyOnce)),
                  Received (PubRecPacket (ackOf 1 0x00)),
                  Received (PubCompPacket (ackOf 1 0x92))
                ]
          )
  annotate (renderTraces traces)
  traceOutputs (last traces) === [Complete (RequestId 5) (PublishAcknowledged (ReasonCode 0x92))]

-- | The topic name that stands for an absent topic in an alias.
emptyName :: Topic
emptyName = Topic (TopicLevel "" :| [])

-- | A plain filter from text that is known to be valid.
filt :: Text -> TopicFilter
filt = either (error . show) id . mkTopicFilter
