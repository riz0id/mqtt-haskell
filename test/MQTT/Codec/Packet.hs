{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Codec.Packet". The generator is checked first,
-- then the round trip, then everything that assumes it.
module MQTT.Codec.Packet
  ( tests,
    -- * Properties
    prop_generatorEncodes,
    prop_roundTrip,
    prop_prefixNeedsMore,
    prop_encodedLengthAgrees,
    prop_trustAgrees,
    prop_trustSkipsPayload,
    prop_lengthIsLazy,
    prop_frameSizeAgrees,
    prop_framePieces,
    prop_decodeTotal,
    prop_reservedFlags,
    prop_subscribeOptionsByte,
    prop_shortBytesCopied,
    prop_shortBytesCopiedOnDecode,
  )
where

import Control.Exception (evaluate)
import Control.Monad (void)
import Data.Bits (shiftL, shiftR, (.&.), (.|.))
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.ByteString.Unsafe (unsafeUseAsCStringLen)
import Data.Default (def)
import Data.Either (fromRight)
import Data.List.NonEmpty (NonEmpty (..))
import Data.String (fromString)
import Data.Text (Text)
import Data.Word (Word8)
import Foreign.Marshal.Utils (fillBytes)
import Foreign.Ptr (plusPtr)
import Hedgehog (Gen, Property, PropertyT, annotate, cover, eval, evalEither,
                 evalIO, failure, forAll, property, withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Codec
import Network.MQTT.Codec.Primitive (copyLimit, decodeVarInt)
import Network.MQTT.Core (ClientId (..), ProtocolVersion (..), QoS (..),
                          qosToWord8)
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Publish (Publish (..), PublishTopic (..))
import Network.MQTT.Packet.Publish qualified as Publish
import Network.MQTT.Packet.Subscribe (Subscribe (..))
import Network.MQTT.Property (Authentication (..), KeepAlive (..))
import Network.MQTT.Subscription (RetainHandling, SubscribeOptions (..),
                                  Subscription (..), SubscriptionFilter (..))
import Test.Gen.Core (genBytes, genPacketId, genSmallBytes, genVersion)
import Test.Gen.Packet (Versioned (..), genPacket, genSubscribeOptions,
                        genVersioned, packetName)
import Test.Tree (example, hex, prop, spec, stages)
import Test.Vectors.Golden qualified as Golden
import Test.Vectors.Malformed qualified as Malformed
import Test.Vectors.Rejected qualified as Rejected

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  stages
    "Packet"
    [ prop "generatorEncodes" prop_generatorEncodes,
      prop "roundTrip" prop_roundTrip,
      testGroup
        "framing"
        [ prop "prefixNeedsMore" prop_prefixNeedsMore,
          prop "encodedLengthAgrees" prop_encodedLengthAgrees,
          example "lengthIsLazy" prop_lengthIsLazy,
          prop "trustAgrees" prop_trustAgrees,
          example "trustSkipsPayload" prop_trustSkipsPayload,
          prop "frameSizeAgrees" prop_frameSizeAgrees,
          prop "framePieces" prop_framePieces,
          prop "decodeTotal" prop_decodeTotal,
          prop "reservedFlags" prop_reservedFlags,
          prop "subscribeOptionsByte" prop_subscribeOptionsByte,
          prop "shortBytesCopied" prop_shortBytesCopied,
          prop "shortBytesCopiedOnDecode" prop_shortBytesCopiedOnDecode
        ],
      testGroup "vectors" [Golden.tests, Malformed.tests, Rejected.tests]
    ]

-- | The packet and its encoding.
encoded :: PropertyT IO (ProtocolVersion, Packet, ByteString)
encoded = do
  Versioned v p <- forAll genVersioned
  bs <- evalEither (encodePacket v p)
  annotate (hex bs)
  pure (v, p, bs)

--------------------------------------------------------------------------------

-- | Every generated packet encodes for its version, and every packet type
-- is generated under both versions.
prop_generatorEncodes :: Property
prop_generatorEncodes = withTests 1000 $ property do
  Versioned v p <- forAll genVersioned
  cover 30 "MQTT 3.1.1" (v == MQTT311)
  cover 30 "MQTT 5.0" (v == MQTT50)
  mapM_ (\name -> cover 2 (fromString name) (packetName p == name)) packetNames
  void (evalEither (encodePacket v p))
  where
    packetNames :: [String]
    packetNames =
      [ "CONNECT", "CONNACK", "PUBLISH", "PUBACK", "PUBREC", "PUBREL", "PUBCOMP", "SUBSCRIBE",
        "SUBACK", "UNSUBSCRIBE", "UNSUBACK", "PINGREQ", "PINGRESP", "DISCONNECT", "AUTH"
      ]

-- | Decoding the encoding gives the packet, and the bytes after it are left
-- as they were.
prop_roundTrip :: Property
prop_roundTrip = withTests 1000 $ property do
  (v, p, bs) <- encoded
  rest <- forAll genSmallBytes
  decodePacket v (bs <> rest) === Decoded p rest

-- | Every proper prefix of a packet asks for more bytes.
prop_prefixNeedsMore :: Property
prop_prefixNeedsMore = withTests 1000 $ property do
  (v, _, bs) <- encoded
  k <- forAll (Gen.int (Range.constant 0 (ByteString.length bs - 1)))
  decodePacket v (ByteString.take k bs) === NeedMore

prop_encodedLengthAgrees :: Property
prop_encodedLengthAgrees = withTests 1000 $ property do
  (v, p, bs) <- encoded
  encodedLength v p === Right (ByteString.length bs)

-- | Trusting the payload changes nothing for a packet that encodes.
prop_trustAgrees :: Property
prop_trustAgrees = withTests 1000 $ property do
  (v, p, bs) <- encoded
  (encodingToByteString <$> encodeFrameWith TrustPayload v p) === Right bs

-- | Measuring a packet does not build its bytes, so a lazy value that only the
-- bytes read is not evaluated.
prop_lengthIsLazy :: Property
prop_lengthIsLazy = property do
  encodedLength MQTT50 (PublishPacket (Publish False Nothing (Message (Named "t") (Payload ByteString.empty) AtMostOnce undefined def))) === Right 6

-- | A payload marked as UTF-8 that is not UTF-8, in a PUBLISH or in a
-- CONNECT's Will, is refused when it is checked, and encodes when it is
-- trusted.
prop_trustSkipsPayload :: Property
prop_trustSkipsPayload = property do
  map (refusal . encodedLengthWith CheckPayload MQTT50) packets === [Just (PayloadNotUtf8 "Payload"), Just (PayloadNotUtf8 "Will Payload")]
  map (refusal . encodedLengthWith TrustPayload MQTT50) packets === [Nothing, Nothing]
  where
    packets :: [Packet]
    packets =
      [ PublishPacket (Publish False Nothing (invalid (Named "t") def {Publish.propPayloadFormatIndicator = True})),
        ConnectPacket (Connect MQTT50 True KeepAliveDisabled (ClientId "c") (Just (invalid "w" def {Connect.propPayloadFormatIndicator = True})) Nothing Nothing def)
      ]

    invalid :: topic -> p -> Message topic p
    invalid topic = Message topic (Payload (ByteString.pack [0xFF])) AtMostOnce False

    refusal :: Either EncodeError Int -> Maybe EncodeError
    refusal = either Just (const Nothing)

-- | 'frameSize' reads the whole packet's length from its fixed header, and
-- gives nothing while the header is incomplete.
prop_frameSizeAgrees :: Property
prop_frameSizeAgrees = withTests 1000 $ property do
  (_, _, bs) <- encoded
  rest <- forAll genSmallBytes
  frameSize (bs <> rest) === Just (ByteString.length bs)
  frameSize (ByteString.take 1 bs) === Nothing

-- | The pieces are the fixed header byte, the Remaining Length, then a body
-- of that length (v5 §2.1.1, §2.1.4).
prop_framePieces :: Property
prop_framePieces = withTests 1000 $ property do
  (v, p, bs) <- encoded
  frame <- evalEither (encodeFrame v p)
  encodingLength frame === ByteString.length bs
  encodingToByteString frame === bs
  case ByteString.uncons bs of
    Just (_, rest) | Decoded n body <- decodeVarInt rest -> n === ByteString.length body
    _ -> annotate "no Remaining Length after the header" >> failure

-- | The decoder gives an answer, never an exception, for any bytes: random
-- ones, and valid packets with one byte changed.
prop_decodeTotal :: Property
prop_decodeTotal = withTests 1000 $ property do
  v <- forAll genVersion
  bs <- forAll (Gen.choice [genBytes (Range.linear 0 64), mutated v])
  let result = decodePacket v bs
  cover 5 "decoded" (isDecoded result)
  cover 5 "failed" (isFailed result)
  _ <- eval (length (show result))
  pure ()
  where
    mutated :: ProtocolVersion -> Gen ByteString
    mutated v = do
      p <- fromRight ByteString.empty . encodePacket v <$> genPacket v
      k <- Gen.int (Range.constant 0 (ByteString.length p))
      b <- Gen.word8 (Range.constant 0 maxBound)
      pure (ByteString.take k p <> ByteString.cons b (ByteString.drop (k + 1) p))

    isDecoded, isFailed :: DecodeResult -> Bool
    isDecoded Decoded {} = True
    isDecoded _          = False
    isFailed DecodeFailed {} = True
    isFailed _               = False

-- | The fixed header flags of each packet type are as v3 Table 2.2 and v5
-- Table 2-2 give them, and type 15 is reserved in 3.1.1. Anything else is
-- Malformed before the body is read.
prop_reservedFlags :: Property
prop_reservedFlags = withTests 1000 $ property do
  spec "MQTT-2.2.2-2, MQTT-3.3.1-4, MQTT-3.6.1-1, MQTT-3.8.1-1, MQTT-3.10.1-1"
  v <- forAll genVersion
  t <- forAll (Gen.word8 (Range.constant 0 15))
  f <- forAll (Gen.choice [Gen.element [0x00, 0x02], Gen.word8 (Range.constant 0 15)])
  let valid = flagsValid v t f
  cover 10 "valid" valid
  cover 10 "invalid" (not valid)
  headerError (decodePacket v (ByteString.pack [t `shiftL` 4 .|. f, 0x00])) === not valid
  where
    flagsValid :: ProtocolVersion -> Word8 -> Word8 -> Bool
    flagsValid v t f = case t of
      0                 -> False
      3                 -> (f `shiftR` 1) .&. 0x03 /= 0x03
      6                 -> f == 0x02
      8                 -> f == 0x02
      10                -> f == 0x02
      15 | v == MQTT311 -> False
      _                 -> f == 0x00

    headerError :: DecodeResult -> Bool
    headerError (DecodeFailed (MalformedPacket detail)) = detail `elem` headerDetails
    headerError _ = False

    headerDetails :: [Text]
    headerDetails =
      ["reserved packet type 0", "PUBLISH with QoS 3", "invalid fixed header flags", "reserved packet type 15"]

-- | The subscription options byte: Maximum QoS in bits 0-1, No Local in bit
-- 2, Retain As Published in bit 3, Retain Handling in bits 4-5 (v5
-- §3.8.3.1); 3.1.1 has only the QoS (v3 §3.8.3).
prop_subscribeOptionsByte :: Property
prop_subscribeOptionsByte = withTests 1000 $ property do
  v <- forAll genVersion
  o <- forAll (genSubscribeOptions v)
  i <- forAll genPacketId
  let sub = Subscription (PlainFilter "a") o
  bs <- evalEither (encodePacket v (SubscribePacket (Subscribe i def (sub :| []))))
  ByteString.last bs === optionsByte o
  decodePacket v bs === Decoded (SubscribePacket (Subscribe i def (sub :| []))) mempty
  where
    optionsByte :: SubscribeOptions -> Word8
    optionsByte o =
      qosToWord8 (subOptMaxQoS o)
        .|. bit 2 (subOptNoLocal o)
        .|. bit 3 (subOptRetainAsPublished o)
        .|. (retainBits (subOptRetainHandling o) `shiftL` 4)

    bit :: Int -> Bool -> Word8
    bit n b = if b then 1 `shiftL` n else 0

    retainBits :: RetainHandling -> Word8
    retainBits = fromIntegral . fromEnum

-- | Binary values shorter than 'copyLimit' are decoded as copies, so that
-- keeping one does not keep the buffer it was read from. Longer ones stay
-- slices of the buffer.
prop_shortBytesCopied :: Property
prop_shortBytesCopied = property do
  size <- forAll (Gen.element [1, 100, copyLimit - 1, copyLimit, copyLimit + 1, 20000])
  cover 30 "copied" (size < copyLimit)
  cover 30 "sliced" (size >= copyLimit)
  buffers <- traverse (evalEither . encodePacket MQTT50) (binaryPackets (ByteString.replicate size 0x61))
  shared <- evalIO (concat <$> traverse fields buffers)
  shared === replicate 5 (size >= copyLimit)
  where
    -- Whether each binary value of the packet in the buffer lies in the buffer.
    fields :: ByteString -> IO [Bool]
    fields buffer =
      traverse (within buffer) case decodePacket MQTT50 buffer of
        Decoded packet _ -> binaryFields packet
        _                -> []

    within :: ByteString -> ByteString -> IO Bool
    within buffer bytes =
      unsafeUseAsCStringLen buffer \(start, size) ->
        unsafeUseAsCStringLen bytes \(at, _) ->
          pure (start <= at && at < start `plusPtr` size)

-- | The copies are made when the packet is decoded, not when a value is first
-- read: they hold their bytes after the buffer is overwritten.
prop_shortBytesCopiedOnDecode :: Property
prop_shortBytesCopiedOnDecode = property do
  size <- forAll (Gen.element [1, 100, copyLimit - 1])
  let bytes :: ByteString
      bytes = ByteString.replicate size 0x61
  buffers <- traverse (evalEither . encodePacket MQTT50) (binaryPackets bytes)
  kept <- evalIO (concat <$> traverse fields buffers)
  kept === replicate 5 bytes
  where
    fields :: ByteString -> IO [ByteString]
    fields buffer =
      case decodePacket MQTT50 buffer of
        Decoded packet _ -> do
          _ <- evaluate packet
          unsafeUseAsCStringLen buffer \(start, size) -> fillBytes start 0x62 size
          pure (binaryFields packet)
        _ -> pure []

-- | A PUBLISH and a CONNECT that carry these bytes in every binary value they
-- have, five in all.
binaryPackets :: ByteString -> [Packet]
binaryPackets bytes =
  [ PublishPacket (Publish False Nothing (Message (Named "t") (Payload bytes) AtMostOnce False def {Publish.propCorrelationData = Just bytes})),
    ConnectPacket
      ( Connect MQTT50 True KeepAliveDisabled (ClientId "c") (Just (Message "w" (Payload bytes) AtMostOnce False def)) (Just "u") (Just bytes) $
          def {Connect.propAuthentication = Authentication {propAuthenticationData = bytes, propAuthenticationMethod = "m"}}
      )
  ]

-- | The binary values of a PUBLISH or a CONNECT.
binaryFields :: Packet -> [ByteString]
binaryFields (PublishPacket p) = getPayload (messagePayload (publishMessage p)) : foldMap pure (Publish.propCorrelationData (messageProperties (publishMessage p)))
binaryFields (ConnectPacket c) =
  foldMap (pure . getPayload . messagePayload) (connectWill c)
    <> foldMap pure (connectPassword c)
    <> [propAuthenticationData (Connect.propAuthentication (connectProperties c))]
binaryFields _ = []
