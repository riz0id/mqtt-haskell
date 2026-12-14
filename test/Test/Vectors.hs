-- | Hand-derived byte vectors. They catch errors that encoder and decoder
-- share, which a round trip cannot see. Each row is one leaf: its prose
-- description becomes an identifier, and the spec clauses it cites become
-- footnotes.
module Test.Vectors
  ( -- * Rows
    golden,
    goldenEncode,
    goldenDecode,
    failsWith,
    failsAs,
    rejects,
    named,
    rawTopicName,
    rawFilter,
    accepts,
    check,
    eq,
    -- * Naming
    vectorName,
    -- * Builders
    bytes,
    str,
    pid,
    msg,
    msgWith,
    plain,
    sub,
  )
where

import Control.Monad (void)
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
import Data.Char (isAlphaNum, isUpper, ord, toLower, toUpper)
import Data.Default (Default, def)
import Data.List (isPrefixOf)
import Data.List.NonEmpty qualified as NonEmpty
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word8)
import Hedgehog (PropertyT, annotate, property, (===))
import Test.Tasty (TestTree)

import Network.MQTT.Codec (DecodeError, EncodeError, Parsed (..),
                           decodeErrorReason, decodePacket, encodePacket)
import Network.MQTT.Core (PacketId (..), ProtocolVersion, QoS)
import Network.MQTT.Message (Message (..), Payload (..))
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Publish (PublishTopic (..))
import Network.MQTT.ReasonCode (ReasonCode)
import Network.MQTT.Subscription (RetainHandling (..), SubscribeOptions (..),
                                  Subscription (..), SubscriptionFilter (..))
import Network.MQTT.Topic (FilterLevel (..), Topic (..), TopicFilter (..),
                           TopicLevel (..))
import Test.Tree (example, hex, spec)

--------------------------------------------------------------------------------

-- | Encode gives the bytes and decode gives the packet back.
golden :: String -> ProtocolVersion -> [Word8] -> Packet -> [TestTree]
golden name v bs p =
  [ check name do
      annotate (hex (bytes bs))
      encodePacket v p === Right (bytes bs)
      decodePacket v (bytes bs) === Decoded p mempty
  ]

-- | Encode only: the packet is not one the decoder reads back unchanged.
goldenEncode :: String -> ProtocolVersion -> [Word8] -> Packet -> [TestTree]
goldenEncode name v bs p =
  [ check name do
      annotate (hex (bytes bs))
      encodePacket v p === Right (bytes bs)
  ]

-- | Decode only: the bytes are a short form the encoder never writes.
goldenDecode :: String -> ProtocolVersion -> [Word8] -> Packet -> TestTree
goldenDecode name v bs p = check name do
  annotate (hex (bytes bs))
  decodePacket v (bytes bs) === Decoded p mempty

-- | The decoder refuses the bytes with an error of this Reason Code.
failsWith :: String -> ProtocolVersion -> ReasonCode -> [Word8] -> TestTree
failsWith name v reason bs = check name do
  annotate (hex (bytes bs))
  reasonOf (decodePacket v (bytes bs)) === Just reason
  where
    reasonOf :: Parsed a -> Maybe ReasonCode
    reasonOf (DecodeFailed e) = Just (decodeErrorReason e)
    reasonOf _                = Nothing

-- | The decoder refuses the bytes with this error.
failsAs :: String -> ProtocolVersion -> DecodeError -> [Word8] -> TestTree
failsAs name v err bs = check name do
  annotate (hex (bytes bs))
  decodePacket v (bytes bs) === DecodeFailed err

-- | The encoder refuses the packet with this error.
rejects :: String -> ProtocolVersion -> Packet -> EncodeError -> TestTree
rejects name v p e = check name (void (encodePacket v p) === Left e)

-- | The encoder accepts the packet.
accepts :: String -> ProtocolVersion -> Packet -> TestTree
accepts name v p = check name (void (encodePacket v p) === Right ())

-- | A row that holds when the two values are equal.
eq :: (Eq a, Show a) => String -> a -> a -> TestTree
eq name a b = check name (a === b)

-- | A one-off row named by its description.
check :: String -> PropertyT IO () -> TestTree
check name body = example (vectorName name) (property (mapM_ spec (clauses name) >> body))

--------------------------------------------------------------------------------

-- | An identifier for a row's description: spec clauses in brackets are
-- dropped, protocol versions are shortened (@v3.1.1@ and @(3.1.1)@ become
-- @v311@), wildcards are spelled out, and the words are joined in lower camel
-- case.
--
-- >>> vectorName "CONNECT Will QoS 3 [MQTT-3.1.2-14] (5.0)"
-- "connectWillQoS3V50"
vectorName :: String -> String
vectorName = camel . words . map space . versions . dropClauses
  where
    space :: Char -> Char
    space c = if isAlphaNum c then c else ' '

    camel :: [String] -> String
    camel []       = "vector"
    camel (w : ws) = lower w <> concatMap upper ws

    lower :: String -> String
    lower w = case word w of
      c : cs -> toLower c : cs
      []     -> []

    upper :: String -> String
    upper w = case word w of
      c : cs -> toUpper c : cs
      []     -> []

    -- A word in capitals, such as a packet name, is written as a word.
    word :: String -> String
    word w@(c : cs)
      | not (null cs) && all isUpper w = c : map toLower cs
    word w = w

-- | Versions and wildcards as words.
versions :: String -> String
versions [] = []
versions s
  | Just (from, to) <- lookupPrefix = to <> versions (drop (length from) s)
  where
    lookupPrefix :: Maybe (String, String)
    lookupPrefix = case filter ((`isPrefixOf` s) . fst) spellings of
      spelling : _ -> Just spelling
      []           -> Nothing

    spellings :: [(String, String)]
    spellings =
      [ ("v3.1.1", "v311"),
        ("(3.1.1)", " v311 "),
        ("3.1.1", "v311"),
        ("(5.0)", " v50 "),
        ("5.0", "v50"),
        ("+", " plus "),
        ("#", " hash ")
      ]
versions (c : cs) = c : versions cs

dropClauses :: String -> String
dropClauses []         = []
dropClauses ('[' : cs) = dropClauses (drop 1 (dropWhile (/= ']') cs))
dropClauses (c : cs)   = c : dropClauses cs

-- | The spec clauses a description cites in brackets.
clauses :: String -> [String]
clauses [] = []
clauses ('[' : cs) = takeWhile (/= ']') cs : clauses (drop 1 (dropWhile (/= ']') cs))
clauses (_ : cs) = clauses cs

--------------------------------------------------------------------------------

bytes :: [Word8] -> ByteString
bytes = ByteString.pack

-- | ASCII bytes of a string.
str :: String -> [Word8]
str = map (fromIntegral . ord)

pid :: Int -> PacketId
pid = PacketId . fromIntegral

-- | A message with the default properties.
msg :: Default p => Text -> ByteString -> QoS -> Bool -> Message Topic p
msg t p q r = msgWith t p q r def

-- | A message whose topic goes on the wire as a plain topic name.
named :: Message Topic p -> Message PublishTopic p
named m = m {messageTopic = Named (messageTopic m)}

msgWith :: Text -> ByteString -> QoS -> Bool -> p -> Message Topic p
msgWith t p = Message (rawTopicName t) (Payload p)

-- | A topic name built without validation, so that invalid ones reach the encoder.
rawTopicName :: Text -> Topic
rawTopicName t = Topic (NonEmpty.fromList (TopicLevel <$> Text.splitOn (Text.singleton '/') t))

-- | A topic filter built without validation, so that invalid ones reach the encoder.
rawFilter :: Text -> TopicFilter
rawFilter t = TopicFilter { filterLevels = level <$> body, filterMultiLevel = hash }
  where
    hash :: Bool
    hash = t == Text.singleton '#' || Text.isSuffixOf (Text.pack "/#") t

    body :: [Text]
    body
      | t == Text.singleton '#' = []
      | hash = Text.splitOn (Text.singleton '/') (Text.dropEnd 2 t)
      | otherwise = Text.splitOn (Text.singleton '/') t

    level :: Text -> FilterLevel
    level l
      | l == Text.singleton '+' = AnyLevel
      | otherwise = Literal (TopicLevel l)

plain :: Text -> SubscriptionFilter
plain = PlainFilter . rawFilter

-- | A subscription with only a maximum QoS.
sub :: SubscriptionFilter -> QoS -> Subscription
sub f q = Subscription f (SubscribeOptions q False False SendRetainedOnSubscribe)
