{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Engine.Close": how a connection ends on an
-- error, on the server's DISCONNECT and on ours.
module MQTT.Engine.Close
  ( tests,
    -- * Properties
    prop_errorClose,
    prop_serverDisconnect,
    prop_userDisconnect,
    prop_problemInfoOff,
  )
where

import Control.DeepSeq (NFData)
import Control.Monad (forM_)
import Data.ByteString qualified as ByteString
import Data.Data (Data)
import Data.Default (def)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Word (Word8)
import GHC.Generics (Generic)
import Hedgehog (Gen, Property, annotate, cover, failure, forAll, property,
                 withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Language.Haskell.TH.Syntax (Lift)
import Test.Tasty (TestTree, testGroup)

import Network.MQTT.Codec (DecodeError (..), EncodeError (..),
                           decodeErrorReason, encodePacket)
import Network.MQTT.Core (ProtocolVersion (..), QoS (..))
import Network.MQTT.Diagnostics (ProtocolError (..))
import Network.MQTT.Engine (ConnState (..), Engine (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..), Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (AckProperties (..), SomeAck (..))
import Network.MQTT.Packet.Auth (Auth (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Connect qualified as Connect
import Network.MQTT.Packet.Disconnect (Disconnect (..))
import Network.MQTT.Packet.Disconnect qualified as Disconnect
import Network.MQTT.Property (PacketSize (..), ReasonString (..),
                              SessionExpiryInterval (..), packetSizeToWord32)
import Network.MQTT.ReasonCode (ReasonCode (..))
import Network.MQTT.Subscription (RetainHandling (..), SubscribeOptions (..),
                                  Subscription (..), SubscriptionFilter (..))
import Test.Engine (Trace (..), accepting, ackOf, at, closeCode, closed,
                    completed, connectFor, disconnectsThenCloses, finalEngine,
                    fresh, opening, refuses, renderTraces, run, runFrom,
                    sendsNothing, sent)
import Test.Gen.Core (enumerated, genSmallText, genVersion)
import Test.Gen.Engine (genDecodeError, genHandshake, unlimited, withMethod)
import Test.Gen.Packet (genConnect)
import Test.Gen.Property (genDisconnectProperties, genReasonCode)
import Test.Tree (example, prop, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Close"
    [ prop "errorClose" prop_errorClose,
      prop "serverDisconnect" prop_serverDisconnect,
      prop "userDisconnect" prop_userDisconnect,
      example "problemInfoOff" prop_problemInfoOff
    ]

--------------------------------------------------------------------------------

-- | What ends the connection.
data Trigger
  = Transport
  | Encode
  | BadBytes DecodeError
  | TooLarge
  | Illegal Packet
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | A connection that is opening or open, at either version, ends on a
-- transport failure, a packet the runtime cannot encode, a Malformed Packet
-- of each class, a packet above our Maximum Packet Size, or a packet the
-- server may not send. Only an open 5.0
-- connection sends DISCONNECT with the reason code first; nothing is sent
-- before CONNACK, on 3.1.1, or with no transport.
prop_errorClose :: Property
prop_errorClose = withTests 1000 $ property do
  spec "MQTT-4.13.1-1, v5 §4.13.1, v3 §4.8, v5 §3.1.2.11.4"
  version <- forAll genVersion
  (connect, connAck) <- forAll (genHandshake version)
  open <- forAll Gen.bool
  trigger <- forAll (genTrigger version open)
  let start = finalEngine (fresh version) (run version (take (if open then 2 else 1) (opening connect connAck)))
      traces = runFrom start (at 0 [input trigger])
  cover 20 "open" open
  cover 20 "opening" (not open)
  cover 15 "MQTT 5.0 open" (open && version == MQTT50)
  cover 5 "transport" (trigger == Transport)
  cover 5 "oversized" (trigger == TooLarge)
  cover 10 "malformed" (isMalformed trigger)
  cover 10 "illegal packet" (isIllegal trigger)
  annotate (renderTraces traces)
  case traces of
    [t] -> do
      let outputs = traceOutputs t
      case code trigger of
        Nothing -> sendsNothing outputs
        Just rc
          | open && version == MQTT50 -> disconnectsThenCloses rc outputs
          | otherwise -> do
              sendsNothing outputs
              map closeCode (closed outputs) === [Just rc]
      forM_ (cause trigger) \reason -> closed outputs === [reason]
      completed outputs === [(RequestId 0, LocalFailure NotConnected) | not open]
      engineConnState (traceEngine t) === Idle
    _ -> failure
  where
    genTrigger :: ProtocolVersion -> Bool -> Gen Trigger
    genTrigger version open =
      Gen.choice
        [ pure Transport,
          pure Encode,
          BadBytes <$> genDecodeError,
          pure TooLarge,
          Illegal <$> Gen.choice ([pure PingReqPacket, ConnectPacket <$> genConnect version] ++ [pure (ConnAckPacket (accepting version False def)) | open])
        ]

    input :: Trigger -> Input
    input Transport        = TransportFailed (userError "gone")
    input Encode           = EncodeFailed DupWithQoS0
    input (BadBytes err)   = Malformed err
    input TooLarge         = Oversized
    input (Illegal packet) = Received packet

    -- v5 Table 2-6.
    code :: Trigger -> Maybe ReasonCode
    code Transport      = Nothing
    code Encode         = Nothing
    code (BadBytes err) = Just (decodeErrorReason err)
    code TooLarge       = Just (ReasonCode 0x95)
    code (Illegal _)    = Just (ReasonCode 0x82)

    -- The close carries the failure, the decoder's error, or the rule an
    -- oversized packet breaks.
    cause :: Trigger -> Maybe CloseReason
    cause Transport = Just (ClosedTransport (userError "gone"))
    cause Encode = Just (ClosedEncodeFailed DupWithQoS0)
    cause (BadBytes (MalformedPacket detail)) = Just (ClosedMalformedPacket detail)
    cause (BadBytes (ProtocolViolation err)) = Just (ClosedProtocolError err)
    cause TooLarge = Just (ClosedProtocolError InboundPacketTooLarge)
    cause (Illegal _) = Nothing

    isMalformed, isIllegal :: Trigger -> Bool
    isMalformed (BadBytes _) = True
    isMalformed _            = False
    isIllegal (Illegal _) = True
    isIllegal _           = False

-- | A request the server's DISCONNECT interrupts.
data Pending
  = NoRequest
  | Subscribing
  | Reauthenticating
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | On an open 5.0 connection the server's DISCONNECT, whatever its reason
-- and properties, closes with it, sends nothing back, and fails the
-- requests it cut short. Before CONNACK it is a packet the server may not
-- send yet: a Protocol Error, with nothing sent.
prop_serverDisconnect :: Property
prop_serverDisconnect = withTests 1000 $ property do
  spec "MQTT-3.14.4-1, MQTT-3.2.0-1, v5 §4.11, v5 §4.12.1"
  open <- forAll Gen.bool
  pending <- forAll (if open then enumerated else pure NoRequest)
  (connect, connAck) <- forAll (needs pending . unlimited <$> genHandshake MQTT50)
  disconnect <- forAll (Disconnect <$> Gen.frequency [(1, ReasonCode <$> Gen.element [0x00, 0x8E, 0x9C, 0x9D]), (2, genReasonCode)] <*> genDisconnectProperties)
  let start = finalEngine (fresh MQTT50) (run MQTT50 (take (if open then 2 else 1) (opening connect connAck) ++ at 0 (request pending)))
      traces = runFrom start (at 0 [Received (DisconnectPacket disconnect)])
  cover 30 "open" open
  cover 10 "a SUBSCRIBE awaits its SUBACK" (pending == Subscribing)
  cover 5 "a re-authentication runs" (pending == Reauthenticating)
  cover 5 "redirection" (disconnectReason disconnect `elem` [ReasonCode 0x9C, ReasonCode 0x9D])
  annotate (renderTraces traces)
  case traces of
    [t] -> do
      let outputs = traceOutputs t
      sendsNothing outputs
      if open
        then traceOutputs t === [Complete (RequestId 7) (LocalFailure NotConnected) | pending /= NoRequest] ++ [Close (ClosedByServer disconnect)]
        else do
          completed outputs === [(RequestId 0, LocalFailure NotConnected)]
          map closeCode (closed outputs) === [Just (ReasonCode 0x82)]
      engineConnState (traceEngine t) === Idle
    _ -> failure
  where
    needs :: Pending -> (Connect, ConnAck) -> (Connect, ConnAck)
    needs Reauthenticating = withMethod "M"
    needs _                = id

    request :: Pending -> [Input]
    request NoRequest = []
    request Subscribing =
      [Command (CmdSubscribe (RequestId 7) (Subscription (PlainFilter "a") (SubscribeOptions AtMostOnce False False SendRetainedOnSubscribe) :| []) def)]
    request Reauthenticating = [Command (CmdReauthenticate (RequestId 7) (Auth (ReasonCode 0x19) def))]

-- | Our DISCONNECT: refused, nothing sent and the connection still open, when
-- its reason code is one only a server sends, when it sets a non-zero
-- Session Expiry Interval after a CONNECT with 0, or when it is larger than
-- the server's Maximum Packet Size; otherwise sent, and the connection
-- closes. Before CONNACK the connection closes with nothing sent, and with
-- none there is nothing to do.
prop_userDisconnect :: Property
prop_userDisconnect = withTests 1000 $ property do
  spec "MQTT-3.14.2-1, MQTT-3.2.2-15, v5 §3.14.2.2.2, v5 Table 3-10"
  version <- forAll genVersion
  phase <- forAll (Gen.frequency [(1, pure Idle), (1, pure Connecting), (4, pure Connected)])
  (connect, connAck) <- forAll (expiring <$> Gen.bool <*> genHandshake version)
  limit <- forAll (if version == MQTT50 then Gen.choice [pure PacketSizeUnspecified, PacketSize <$> Gen.word32 (Range.linear 2 40)] else pure PacketSizeUnspecified)
  disconnect <- forAll (genDisconnect version)
  let limited = connAck {connAckProperties = (connAckProperties connAck) {ConnAck.propMaximumPacketSize = limit}}
      start = finalEngine (fresh version) (run version (take (fromEnum phase) (opening connect limited)))
      traces = runFrom start (at 0 [Command (CmdDisconnect (RequestId 9) disconnect)])
      size = either (const 0) ByteString.length (encodePacket version (DisconnectPacket disconnect))
      refusals =
        [InvalidDisconnectReason (disconnectReason disconnect) | version == MQTT50, getReasonCode (disconnectReason disconnect) `notElem` clientReasons]
          ++ [ SessionExpiryNotAllowed
             | version == MQTT50,
               Connect.propSessionExpiryInterval (connectProperties connect) == SessionEndsOnClose,
               any (> SessionEndsOnClose) (Disconnect.propSessionExpiryInterval (disconnectProperties disconnect))
             ]
          ++ [PacketTooLarge | Just n <- [packetSizeToWord32 limit], fromIntegral size > n]
  cover 5 "idle" (phase == Idle)
  cover 5 "opening" (phase == Connecting)
  cover 10 "sent" (phase == Connected && null refusals)
  cover 2 "a server's reason code" (phase == Connected && any isReasonRefusal refusals)
  cover 2 "Session Expiry Interval after 0" (phase == Connected && SessionExpiryNotAllowed `elem` refusals)
  cover 2 "too large" (phase == Connected && PacketTooLarge `elem` refusals)
  annotate (renderTraces traces)
  case traces of
    [t] -> case phase of
      Idle -> traceOutputs t === [Complete (RequestId 9) DisconnectDone]
      Connecting -> do
        traceOutputs t === [Complete (RequestId 9) DisconnectDone, Complete (RequestId 0) (LocalFailure NotConnected), Close ClosedByUser]
        engineConnState (traceEngine t) === Idle
      Connected
        | null refusals -> do
            traceOutputs t === [Send (DisconnectPacket disconnect), Complete (RequestId 9) DisconnectDone, Close ClosedByUser]
            engineConnState (traceEngine t) === Idle
        | otherwise -> refuses (`elem` refusals) (RequestId 9) t
    _ -> failure
  where
    -- The codes v5 Table 3-10 gives a client, and 0x9B, which v5 §3.3.4 has
    -- a client send for a PUBLISH above its Maximum QoS.
    clientReasons :: [Word8]
    clientReasons = [0x00, 0x04, 0x80, 0x81, 0x82, 0x83, 0x90, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9B]

    genDisconnect :: ProtocolVersion -> Gen Disconnect
    genDisconnect MQTT311 = pure (Disconnect (ReasonCode 0x00) def)
    genDisconnect MQTT50 =
      (Disconnect . ReasonCode <$> Gen.frequency [(3, Gen.element clientReasons), (1, Gen.word8 (Range.constant 0 maxBound))])
        <*> ( (\interval reason -> def {Disconnect.propSessionExpiryInterval = interval, Disconnect.propReasonString = ReasonString reason})
                <$> Gen.maybe (Gen.element [SessionEndsOnClose, SessionExpiryInterval 600])
                <*> Gen.maybe genSmallText
            )

    -- Half the 5.0 CONNECTs end their session with the connection.
    expiring :: Bool -> (Connect, ConnAck) -> (Connect, ConnAck)
    expiring True (connect, connAck)
      | connectVersion connect == MQTT50 =
          (connect {connectProperties = (connectProperties connect) {Connect.propSessionExpiryInterval = SessionEndsOnClose}}, connAck)
    expiring _ handshake = handshake

    isReasonRefusal :: LocalError -> Bool
    isReasonRefusal (InvalidDisconnectReason _) = True
    isReasonRefusal _                           = False

--------------------------------------------------------------------------------

-- | With Request Problem Information 0 in the CONNECT, a Reason String on a
-- PUBACK is a Protocol Error: DISCONNECT 0x82, then the close. With the
-- default the same PUBACK is accepted.
prop_problemInfoOff :: Property
prop_problemInfoOff = property do
  spec "MQTT-3.1.2-29, v5 §3.1.2.11.7"
  let quiet = (connectFor MQTT50) {connectProperties = def {Connect.propRequestProblemInformation = False}}
      withReason = Received (PubAckPacket (ackOf 1 0x00) {ackProperties = def {propReasonString = ReasonString (Just "gone")}})
      refused = run MQTT50 (opening quiet (accepting MQTT50 False def) ++ at 0 [withReason])
      allowed = run MQTT50 (opening (connectFor MQTT50) (accepting MQTT50 False def) ++ at 0 [withReason])
  annotate (renderTraces refused)
  annotate (renderTraces allowed)
  disconnectsThenCloses (ReasonCode 0x82) (traceOutputs (last refused))
  sent (traceOutputs (last allowed)) === []
  closed (traceOutputs (last allowed)) === []
