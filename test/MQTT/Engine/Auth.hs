{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Engine.Auth": the AUTH exchange before CONNACK
-- and re-authentication.
module MQTT.Engine.Auth
  ( tests,
    -- * Properties
    prop_serverAuthDecision,
    prop_authFailed,
    prop_strayAuthAnswer,
    prop_reauthPreconditions,
    prop_authHappy,
    prop_reauthHappy,
    prop_reauthPacketsFlow,
  )
where

import Control.DeepSeq (NFData)
import Data.ByteString (ByteString)
import Data.Data (Data)
import Data.Default (def)
import Data.Maybe (isNothing)
import Data.String (fromString)
import Data.Text (Text)
import Data.Text qualified as Text
import Data.Word (Word8)
import GHC.Generics (Generic)
import Hedgehog (Gen, Property, annotate, cover, failure, forAll, property,
                 withTests, (===))
import Hedgehog.Gen qualified as Gen
import Hedgehog.Range qualified as Range
import Language.Haskell.TH.Syntax (Lift)
import Test.Tasty (TestTree, testGroup)
import Test.Vectors (named)

import Network.MQTT.Core (PacketId (..), ProtocolVersion (..), QoS (..))
import Network.MQTT.Engine (AuthExchange (..), AuthKind (..), AuthTurn (..),
                            ConnState (..), Engine (..))
import Network.MQTT.Engine.Input (Command (..), Input (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (AuthFailure (..), CloseReason (..),
                                   Output (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Engine.State (disconnectWith)
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Auth (Auth (..), AuthProperties)
import Network.MQTT.Packet.Auth qualified as Auth
import Network.MQTT.Packet.ConnAck (ConnAck (..))
import Network.MQTT.Packet.ConnAck qualified as ConnAck
import Network.MQTT.Packet.Connect (Connect (..))
import Network.MQTT.Packet.Publish (Publish (..))
import Network.MQTT.Property (Authentication (..), PacketSize (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Test.Engine (Trace (..), accepting, at, closeCode, closed, completed,
                    connectFor, disconnectsThenCloses, finalEngine, fresh,
                    inbound, opening, outbound, renderTraces, run, runFrom,
                    sendsNothing, sent)
import Test.Gen.Core (genSmallText, genVersion)
import Test.Gen.Engine (genHandshake, unlimited, withMethod)
import Test.Gen.Property (genAuthProperties, genReasonCode)
import Test.Tree (example, prop, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Auth"
    [ prop "serverAuthDecision" prop_serverAuthDecision,
      prop "authFailed" prop_authFailed,
      prop "strayAuthAnswer" prop_strayAuthAnswer,
      prop "reauthPreconditions" prop_reauthPreconditions,
      example "authHappy" prop_authHappy,
      example "reauthHappy" prop_reauthHappy,
      example "reauthPacketsFlow" prop_reauthPacketsFlow
    ]

--------------------------------------------------------------------------------

-- | Where an AUTH exchange stands: none, the server's turn, or the handler's.
data Turn
  = Quiet
  | Server
  | Handler
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | The engine at a turn of an exchange, before CONNACK or on an open
-- connection, with or without an Authentication Method in the CONNECT
-- (@M@). An exchange runs only with a method, and before CONNACK one always
-- does.
data Stage = Stage
  { stageOpen   :: Bool,
    stageMethod :: Bool,
    stageTurn   :: Turn
  }
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | A stage, its turn drawn with these weights.
genStage :: [(Int, Turn)] -> Gen Stage
genStage turns = normal <$> (Stage <$> Gen.bool <*> Gen.frequency [(1, pure False), (3, pure True)] <*> Gen.frequency [(w, pure t) | (w, t) <- turns])
  where
    normal :: Stage -> Stage
    normal stage
      | not (stageMethod stage) = stage {stageTurn = Quiet}
      | not (stageOpen stage) && stageTurn stage == Quiet = stage {stageTurn = Server}
      | otherwise = stage

-- | The 5.0 engine at a stage: a re-authentication is request 7.
reach :: (Connect, ConnAck) -> Stage -> Engine
reach handshake stage = finalEngine (fresh MQTT50) (run MQTT50 (take (if stageOpen stage then 2 else 1) (opening connect connAck) ++ at 0 turn))
  where
    (connect, connAck) = withMethod (if stageMethod stage then "M" else "") handshake

    turn :: [Input]
    turn = case (stageOpen stage, stageTurn stage) of
      (_, Quiet) -> []
      (False, Server) -> []
      (False, Handler) -> [Received (AuthPacket (authWith 0x18 "M"))]
      (True, Server) -> [reauthenticate]
      (True, Handler) -> [reauthenticate, Received (AuthPacket (authWith 0x18 "M"))]

    reauthenticate :: Input
    reauthenticate = Command (CmdReauthenticate (RequestId 7) (authWith 0x19 ""))

-- | The server's AUTH is a Protocol Error when the CONNECT had no
-- Authentication Method, when its method is not the CONNECT's, when no
-- exchange runs, when it is the handler's turn, and when its reason does not
-- fit: before CONNACK only 0x18, in a re-authentication 0x18 or 0x00. Then
-- an open connection sends DISCONNECT 0x82 and fails the re-authentication;
-- before CONNACK it closes with nothing sent. Otherwise 0x18 asks the
-- handler, and 0x00 completes the re-authentication.
prop_serverAuthDecision :: Property
prop_serverAuthDecision = withTests 1000 $ property do
  spec "MQTT-4.12.0-2, MQTT-4.12.0-5, MQTT-4.12.0-6, MQTT-4.12.1-2, v5 §4.12, v5 §4.12.1"
  handshake <- forAll (unlimited <$> genHandshake MQTT50)
  stage <- forAll (genStage [(1, Quiet), (3, Server), (1, Handler)])
  method <- forAll (Gen.frequency [(4, pure "M"), (1, pure "N"), (1, pure "")])
  reason <- forAll (Gen.frequency [(4, pure 0x18), (2, pure 0x00), (1, pure 0x19), (1, Gen.word8 (Range.constant 0 maxBound))])
  let auth = authWith reason method
      start = reach handshake stage
      traces = runFrom start (at 0 [Received (AuthPacket auth)])
      open = stageOpen stage
      fits = if open then reason `elem` [0x18, 0x00] else reason == 0x18
      protocolError = not (stageMethod stage) || method /= "M" || stageTurn stage /= Server || not fits
  cover 3 "no method in CONNECT" (not (stageMethod stage))
  cover 3 "another method" (stageMethod stage && method /= "M")
  cover 3 "no exchange running" (stageMethod stage && open && stageTurn stage == Quiet)
  cover 3 "the handler's turn" (stageTurn stage == Handler)
  cover 3 "a reason that does not fit" (stageTurn stage == Server && method == "M" && not fits)
  cover 5 "challenge before CONNACK" (not protocolError && not open)
  cover 3 "challenge in a re-authentication" (not protocolError && open && reason == 0x18)
  cover 1 "re-authenticated" (not protocolError && reason == 0x00)
  annotate (renderTraces traces)
  case traces of
    [t]
      | protocolError -> do
          let outputs = traceOutputs t
          if open
            then do
              disconnectsThenCloses (ReasonCode 0x82) outputs
              completed outputs === [(RequestId 7, LocalFailure NotConnected) | stageTurn stage /= Quiet]
            else do
              sendsNothing outputs
              completed outputs === [(RequestId 0, LocalFailure NotConnected)]
              map closeCode (closed outputs) === [Just (ReasonCode 0x82)]
          engineConnState (traceEngine t) === Idle
      | reason == 0x18 -> do
          traceOutputs t === [AuthChallenge auth]
          engineAuthExchange (traceEngine t) === Exchange (if open then Reauth (RequestId 7) else ConnectAuth) HandlerTurn
      | otherwise -> do
          traceOutputs t === [Complete (RequestId 7) (Reauthenticated auth)]
          engineAuthExchange (traceEngine t) === NoExchange
    _ -> failure

-- | How the handler fails: it says so, or its answer is too large to send.
data Fault
  = Failed Text
  | TooLarge
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | A handler that fails on its turn ends the connection: before CONNACK
-- with nothing sent; during a re-authentication with DISCONNECT 0x80 first,
-- and the request fails. An answer above the server's Maximum Packet Size,
-- which cannot be sent, is a failed handler.
prop_authFailed :: Property
prop_authFailed = withTests 1000 $ property do
  spec "MQTT-4.12.0-4, MQTT-4.12.1-2, MQTT-3.15.2-2, MQTT-3.15.2-3"
  open <- forAll Gen.bool
  fault <- forAll (Gen.choice ((Failed <$> genSmallText) : [pure TooLarge | open]))
  handshake <- forAll (limited fault . unlimited <$> genHandshake MQTT50)
  let start = reach handshake (Stage open True Handler)
      input = case fault of
        Failed text -> AuthFailed (AuthHandlerFailed text)
        TooLarge -> AuthAnswer (Auth (ReasonCode 0x18) def {Auth.propUserProperties = [("k", Text.replicate 50 "r")]})
      traces = runFrom start (at 0 [input])
  cover 20 "before CONNACK" (not open)
  cover 20 "re-authentication" open
  cover 10 "answer too large" (fault == TooLarge)
  annotate (renderTraces traces)
  case traces of
    [t] -> do
      let outputs = traceOutputs t
      sent outputs === [DisconnectPacket (disconnectWith (ReasonCode 0x80)) | open]
      completed outputs === [if open then (RequestId 7, LocalFailure NotConnected) else (RequestId 0, LocalFailure NotConnected)]
      case fault of
        Failed text -> closed outputs === [ClosedAuthFailed (AuthHandlerFailed text)]
        TooLarge -> closed outputs === [ClosedAuthFailed (AuthAnswerRefused PacketTooLarge)]
      engineConnState (traceEngine t) === Idle
    _ -> failure
  where
    limited :: Fault -> (Connect, ConnAck) -> (Connect, ConnAck)
    limited TooLarge (connect, connAck) = (connect, connAck {connAckProperties = (connAckProperties connAck) {ConnAck.propMaximumPacketSize = PacketSize 40}})
    limited _ handshake = handshake

-- | Where an answer can come with no challenge pending.
data Stray
  = NoConnection
  | OpeningWithout
  | OpeningServerTurn
  | OpenQuiet
  | OpenServerTurn
  | AnsweredByConnAck
  deriving stock (Bounded, Data, Enum, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | The handler's answer or failure with no challenge pending changes
-- nothing and outputs nothing: with no connection, with no exchange, while
-- the server's turn runs, and after a CONNACK ended the exchange.
prop_strayAuthAnswer :: Property
prop_strayAuthAnswer = withTests 1000 $ property do
  spec "v5 §4.12"
  handshake <- forAll (unlimited <$> genHandshake MQTT50)
  stray <- forAll Gen.enumBounded
  input <- forAll (Gen.choice [AuthAnswer . Auth (ReasonCode 0x18) <$> genAuthProperties, AuthFailed <$> Gen.element [AuthHandlerFailed "handler failed", AuthHandlerMissing]])
  let start = case stray of
        NoConnection -> fresh MQTT50
        OpeningWithout -> reach handshake (Stage False False Quiet)
        OpeningServerTurn -> reach handshake (Stage False True Server)
        OpenQuiet -> reach handshake (Stage True True Quiet)
        OpenServerTurn -> reach handshake (Stage True True Server)
        AnsweredByConnAck -> finalEngine challenged (runFrom challenged (at 0 [Received (ConnAckPacket (snd (withMethod "M" handshake)))]))
      challenged = reach handshake (Stage False True Handler)
      traces = runFrom start (at 0 [input])
  mapM_ (\s -> cover 5 (fromString (show s)) (stray == s)) [minBound .. maxBound :: Stray]
  annotate (renderTraces traces)
  case traces of
    [t] -> do
      traceOutputs t === []
      traceEngine t === (traceBefore t) {engineClock = traceTime t}
    _ -> failure

-- | A re-authentication request fails with 'NotConnected' until CONNACK,
-- with 'NotAuthenticated' on 3.1.1 or when the CONNECT had no Authentication
-- Method, and with 'AuthInProgress' while an exchange runs. Otherwise it
-- goes out as AUTH 0x19 with the CONNECT's method, whatever the request had.
prop_reauthPreconditions :: Property
prop_reauthPreconditions = withTests 1000 $ property do
  spec "MQTT-4.12.0-7, MQTT-4.12.1-1, v5 §4.12.1"
  version <- forAll genVersion
  phase <- forAll (Gen.frequency [(1, pure Idle), (1, pure Connecting), (3, pure Connected)])
  stage <- forAll (if version == MQTT50 then genStage [(3, Quiet), (1, Server), (1, Handler)] else pure (Stage True False Quiet))
  handshake <- forAll (unlimited <$> genHandshake version)
  request <- forAll (Auth <$> genReasonCode <*> genAuthProperties)
  let start = case (version, phase) of
        (_, Idle) -> fresh version
        (MQTT311, _) -> finalEngine (fresh MQTT311) (run MQTT311 (take (fromEnum phase) (uncurry opening handshake)))
        (MQTT50, _) -> reach handshake stage {stageOpen = phase == Connected}
      traces = runFrom start (at 0 [Command (CmdReauthenticate (RequestId 9) request)])
      refusal
        | phase /= Connected = Just NotConnected
        | version == MQTT311 || not (stageMethod stage) = Just NotAuthenticated
        | stageTurn stage /= Quiet = Just AuthInProgress
        | otherwise = Nothing
  cover 10 "not connected" (refusal == Just NotConnected)
  cover 10 "not authenticated" (refusal == Just NotAuthenticated)
  cover 5 "in progress" (refusal == Just AuthInProgress)
  cover 2 "sent" (isNothing refusal)
  annotate (renderTraces traces)
  case traces of
    [t] -> case refusal of
      Just err -> do
        traceOutputs t === [Complete (RequestId 9) (LocalFailure err)]
        traceEngine t === (traceBefore t) {engineClock = traceTime t}
      Nothing -> do
        traceOutputs t === [Send (AuthPacket (Auth (ReasonCode 0x19) (usingMethod "M" (authProperties request))))]
        engineAuthExchange (traceEngine t) === Exchange (Reauth (RequestId 9)) ServerTurn
    _ -> failure

--------------------------------------------------------------------------------

-- | The exchange of v5 §4.12: the server's AUTH 0x18 with the CONNECT's
-- method asks the handler and sends nothing; the answer goes out as AUTH
-- 0x18 with the method, whatever reason the handler gave; the CONNACK with
-- the method connects and ends the exchange.
prop_authHappy :: Property
prop_authHappy = property do
  spec "MQTT-4.12.0-2, MQTT-4.12.0-3, MQTT-4.12.0-5"
  let challenge = authWith 0x18 "M"
      traces =
        run
          MQTT50
          ( take 1 (uncurry opening authenticated)
              ++ at 0 [Received (AuthPacket challenge), AuthAnswer (Auth (ReasonCode 0x00) (dataOf "client-final")), Received (ConnAckPacket (snd authenticated))]
          )
  annotate (renderTraces traces)
  engineAuthExchange (traceBefore (traces !! 1)) === Exchange ConnectAuth ServerTurn
  traceOutputs (traces !! 1) === [AuthChallenge challenge]
  traceOutputs (traces !! 2) === [Send (AuthPacket (Auth (ReasonCode 0x18) (usingMethod "M" (dataOf "client-final"))))]
  traceOutputs (traces !! 3) === [Complete (RequestId 0) (ConnectResult (snd authenticated))]
  engineConnState (traceEngine (traces !! 3)) === Connected
  engineAuthExchange (traceEngine (traces !! 3)) === NoExchange

-- | Re-authentication: AUTH 0x19 with the CONNECT's method, which replaces
-- the caller's, and the caller's data; the server's 0x18 asks the handler;
-- the answer goes out as 0x18; the server's 0x00 completes the request.
prop_reauthHappy :: Property
prop_reauthHappy = property do
  spec "MQTT-4.12.1-1, v5 §4.12.1"
  let challenge = authWith 0x18 "M"
      done = authWith 0x00 "M"
      traces =
        run
          MQTT50
          ( uncurry opening authenticated
              ++ at
                0
                [ Command (CmdReauthenticate (RequestId 7) (Auth (ReasonCode 0x00) (usingMethod "other" (dataOf "first")))),
                  Received (AuthPacket challenge),
                  AuthAnswer (Auth (ReasonCode 0x00) (dataOf "second")),
                  Received (AuthPacket done)
                ]
          )
  annotate (renderTraces traces)
  traceOutputs (traces !! 2) === [Send (AuthPacket (Auth (ReasonCode 0x19) (usingMethod "M" (dataOf "first"))))]
  engineAuthExchange (traceEngine (traces !! 2)) === Exchange (Reauth (RequestId 7)) ServerTurn
  traceOutputs (traces !! 3) === [AuthChallenge challenge]
  traceOutputs (traces !! 4) === [Send (AuthPacket (Auth (ReasonCode 0x18) (usingMethod "M" (dataOf "second"))))]
  traceOutputs (traces !! 5) === [Complete (RequestId 7) (Reauthenticated done)]
  engineAuthExchange (traceEngine (last traces)) === NoExchange
  engineConnState (traceEngine (last traces)) === Connected

-- | Other packets flow both ways during a re-authentication: a server
-- PUBLISH is delivered and a QoS 1 publish goes out while the handler is
-- answering.
prop_reauthPacketsFlow :: Property
prop_reauthPacketsFlow = property do
  spec "v5 §4.12.1"
  let traces =
        run
          MQTT50
          ( uncurry opening authenticated
              ++ at
                0
                [ Command (CmdReauthenticate (RequestId 7) (authWith 0x19 "")),
                  Received (AuthPacket (authWith 0x18 "M")),
                  Received (inbound AtLeastOnce 3),
                  Command (CmdPublish (RequestId 9) (outbound AtLeastOnce)),
                  AuthAnswer (authWith 0x18 "M"),
                  Received (AuthPacket (authWith 0x00 "M"))
                ]
          )
  annotate (renderTraces traces)
  [p | Deliver p _ <- traceOutputs (traces !! 4)] === [Just (PacketId 3)]
  sent (traceOutputs (traces !! 5)) === [PublishPacket (Publish False (Just (PacketId 1)) (named (outbound AtLeastOnce)))]
  length [a | AuthPacket a <- sent (traceOutputs (traces !! 6))] === 1
  [r | (r, Reauthenticated _) <- completed (traceOutputs (traces !! 7))] === [RequestId 7]
  engineConnState (traceEngine (last traces)) === Connected

--------------------------------------------------------------------------------

-- | A 5.0 CONNECT with Authentication Method @M@ and the CONNACK that
-- accepts it.
authenticated :: (Connect, ConnAck)
authenticated = withMethod "M" (connectFor MQTT50, accepting MQTT50 False def)

-- | An AUTH with this reason, Authentication Method and data @d@.
authWith :: Word8 -> Text -> Auth
authWith rc method = Auth (ReasonCode rc) def {Auth.propAuthentication = Authentication {propAuthenticationData = "d", propAuthenticationMethod = method}}

dataOf :: ByteString -> AuthProperties
dataOf bytes = def {Auth.propAuthentication = def {propAuthenticationData = bytes}}

-- | These properties with this Authentication Method.
usingMethod :: Text -> AuthProperties -> AuthProperties
usingMethod method properties =
  properties {Auth.propAuthentication = (Auth.propAuthentication properties) {propAuthenticationMethod = method}}
