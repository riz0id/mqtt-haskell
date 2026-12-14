{-# LANGUAGE OverloadedStrings #-}

-- | Tests for "Network.MQTT.Client.Session": the session a connect reads
-- from the store, and the session a connection writes back.
module MQTT.Client.Session
  ( tests,
    -- * Properties
    prop_storeOnConnect,
    prop_storeFailureCloses,
    prop_sessionFailuresReported,
    prop_blockedSaveEnds,
    prop_storeStrandedQoS2,
  )
where

import Control.Concurrent (forkIO)
import Control.Concurrent.MVar (MVar, isEmptyMVar, newEmptyMVar, putMVar,
                                readMVar)
import Control.DeepSeq (NFData)
import Control.Exception (SomeException, throwIO, try)
import Control.Monad (forM_, void, when)
import Data.ByteString (ByteString)
import Data.Data (Data)
import Data.Default (def)
import Data.IORef (IORef, modifyIORef', newIORef, readIORef, writeIORef)
import Data.Maybe (isJust, isNothing)
import GHC.Generics (Generic)
import Hedgehog (Property, annotate, evalIO, property, (===))
import Language.Haskell.TH.Syntax (Lift)
import Test.Tasty (TestTree, testGroup)

import Network.MQTT (ConnectError (..), ConnectOptions (..), LocalError (..),
                     Message (..), Payload (..), PublishResult,
                     SessionExpiryInterval (..), SessionFailure (..),
                     SessionPolicy (..), SessionStore (..), Snapshot (..),
                     SnapshotError (..), disconnect, encodeSnapshot)
import Network.MQTT.Core (ClientId (..), PacketId (..), ProtocolVersion (..),
                          QoS (..))
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Packet.Ack (SomeAck (..))
import Network.MQTT.Packet.ConnAck (ConnAck (..), ConnAckResult (..))
import Network.MQTT.ReasonCode (ReasonCode (..))
import Test.Client
import Test.Engine (accepting)
import Test.Gen.Packet (message)
import Test.Tree (example, spec)

--------------------------------------------------------------------------------

tests :: TestTree
tests =
  testGroup
    "Session"
    [ example "storeOnConnect" prop_storeOnConnect,
      example "storeFailureCloses" prop_storeFailureCloses,
      example "sessionFailuresReported" prop_sessionFailuresReported,
      example "blockedSaveEnds" prop_blockedSaveEnds,
      example "storeStrandedQoS2" prop_storeStrandedQoS2
    ]

--------------------------------------------------------------------------------

-- | What the store holds before a connect.
data Seed
  = -- | the session of a connection that ended with nothing in flight
    Saved
  | -- | the session of a connection that ended with a QoS 1 message in flight
    InFlight
  | -- | bytes that are not a session
    Unreadable
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | What a connect did to the stored bytes.
data Effect
  = Unchanged
  | Emptied
  | Rewritten
  deriving stock (Data, Eq, Generic, Lift, Show)
  deriving anyclass (NFData)

-- | A connect over a store: what the store holds, the options, the server,
-- and what must come of it.
data StoreCase = StoreCase
  { caseName    :: String,
    caseVersion :: ProtocolVersion,
    caseSeed    :: Seed,
    caseOptions :: ConnectOptions -> ConnectOptions,
    caseScript  :: Script,
    caseResult  :: Result,
    caseEffect  :: Effect,
    -- | The PUBLISHes the connection sends.
    caseResent  :: [(Maybe PacketId, Bool, QoS, Payload)]
  }
  deriving stock (Generic)
  deriving anyclass (NFData)

-- | What a connect over a store saw.
data Stored = Stored
  { storedBefore :: Maybe ByteString,
    storedResult :: Result,
    storedAfter  :: Maybe ByteString,
    storedSent   :: [Packet]
  }
  deriving stock (Generic)
  deriving anyclass (NFData)

-- | A connect reads the session the store holds and leaves the store as it
-- was until the connection ends. A session in the store resumes with
-- Session Present 1, a QoS 1 message in flight resent with DUP, an empty one
-- too; a clean connect deletes it before it starts; a connect that is
-- refused, by the server or before anything is sent, leaves the bytes as
-- they were, whether it could read them or not.
prop_storeOnConnect :: Property
prop_storeOnConnect = property do
  spec "MQTT-3.1.2-23, MQTT-3.1.2-6, MQTT-3.2.2-4, MQTT-4.4.0-1"
  forM_ cases \row -> do
    annotate (caseName row)
    s <- evalIO (storing row)
    isJust (storedBefore s) === True
    storedResult s === caseResult row
    effect (storedBefore s) (storedAfter s) === caseEffect row
    publishes (storedSent s) === caseResent row
  where
    cases :: [StoreCase]
    cases =
      concat [[resumes v, resumesEmpty v, cleanDeletes v] | v <- [minBound .. maxBound]]
        ++ [ StoreCase "storeKeptOnRefusal" MQTT50 Saved (\o -> o {optionsSession = PersistentSession 0}) (answering refusal) (Failed (Refused refusal)) Unchanged [],
             StoreCase "storeUnreadKeptOnRefusal" MQTT50 Unreadable id (answering refusal) (Failed (Refused refusal)) Unchanged [],
             StoreCase "refusedCleanKeepsStore" MQTT50 Unreadable withoutMethod (authServer True) (Declined ConnectAuthMethodMissing) Unchanged []
           ]

    resumes, resumesEmpty, cleanDeletes :: ProtocolVersion -> StoreCase
    resumes v =
      StoreCase ("storeResumes " <> show v) v InFlight id (resuming v True def) (Connected (accepting v True def)) Unchanged [(Just (PacketId 1), True, AtLeastOnce, Payload "one")]
    resumesEmpty v =
      StoreCase ("storeResumesEmpty " <> show v) v Saved id (resuming v True def) (Connected (accepting v True def)) Unchanged []
    cleanDeletes v =
      StoreCase ("storeCleanDeletes " <> show v) v Saved (\o -> o {optionsSession = CleanSession}) (resuming v False def) (Connected (accepting v False def)) Emptied []

    refusal :: ConnAck
    refusal = ConnAck False (ConnAckV50 (ReasonCode 0x87)) def

    -- A handler with no Authentication Method: refused before anything is
    -- sent.
    withoutMethod :: ConnectOptions -> ConnectOptions
    withoutMethod o = o {optionsSession = CleanSession, optionsAuth = Just (const (pure (authOf 0x18 "x")))}

    effect :: Maybe ByteString -> Maybe ByteString -> Effect
    effect before after
      | after == before = Unchanged
      | isNothing after = Emptied
      | otherwise = Rewritten

    storing :: StoreCase -> IO Stored
    storing row = do
      (store, ref) <- memoryStore
      seed (caseVersion row) store ref (caseSeed row)
      before <- readIORef ref
      (transport, fake) <- fakeTransport (caseVersion row) (caseScript row)
      attempt <- guarded (caseOptions row (storedOptions (caseVersion row) store transport))
      after <- readIORef ref
      (result, _) <- whileConnected (pure attempt) (const (pure ()))
      Stored before result after <$> sentPackets fake

    seed :: ProtocolVersion -> SessionStore -> IORef (Maybe ByteString) -> Seed -> IO ()
    seed _ _ ref Unreadable = writeIORef ref (Just "not a session")
    seed version store _ kind = do
      (transport, _) <- fakeTransport version (resuming version False def)
      old <- connectOrFail (guarded (storedOptions version store transport))
      when (kind == InFlight) do
        _ <- forkPublish old (message "t" "one" AtLeastOnce False)
        void (waitPending old 1)
      disconnect old
      void (waitFinished old)

-- | A store that throws on load, or on delete for a clean connect, does not
-- fail the connect, and the transport is closed once the connection ends.
prop_storeFailureCloses :: Property
prop_storeFailureCloses = property do
  forM_ [PersistentSession 600, CleanSession] \policy -> do
    annotate (show policy)
    (outcome, closed) <- evalIO do
      (transport, fake) <- fakeTransport MQTT50 (resuming MQTT50 False def)
      outcome <- try (whileConnected (guarded (storedOptions MQTT50 throwing transport) {optionsSession = policy}) (const (pure ())))
      (either (\e -> "threw " <> show (e :: SomeException)) (show . fst) outcome,) <$> transportClosed fake
    annotate outcome
    outcome === show (Connected (accepting MQTT50 False def))
    closed === True
  where
    throwing :: SessionStore
    throwing = SessionStore {sessionLoad = const unavailable, sessionSave = \_ _ -> unavailable, sessionDelete = const unavailable}

    unavailable :: IO a
    unavailable = throwIO (userError "store unavailable")

-- | A store that throws, and a stored session that cannot be resumed, do not
-- fail the connect: it goes on with a fresh session, and each failure reaches
-- 'optionsSessionFailure', at the connect and when the connection ends.
prop_sessionFailuresReported :: Property
prop_sessionFailuresReported = property do
  forM_ rows \(name, policy, store, expected) -> do
    annotate name
    (result, reported) <- evalIO do
      seen <- newIORef []
      (transport, _) <- fakeTransport MQTT50 (resuming MQTT50 False def)
      (result, _) <-
        whileConnected
          (guarded (storedOptions MQTT50 store transport) {optionsSession = policy, optionsSessionFailure = \failure -> modifyIORef' seen (label failure :)})
          (const (pure ()))
      (result,) . reverse <$> readIORef seen
    result === Connected (accepting MQTT50 False def)
    reported === expected
  where
    rows :: [(String, SessionPolicy, SessionStore, [String])]
    rows =
      [ ("persistent, store throws", PersistentSession 600, throwing, ["load", "save"]),
        ("clean, store throws", CleanSession, throwing, ["delete", "delete"]),
        ("bytes that are not a session", PersistentSession 600, holding (Just "not a session"), ["malformed"]),
        ("session of another client", PersistentSession 600, holding (encodeSnapshot 0 MQTT50 (Snapshot (ClientId "other") SessionNeverExpires [] [])), ["other client"])
      ]

    throwing :: SessionStore
    throwing = SessionStore {sessionLoad = const unavailable, sessionSave = \_ _ -> unavailable, sessionDelete = const unavailable}

    holding :: Maybe ByteString -> SessionStore
    holding stored = SessionStore {sessionLoad = const (pure stored), sessionSave = \_ _ -> pure (), sessionDelete = const (pure ())}

    unavailable :: IO a
    unavailable = throwIO (userError "store unavailable")

    label :: SessionFailure -> String
    label (SessionLoadFailed _)                     = "load"
    label (SessionSaveFailed _)                     = "save"
    label (SessionDeleteFailed _)                   = "delete"
    label (SessionRejected SnapshotExpired)         = "expired"
    label (SessionRejected SnapshotVersionMismatch) = "version"
    label (SessionRejected (SnapshotMalformed _))   = "malformed"
    label (SessionForOtherClient _)                 = "other client"

-- | What 'prop_blockedSaveEnds' saw.
data BlockedSave = BlockedSave
  { blockedPublish  :: Maybe (Either LocalError PublishResult),
    blockedReceive  :: Maybe (Either Reason Payload),
    blockedReturned :: Bool,
    blockedReleased :: Bool
  }
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | A 'sessionSave' that blocks holds up nothing that waits on the
-- connection: the pending publish fails and 'receive' reports the close
-- while the save is blocked. 'disconnect' waits for the save, so it returns
-- only once the save is released.
prop_blockedSaveEnds :: Property
prop_blockedSaveEnds = property do
  forM_ [minBound .. maxBound] \version -> do
    annotate (show version)
    b <- evalIO (blocking version)
    blockedPublish b === Just (Left NotConnected)
    blockedReceive b === Just (Left ByUser)
    blockedReturned b === False
    blockedReleased b === True
  where
    blocking :: ProtocolVersion -> IO BlockedSave
    blocking version = do
      gate <- newEmptyMVar :: IO (MVar ())
      let store :: SessionStore
          store = SessionStore {sessionLoad = const (pure Nothing), sessionSave = \_ _ -> readMVar gate, sessionDelete = const (pure ())}
      (transport, _) <- fakeTransport version (resuming version False def)
      client <- connectOrFail (guarded (storedOptions version store transport))
      first <- forkPublish client (message "t" "one" AtLeastOnce False)
      _ <- waitPending client 1
      done <- newEmptyMVar
      _ <- forkIO (disconnect client >> putMVar done ())
      outcome <- within (readMVar first)
      received <- receiveNext client
      returned <- not <$> isEmptyMVar done
      putMVar gate ()
      released <- isJust <$> within (readMVar done)
      pure (BlockedSave outcome (fmap (fmap messagePayload) received) returned released)

-- | What 'prop_storeStrandedQoS2' saw.
data Stranded = Stranded
  { strandedRecorded :: Bool,
    strandedWaiting  :: Bool,
    strandedNew      :: Maybe (Maybe (Either Reason Payload), Bool),
    strandedOld      :: Maybe (Either Reason Payload),
    strandedSent     :: [Packet]
  }
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)

-- | A QoS 2 message with no PUBREC sent when its connection closed is not in
-- the stored session, so a new 'connect' from the store, as a restarted
-- process makes, receives the server's resend and answers PUBREC. The first
-- message was acknowledged: the old handle still has it, and the new client
-- only completes its flow.
prop_storeStrandedQoS2 :: Property
prop_storeStrandedQoS2 = property do
  spec "MQTT-4.4.0-1"
  s <- evalIO do
    (store, _) <- memoryStore
    (old, _, recorded, waiting) <- strandedQoS2 (storedOptions MQTT311 store)
    disconnect old
    (transport, fake) <- fakeTransport MQTT311 (resumeStranded [])
    (_, received) <- whileConnected (guarded (storedOptions MQTT311 store transport)) \new -> do
      m <- receiveNext new
      (fmap (fmap messagePayload) m,) <$> waitSent fake (\ps -> [ackPacketId a | PubCompPacket a <- ps] == [PacketId 1, PacketId 2])
    oldMessage <- receiveNext old
    Stranded recorded waiting received (fmap (fmap messagePayload) oldMessage) <$> sentPackets fake
  strandedRecorded s === True
  strandedWaiting s === True
  strandedNew s === Just (Just (Right (Payload "m2")), True)
  strandedOld s === Just (Right (Payload "m1"))
  [ackPacketId a | PubRecPacket a <- strandedSent s] === [PacketId 2]
