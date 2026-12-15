module Network.MQTT.Client.Internal
  ( -- * Client
    Client (..),
    -- ** Basic Operations
    clientTransport,
    clientVersion,
    clientSessionStore,
    clientAuth,
    clientInboxLimit,
    clientReceiveLimit,
    deliveryCapacity,
    forcePacket,
    -- * Phase
    Phase (..),
    closePhase,
    endPhase,
    finishPhase,
    phaseReason,
    phaseEnded,
    awaitClosed,
    awaitFinished,
    takeFinalEngine,
    returnFinalEngine,
    -- * Inbox
    Inbox,
    InboxEntry,
    newInbox,
    pushInbox,
    tryTakeInbox,
    extractInbox,
    inboxLength,
    clientInboxSize,
    -- * Write
    Write (..),
  )
where

import Control.Concurrent.STM (STM, TBQueue, TMVar, TQueue, TVar, modifyTVar',
                               newTVarIO, readTVar, retry, writeTVar)
import Control.DeepSeq (NFData (..), rwhnf)
import Control.Exception (evaluate)
import Data.Foldable (toList)
import Data.Map.Strict (Map)
import Data.Sequence (Seq)
import Data.Sequence qualified as Seq
import Data.Word (Word64)

import GHC.Generics (Generic)
import Network.MQTT.Client.ConnectOptions (AuthHandler, ConnectOptions (..),
                                           Transport)
import Network.MQTT.Codec (PayloadCheck (..), encodedLengthWith)
import Network.MQTT.Core (PacketId, ProtocolVersion (..))
import Network.MQTT.Engine (Engine)
import Network.MQTT.Engine.Input (Input)
import Network.MQTT.Engine.Outcome (Outcome)
import Network.MQTT.Engine.Output (CloseReason)
import Network.MQTT.Engine.RequestId (RequestId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.Connect (ConnectProperties (..))
import Network.MQTT.Packet.Publish (PublishProperties)
import Network.MQTT.Property (ReceiveMaximum (..), packetSizeToWord32)
import Network.MQTT.Session (SessionStore)
import Network.MQTT.Topic (Topic)

-- Client ----------------------------------------------------------------------

data Client = Client
  { clientOptions     :: ConnectOptions
  , clientEvents      :: TQueue Input
  , clientPending     :: TVar (Map RequestId (TMVar Outcome))
  , clientNextRequest :: TVar Word64
  , clientDelivery    :: TBQueue (Message Topic PublishProperties)
  , clientInbox       :: Inbox
  , clientOutbox      :: TQueue Write
  , clientChallenges  :: TQueue Auth
  , clientPhase       :: TVar Phase
  , clientStop        :: TMVar ()
  }
  deriving stock (Generic)

-- | Holds STM variables, which have no normal form beyond WHNF.
instance NFData Client where
  rnf = rwhnf

-- Client - Basic Operations ---------------------------------------------------

clientTransport :: Client -> Transport
clientTransport = optionsTransport . clientOptions

clientVersion :: Client -> ProtocolVersion
clientVersion = optionsVersion . clientOptions

clientSessionStore :: Client -> Maybe SessionStore
clientSessionStore = optionsSessionStore . clientOptions

clientAuth :: Client -> Maybe AuthHandler
clientAuth = optionsAuth . clientOptions

clientInboxLimit :: Client -> Int
clientInboxLimit = deliveryCapacity . clientOptions

clientReceiveLimit :: Client -> Maybe Int
clientReceiveLimit client =
  case optionsVersion options of
    MQTT50 -> fromIntegral <$> packetSizeToWord32 (propMaximumPacketSize (optionsProperties options))
    MQTT311 -> Nothing
  where
    options :: ConnectOptions
    options = clientOptions client

deliveryCapacity :: ConnectOptions -> Int
deliveryCapacity options = max 1 (fromIntegral (getReceiveMaximum (optionsDeliveryCapacity options)))

-- | Evaluate, in the calling thread, what encoding the packet evaluates. An
-- exception in a lazy value of the packet is thrown here. A payload marked
-- as UTF-8 is not checked here: the engine checks it.
forcePacket :: Client -> Packet -> IO ()
forcePacket client packet = mapM_ evaluate (encodedLengthWith TrustPayload (clientVersion client) packet)

-- Phase -----------------------------------------------------------------------

-- | Where a connection is in its life: open, then closed, then ended (the inbox
-- is final and the session is being saved), then finished with the engine kept
-- for a reconnect.
data Phase
  = Open
  | Closing CloseReason
  | Ended CloseReason
  | Finished CloseReason (Maybe Engine)
  deriving stock (Eq, Generic, Show)
  deriving anyclass (NFData)

-- | The first close wins.
closePhase :: CloseReason -> Phase -> Phase
closePhase reason Open = Closing reason
closePhase _ phase     = phase

endPhase :: Phase -> Phase
endPhase (Closing reason) = Ended reason
endPhase phase            = phase

finishPhase :: Maybe Engine -> Phase -> Phase
finishPhase kept (Ended reason) = Finished reason kept
finishPhase _ phase             = phase

phaseReason :: Phase -> Maybe CloseReason
phaseReason phase =
  case phase of
    Open              -> Nothing
    Closing reason    -> Just reason
    Ended reason      -> Just reason
    Finished reason _ -> Just reason

phaseEnded :: Phase -> Bool
phaseEnded phase =
  case phase of
    Ended _      -> True
    Finished _ _ -> True
    _            -> False

awaitClosed :: Client -> STM CloseReason
awaitClosed client = do
  phase <- readTVar (clientPhase client)
  maybe retry pure (phaseReason phase)

awaitFinished :: Client -> STM ()
awaitFinished client = do
  phase <- readTVar (clientPhase client)
  case phase of
    Finished _ _ -> pure ()
    _            -> retry

-- | Claim the engine kept for a reconnect. A second claim finds none.
takeFinalEngine :: Client -> STM (Maybe Engine)
takeFinalEngine client = do
  phase <- readTVar (clientPhase client)
  case phase of
    Finished reason (Just engine) -> Just engine <$ writeTVar (clientPhase client) (Finished reason Nothing)
    _ -> pure Nothing

-- | Give back a claimed engine. It fills only an empty slot.
returnFinalEngine :: Client -> Engine -> STM ()
returnFinalEngine client engine = do
  phase <- readTVar (clientPhase client)
  case phase of
    Finished reason Nothing -> writeTVar (clientPhase client) (Finished reason (Just engine))
    _ -> pure ()

-- Inbox -----------------------------------------------------------------------

-- | A message the engine has delivered that the application has not yet taken.
type InboxEntry = (Maybe PacketId, Message Topic PublishProperties)

-- | Unbounded, so the engine thread can always push. The reader bounds it by
-- pausing (see 'clientInboxLimit').
newtype Inbox = Inbox (TVar (Seq InboxEntry))
  deriving stock (Generic)

-- | Wraps an STM variable, which has no normal form beyond WHNF.
instance NFData Inbox where
  rnf = rwhnf

newInbox :: IO Inbox
newInbox = Inbox <$> newTVarIO Seq.empty

pushInbox :: Inbox -> InboxEntry -> STM ()
pushInbox (Inbox entries) entry = modifyTVar' entries (Seq.|> entry)

tryTakeInbox :: Inbox -> STM (Maybe InboxEntry)
tryTakeInbox (Inbox entries) = do
  inbox <- readTVar entries
  case Seq.viewl inbox of
    Seq.EmptyL        -> pure Nothing
    entry Seq.:< rest -> Just entry <$ writeTVar entries rest

inboxLength :: Inbox -> STM Int
inboxLength (Inbox entries) = Seq.length <$> readTVar entries

-- | Remove the entries that match, and return them in order.
extractInbox :: Inbox -> (InboxEntry -> Bool) -> STM [InboxEntry]
extractInbox (Inbox entries) matches = do
  inbox <- readTVar entries
  let taken, kept :: Seq InboxEntry
      (taken, kept) = Seq.partition matches inbox
  writeTVar entries kept
  pure (toList taken)

clientInboxSize :: Client -> STM Int
clientInboxSize = inboxLength . clientInbox

-- Write -----------------------------------------------------------------------

-- | What the writer thread does next, in order.
data Write
  = WritePacket Packet
  | WriteDone (STM ())
    -- ^ run once everything queued before it has been written; never run
    -- after a write has failed
  deriving stock (Generic)

instance NFData Write where
  rnf (WritePacket packet) = rnf packet
  rnf (WriteDone action)   = rwhnf action
