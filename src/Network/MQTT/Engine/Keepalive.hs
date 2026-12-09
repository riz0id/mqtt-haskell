{-# LANGUAGE MultiWayIf #-}

module Network.MQTT.Engine.Keepalive
  ( stepTick,
  )
where
import Control.Monad.Trans.RWS.Strict (ask, get, gets, put)

import Data.Maybe (fromMaybe, isJust, isNothing)
import Data.Sequence qualified as Seq
import Data.Word (Word64)
import Nanotime (MonoTime, Sign (..), TimeDelta (..), diffTime)

import Network.MQTT.Engine.Close (closeWith)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))

--------------------------------------------------------------------------------

stepTick :: Transition ()
stepTick = do
  now <- gets engineClock
  expireWaiting now
  tickKeepAlive now

-- | Fail the publishes whose Message Expiry Interval has run out while waiting.
expireWaiting :: MonoTime -> Transition ()
expireWaiting now = do
  engine <- get
  let (expired, kept) = Seq.partition hasExpired (engineWaitingPublishes engine)
  put engine {engineWaitingPublishes = kept}
  mapM_ (\w -> complete (waitingPublishId w) (LocalFailure MessageExpired)) expired
  where
    hasExpired :: WaitingPublish -> Bool
    hasExpired (WaitingPublish _ _ deadline) = any (<= now) deadline

tickKeepAlive :: MonoTime -> Transition ()
tickKeepAlive now = do
  engine <- get
  config <- ask

  let interval :: Word64
      interval = fromIntegral (negotiatedKeepAlive (engineNegotiated engine))

  let period :: Word64
      period = interval * nanosPerSecond

  let due :: Word64
      due = period - min period (configPingLead config)

  let elapsed :: MonoTime -> Word64
      elapsed before = case diffTime now before of
        TimeDelta SignPos nanos -> nanos
        TimeDelta SignNeg _ -> 0

  let idleSince :: Maybe MonoTime -> Bool
      idleSince = maybe False (\time -> elapsed time >= due)

  if
    | not (live engine) -> pure ()
    | engineConnState engine == Connecting
    , isJust (negotiatedAuthMethod (engineNegotiated engine)) ->
        case engineLastSent engine of
          Just lastSent
            | interval > 0
            , elapsed lastSent >= due ->
                closeWith ClosedConnectSilence
          _ -> pure ()
    | Just pingSent <- enginePingSent engine
    , not (engineReadPaused engine)
    , elapsed pingSent >= configPingTimeout config ->
        closeWith ClosedPingTimeout
    | interval > 0
    , idleSince (engineLastSent engine)
        || (isNothing (enginePingSent engine) && idleSince (engineLastReceived engine)) -> do
        put
          engine
            { engineLastSent = Just now,
              enginePingSent = Just (fromMaybe now (enginePingSent engine))
            }
        send PingReqPacket
    | otherwise -> pure ()
