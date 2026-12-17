{-# LANGUAGE MultiWayIf #-}

module Network.MQTT.Engine.Keepalive
  ( stepTick,
  )
where
import Control.Monad (when)
import Control.Monad.Trans.RWS.Strict (ask, get, gets, put)

import Data.Maybe (fromMaybe, isNothing)
import Data.Sequence qualified as Seq
import Data.Text qualified as Text
import Nanotime (MonoTime, TimeDelta, diffTime)

import Network.MQTT.Engine.Close (closeWith)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))
import Network.MQTT.Property (KeepAlive (..))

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
    hasExpired (WaitingPublish _ _ deadline _) = any (<= now) deadline

tickKeepAlive :: MonoTime -> Transition ()
tickKeepAlive now = do
  engine <- get
  config <- ask
  mapM_ (keepAlive config engine) (engineTimers engine)
  where
    keepAlive :: Config -> Engine -> Timers -> Transition ()
    keepAlive config engine timers =
      if
        | engineConnState engine == Connecting
        , not (Text.null (negotiatedAuthMethod (engineNegotiated engine))) ->
            when (interval /= KeepAliveDisabled && idleSince (timersLastSent timers)) (closeWith ClosedConnectSilence)
        | Just pingSent <- timersPingSent timers
        , not (timersReadPaused timers)
        , elapsed pingSent >= configPingTimeout config ->
            closeWith ClosedPingTimeout
        | interval /= KeepAliveDisabled
        , idleSince (timersLastSent timers)
            || (isNothing (timersPingSent timers) && idleSince (timersLastReceived timers)) -> do
            put engine {engineTimers = Just $! timers {timersLastSent = now, timersPingSent = Just $! fromMaybe now (timersPingSent timers)}}
            send PingReqPacket
        | otherwise -> pure ()
      where
        interval :: KeepAlive
        interval = negotiatedKeepAlive (engineNegotiated engine)

        -- How long after a packet the next one is due: the Keep Alive less
        -- the lead.
        due :: TimeDelta
        due = max mempty (seconds (getKeepAlive interval) - configPingLead config)

        elapsed :: MonoTime -> TimeDelta
        elapsed before = max mempty (diffTime now before)

        idleSince :: MonoTime -> Bool
        idleSince time = elapsed time >= due
