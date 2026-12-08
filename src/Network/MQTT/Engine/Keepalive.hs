{-# LANGUAGE MultiWayIf #-}

module Network.MQTT.Engine.Keepalive
  ( stepTick,
  )
where
import Control.Monad.Trans.RWS.Strict (ask, get, put)

import Data.Maybe (fromMaybe, isJust, isNothing)
import Data.Sequence qualified as Seq
import Data.Word (Word64)

import Network.MQTT.Engine.Close (closeWith)
import Network.MQTT.Engine.Config (Config (..))
import Network.MQTT.Engine.Expiry (expiryInterval, remainingExpiry)
import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.Output (CloseReason (..))
import Network.MQTT.Engine.Outcome (LocalError (..), Outcome (..))
import Network.MQTT.Engine.State
import Network.MQTT.Packet (Packet (..))

--------------------------------------------------------------------------------

stepTick :: MonoTime -> Transition ()
stepTick now = do
  expireWaiting
  tickKeepAlive now

-- | Fail the publishes whose Message Expiry Interval has run out while waiting.
expireWaiting :: Transition ()
expireWaiting = do
  engine <- get
  let (expired, kept) = Seq.partition (hasExpired engine) (engineWaiting engine)
  put engine {engineWaiting = kept}
  mapM_ (\w -> complete (waitingRequestId w) (LocalFailure MessageExpired)) expired
  where
    hasExpired :: Engine -> Waiting -> Bool
    hasExpired engine (WaitingPublish _ message requested@(Just _))
      | Just interval <- expiryInterval message =
          remainingExpiry engine requested interval <= 0
    hasExpired _ _ = False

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
      elapsed (MonoTime before)
        | getMonoTime now >= before = getMonoTime now - before
        | otherwise = 0

  if
    | live engine, isNothing (engineLastSent engine) ->
        put engine {engineLastSent = Just now}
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
    , elapsed pingSent >= configPingTimeout config ->
        closeWith ClosedPingTimeout
    | Just lastSent <- engineLastSent engine
    , interval > 0
    , elapsed lastSent >= due -> do
        put
          engine
            { engineLastSent = Just now,
              enginePingSent = Just (fromMaybe now (enginePingSent engine))
            }
        send PingReqPacket
    | otherwise -> pure ()
