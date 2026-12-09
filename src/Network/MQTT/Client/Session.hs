module Network.MQTT.Client.Session
  (
    startingEngine,
    persistSession,
    sameSession,
    resumedOptions
  )
where

import Control.Concurrent.STM (TVar, atomically, stateTVar)
import Control.Exception (SomeException, try)
import Control.Monad (forM_, replicateM)
import Data.Maybe (fromMaybe)
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)

import Network.MQTT.Client.ConnectOptions (ConnectOptions (..), SessionPolicy (..))
import Network.MQTT.Client.Internal (Client (..), clientSessionStore)
import Network.MQTT.ClientId (ClientId, nullClientId)
import Network.MQTT.Engine (Engine (..), SessionState (..), defaultEngine)
import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Session (Snapshot (..), SessionStore (..), loadSession, nowSeconds, restoreSession, snapshotFlowCount, snapshotSession)

--------------------------------------------------------------------------------

startingEngine :: ConnectOptions -> TVar Word64 -> IO Engine
startingEngine options next
  | Just store <- optionsSessionStore options
  , not (nullClientId clientId) =
      case optionsSession options of
        CleanSession -> do
          sessionDelete store clientId
          pure fresh
        PersistentSession _ -> do
          stored <- sessionLoad store clientId
          now <- nowSeconds
          case stored >>= loadSession now (optionsVersion options) of
            Just snap | snapshotClientId snap == clientId -> restore snap
            _ -> pure fresh
  | otherwise = pure fresh
  where
    clientId :: ClientId
    clientId = optionsClientId options

    fresh :: Engine
    fresh = defaultEngine {engineVersion = optionsVersion options}

    restore :: Snapshot -> IO Engine
    restore snap = do
      requests <-
        atomically (replicateM (snapshotFlowCount snap) (RequestId <$> stateTVar next (\n -> (n, n + 1))))
      restoredAt <- MonoTime <$> getMonotonicTimeNSec
      pure (restoreSession (optionsVersion options) requests restoredAt snap)

persistSession :: Client -> Engine -> IO ()
persistSession client engine =
  forM_ (clientSessionStore client) \store ->
    forM_ (sessionClientId session) \clientId -> do
      now <- nowSeconds
      let action :: IO ()
          action
            | sessionAccepted session =
                maybe
                  (sessionDelete store clientId)
                  (sessionSave store clientId)
                  (snapshotSession now engine)
            | sessionExists session = pure ()
            | otherwise = sessionDelete store clientId
      _ <- try action :: IO (Either SomeException ())
      pure ()
  where
    session :: SessionState
    session = engineSession engine

sameSession :: ConnectOptions -> Engine -> Bool
sameSession options engine =
  nullClientId (optionsClientId options)
    || Just (optionsClientId options) == sessionClientId (engineSession engine)

resumedOptions :: ConnectOptions -> Engine -> ConnectOptions
resumedOptions options engine
  | nullClientId (optionsClientId options) =
      options {optionsClientId = fromMaybe (optionsClientId options) (sessionClientId (engineSession engine))}
  | otherwise = options
