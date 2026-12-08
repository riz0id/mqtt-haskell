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
import Data.Text qualified as Text
import Data.Word (Word64)
import GHC.Clock (getMonotonicTimeNSec)

import Network.MQTT.Client.ConnectOptions (ConnectOptions (..), SessionPolicy (..))
import Network.MQTT.Client.Internal (Client (..))
import Network.MQTT.ClientId (ClientId (..))
import Network.MQTT.Engine (Engine (..), newEngine)
import Network.MQTT.Engine.MonoTime (MonoTime (..))
import Network.MQTT.Engine.RequestId (RequestId (..))
import Network.MQTT.Session (Snapshot (..), SessionStore (..), loadSession, nowSeconds, restoreSession, snapshotFlowCount, snapshotSession)

--------------------------------------------------------------------------------

startingEngine :: ConnectOptions -> TVar Word64 -> IO Engine
startingEngine options next =
  case optionsSessionStore options of
    Just store
      | not (Text.null (getClientId clientId)) ->
          case optionsSession options of
            CleanSession -> do
              sessionDelete store clientId
              pure fresh
            PersistentSession _ -> do
              stored <- sessionLoad store clientId
              now <- nowSeconds
              case stored >>= loadSession now (optionsVersion options) of
                Just snap | snapshotClientId snap == clientId -> do
                  requests <-
                    atomically (replicateM (snapshotFlowCount snap) (RequestId <$> stateTVar next (\n -> (n, n + 1))))
                  restoredAt <- MonoTime <$> getMonotonicTimeNSec
                  pure (restoreSession (optionsVersion options) requests restoredAt snap)
                _ -> pure fresh
    _ -> pure fresh
  where
    clientId :: ClientId
    clientId = optionsClientId options

    fresh :: Engine
    fresh = newEngine (optionsVersion options)

persistSession :: Client -> Engine -> IO ()
persistSession client engine =
  forM_ (clientSessionStore client) \store ->
    forM_ (engineSessionClientId engine) \clientId -> do
      now <- nowSeconds
      let action :: IO ()
          action
            | engineAccepted engine =
                maybe
                  (sessionDelete store clientId)
                  (sessionSave store clientId)
                  (snapshotSession now engine)
            | engineHasSession engine = pure ()
            | otherwise = sessionDelete store clientId
      _ <- try action :: IO (Either SomeException ())
      pure ()

sameSession :: ConnectOptions -> Engine -> Bool
sameSession options engine =
  Text.null (getClientId (optionsClientId options))
    || Just (optionsClientId options) == engineSessionClientId engine

resumedOptions :: ConnectOptions -> Engine -> ConnectOptions
resumedOptions options engine
  | Text.null (getClientId (optionsClientId options)) =
      options {optionsClientId = fromMaybe (optionsClientId options) (engineSessionClientId engine)}
  | otherwise = options
