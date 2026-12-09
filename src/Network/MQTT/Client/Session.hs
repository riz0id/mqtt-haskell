module Network.MQTT.Client.Session
  (
    startingEngine,
    persistSession,
    sameSession,
    resumedOptions
  )
where

import Control.Exception (SomeException, try)
import Control.Monad (forM_)
import Data.Maybe (fromMaybe)
import Nanotime (currentTime)

import Network.MQTT.Client.ConnectOptions (ConnectOptions (..), SessionPolicy (..))
import Network.MQTT.Client.Internal (Client (..), clientSessionStore)
import Network.MQTT.Core (ClientId, nullClientId)
import Network.MQTT.Engine (Engine (..), SessionState (..), Snapshot (..), defaultEngine, restoredEngine, snapshot)
import Network.MQTT.Session (SessionStore (..), decodeSnapshot, encodeSnapshot, nowSeconds)

--------------------------------------------------------------------------------

startingEngine :: ConnectOptions -> IO Engine
startingEngine options
  | Just store <- optionsSessionStore options
  , not (nullClientId clientId) =
      case optionsSession options of
        CleanSession -> do
          sessionDelete store clientId
          pure fresh
        PersistentSession _ -> do
          stored <- sessionLoad store clientId
          now <- nowSeconds
          case stored >>= decodeSnapshot now (optionsVersion options) of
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
      restoredAt <- currentTime
      pure (restoredEngine (optionsVersion options) restoredAt snap)

-- | Write the session of a connection that has ended to the store. A
-- connection that was never accepted ends nothing: what is stored stays as it
-- was, unless its CONNECT was a clean one, which discards the session when it
-- is sent.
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
                  (snapshot engine >>= encodeSnapshot now (engineVersion engine))
            | CleanSession <- optionsSession (clientOptions client) = sessionDelete store clientId
            | otherwise = pure ()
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
