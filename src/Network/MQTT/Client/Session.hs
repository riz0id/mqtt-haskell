module Network.MQTT.Client.Session
  (
    startingEngine,
    persistSession,
    storeAction,
    reportFailure,
    sameSession,
    resumedOptions
  )
where

import Control.Exception (SomeException, try)
import Control.Exception.Safe (tryAny)
import Control.Monad (forM_, join, void)
import Data.ByteString (ByteString)
import Data.Maybe (fromMaybe)
import Nanotime (currentTime)

import Network.MQTT.Client.ConnectOptions (ConnectOptions (..),
                                           SessionPolicy (..))
import Network.MQTT.Client.Internal (Client (..), clientSessionStore)
import Network.MQTT.Core (ClientId, nullClientId)
import Network.MQTT.Engine (Engine (..), SessionState (..), Snapshot (..),
                            defaultEngine, restoredEngine, snapshot)
import Network.MQTT.Session (SessionFailure (..), SessionStore (..),
                             decodeSnapshot, encodeSnapshot, nowSeconds)

--------------------------------------------------------------------------------

-- | The engine a connect starts from: the stored session of a persistent
-- connect, if the store has one that can be resumed, and otherwise a fresh
-- one. A store that throws, and a stored session that cannot be resumed, are
-- reported to 'optionsSessionFailure'.
startingEngine :: ConnectOptions -> IO Engine
startingEngine options
  | Just store <- optionsSessionStore options
  , not (nullClientId clientId) =
      case optionsSession options of
        CleanSession -> do
          _ <- storeAction options SessionDeleteFailed (sessionDelete store clientId)
          pure fresh
        PersistentSession _ -> do
          stored <- storeAction options SessionLoadFailed (sessionLoad store clientId)
          now <- nowSeconds
          case decodeSnapshot now (optionsVersion options) <$> join stored of
            Nothing -> pure fresh
            Just (Left err) -> fresh <$ reportFailure options (SessionRejected err)
            Just (Right snap)
              | snapshotClientId snap == clientId -> restore snap
              | otherwise -> fresh <$ reportFailure options (SessionForOtherClient (snapshotClientId snap))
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
-- is sent. A store that throws is reported to 'optionsSessionFailure'.
persistSession :: Client -> Engine -> IO ()
persistSession client engine =
  forM_ (clientSessionStore client) \store ->
    forM_ (sessionClientId session) \clientId -> do
      now <- nowSeconds
      let action :: IO ()
          action
            | sessionAccepted session =
                maybe
                  (delete store clientId)
                  (save store clientId)
                  (snapshot engine >>= encodeSnapshot now (engineVersion engine))
            | CleanSession <- optionsSession options = delete store clientId
            | otherwise = pure ()
      _ <- try action :: IO (Either SomeException ())
      pure ()
  where
    session :: SessionState
    session = engineSession engine

    options :: ConnectOptions
    options = clientOptions client

    save :: SessionStore -> ClientId -> ByteString -> IO ()
    save store clientId bytes = void (storeAction options SessionSaveFailed (sessionSave store clientId bytes))

    delete :: SessionStore -> ClientId -> IO ()
    delete store clientId = void (storeAction options SessionDeleteFailed (sessionDelete store clientId))

-- | Run an action of the session store. An exception it throws is reported
-- to 'optionsSessionFailure', and gives 'Nothing'.
storeAction :: ConnectOptions -> (SomeException -> SessionFailure) -> IO a -> IO (Maybe a)
storeAction options failed action = do
  result <- tryAny action
  case result of
    Left err    -> Nothing <$ reportFailure options (failed err)
    Right value -> pure (Just value)

-- | Tell the application of a session failure. What its hook throws is
-- dropped.
reportFailure :: ConnectOptions -> SessionFailure -> IO ()
reportFailure options failure = void (tryAny (optionsSessionFailure options failure))

sameSession :: ConnectOptions -> Engine -> Bool
sameSession options engine =
  nullClientId (optionsClientId options)
    || Just (optionsClientId options) == sessionClientId (engineSession engine)

resumedOptions :: ConnectOptions -> Engine -> ConnectOptions
resumedOptions options engine
  | nullClientId (optionsClientId options) =
      options {optionsClientId = fromMaybe (optionsClientId options) (sessionClientId (engineSession engine))}
  | otherwise = options
