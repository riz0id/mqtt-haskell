-- | A Mosquitto broker for the integration suite. The suite starts the broker
-- itself, from the binary named by the environment variable
-- 'brokerVariable', on a fixed local port with a temporary configuration.
module Integration.Broker
  ( -- * Broker
    Broker (..),
    brokerVariable,
    lookupMosquitto,
    brokerHost,
    brokerPort,
    brokerInflight,
    brokerTopicAliasMaximum,
    startBroker,
    stopBroker
  )
where

import Control.Concurrent (threadDelay)
import Control.Exception (IOException, bracketOnError, throwIO, try)
import Control.Monad (void)
import System.Directory
  ( createDirectoryIfMissing,
    getTemporaryDirectory,
    removeDirectoryRecursive
  )
import System.Environment (lookupEnv)
import System.Process
  ( ProcessHandle,
    StdStream (..),
    createProcess,
    getProcessExitCode,
    proc,
    std_in,
    terminateProcess,
    waitForProcess
  )

import Network.MQTT (Transport (..), tcpTransport)

-- Broker ----------------------------------------------------------------------

-- | A running broker started by the suite.
data Broker = Broker
  { brokerProcess :: ProcessHandle
    -- ^ the Mosquitto process
  , brokerDirectory :: FilePath
    -- ^ temporary directory holding the configuration and the broker log
  }

-- | The environment variable that gates the suite. Its value is the full path
-- to the @mosquitto@ binary. When it is unset or empty, every integration
-- test is skipped.
brokerVariable :: String
brokerVariable = "MQTT_MOSQUITTO"

-- | The path to the @mosquitto@ binary, if 'brokerVariable' is set.
lookupMosquitto :: IO (Maybe FilePath)
lookupMosquitto = do
  value <- lookupEnv brokerVariable
  pure $ case value of
    Just path | not (null path) -> Just path
    _ -> Nothing

-- | The broker listens on the loopback interface only.
brokerHost :: String
brokerHost = "127.0.0.1"

-- | A fixed port, away from the standard 1883 so a system broker does not
-- interfere.
brokerPort :: Int
brokerPort = 18883

-- | The broker's @max_inflight_messages@: at most this many outgoing QoS 1 and
-- 2 messages in flight per client. Mosquitto also sends it to 5.0 clients as
-- the CONNACK Receive Maximum (v5 §3.2.2.3.3). A global option
-- (mosquitto.conf(5)).
brokerInflight :: Int
brokerInflight = 3

-- | The broker's @max_topic_alias@: the Topic Alias Maximum Mosquitto sends in
-- a 5.0 CONNACK (v5 §3.2.2.3.8). A per-listener option, so it follows the
-- @listener@ line (mosquitto.conf(5)).
brokerTopicAliasMaximum :: Int
brokerTopicAliasMaximum = 4

-- | Write a temporary configuration, start Mosquitto with it, and wait until
-- the port accepts connections. Stops the broker again if the wait fails.
-- Fails at once if something already accepts connections on the port, such
-- as a broker left over from an earlier run, since the suite would otherwise
-- test that one instead.
startBroker :: FilePath -> IO Broker
startBroker mosquitto = do
  portInUse
  temporary <- getTemporaryDirectory
  let directory = temporary ++ "/mqtt-haskell-integration-" ++ show brokerPort
      config = directory ++ "/mosquitto.conf"
  createDirectoryIfMissing True directory
  writeFile config $
    unlines
      [ "max_inflight_messages " ++ show brokerInflight,
        "listener " ++ show brokerPort ++ " " ++ brokerHost,
        "max_topic_alias " ++ show brokerTopicAliasMaximum,
        "allow_anonymous true",
        "persistence false",
        "log_dest file " ++ directory ++ "/mosquitto.log"
      ]
  bracketOnError
    (spawn config)
    (\handle -> stopBroker (Broker handle directory))
    ( \handle -> do
        waitForPort handle attempts
        pure (Broker handle directory)
    )
  where
    spawn config = do
      (_, _, _, handle) <-
        createProcess (proc mosquitto ["-c", config]) {std_in = NoStream}
      pure handle

    attempts = 50 :: Int

-- | Fail if a TCP connection to 'brokerPort' can already be opened.
portInUse :: IO ()
portInUse = do
  opened <- tcpTransport brokerHost (show brokerPort)
  case opened of
    Left _ -> pure ()
    Right transport -> do
      transportClose transport
      throwIO
        ( userError
            ( "port " ++ show brokerPort ++ " already accepts connections; "
                ++ "stop the process listening there (a leftover mosquitto?)"
            )
        )

-- | Try to open a TCP connection to the broker every 100 ms, at most the given
-- number of times. Fails if the broker exits first, for example because the
-- port is taken.
waitForPort :: ProcessHandle -> Int -> IO ()
waitForPort handle remaining = do
  exited <- getProcessExitCode handle
  case exited of
    Just code -> ioError (userError ("mosquitto exited at startup: " ++ show code))
    Nothing -> do
      opened <- tcpTransport brokerHost (show brokerPort)
      case opened of
        Right transport -> transportClose transport
        Left err
          | remaining <= 1 ->
              throwIO (userError ("mosquitto did not accept connections: " ++ show err))
          | otherwise -> do
              threadDelay 100000
              waitForPort handle (remaining - 1)

-- | Stop the broker, wait for the process to exit, and remove its directory.
stopBroker :: Broker -> IO ()
stopBroker broker = do
  terminateProcess (brokerProcess broker)
  void (waitForProcess (brokerProcess broker))
  void (try (removeDirectoryRecursive (brokerDirectory broker)) :: IO (Either IOException ()))
