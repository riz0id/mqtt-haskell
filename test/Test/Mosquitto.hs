-- | A Mosquitto broker for the broker tests. The tests start the broker
-- themselves, from the binary named by the environment variable
-- 'brokerVariable', on a fixed local port with a temporary configuration.
module Test.Mosquitto
  ( -- * Gate
    withMosquitto,
    brokerVariable,
    lookupMosquitto,
    -- * Broker
    Broker (..),
    brokerHost,
    brokerPort,
    brokerInflight,
    brokerTopicAliasMaximum,
    startBroker,
    stopBroker,
    openTransport,
  )
where

import Control.Concurrent (threadDelay)
import Control.DeepSeq (NFData (..), rwhnf)
import Control.Exception (IOException, bracketOnError, throwIO, try)
import Control.Monad (void)
import GHC.Generics (Generic)
import System.Directory (createDirectoryIfMissing, getTemporaryDirectory,
                         removeDirectoryRecursive)
import System.Environment (lookupEnv)
import System.IO (hPutStrLn, stderr)
import System.Process (ProcessHandle, StdStream (..), createProcess,
                       getProcessExitCode, proc, std_in, terminateProcess,
                       waitForProcess)
import Test.Tasty (TestName, TestTree, testGroup, withResource)

import Network.MQTT (Transport (..), tcpTransport)

-- Gate ------------------------------------------------------------------------

-- | A group of tests that share one broker, started before the first of them
-- and stopped after the last. When 'brokerVariable' is unset the group is
-- empty, its name says why, and a notice goes to stderr; nothing is counted
-- as a pass.
withMosquitto :: TestName -> [TestTree] -> IO TestTree
withMosquitto name trees = do
  mosquitto <- lookupMosquitto
  case mosquitto of
    Nothing -> testGroup (name <> " (SKIPPED: " <> skipped <> ")") [] <$ hPutStrLn stderr skipped
    Just path -> pure (withResource (startBroker path) stopBroker (const (testGroup name trees)))
  where
    skipped :: String
    skipped = brokerVariable <> " is unset, so every broker test is skipped"

-- | The environment variable that gates the broker tests. Its value is the
-- full path to the @mosquitto@ binary.
brokerVariable :: String
brokerVariable = "MQTT_MOSQUITTO"

-- | The path to the @mosquitto@ binary, if 'brokerVariable' is set and not
-- empty.
lookupMosquitto :: IO (Maybe FilePath)
lookupMosquitto = nonEmpty <$> lookupEnv brokerVariable
  where
    nonEmpty :: Maybe String -> Maybe FilePath
    nonEmpty (Just path) | not (null path) = Just path
    nonEmpty _ = Nothing

-- Broker ----------------------------------------------------------------------

-- | A running broker.
data Broker = Broker
  { -- | The Mosquitto process.
    brokerProcess   :: ProcessHandle,
    -- | The temporary directory holding the configuration and the broker log.
    brokerDirectory :: FilePath
  }
  deriving stock (Generic)

-- | 'ProcessHandle' has no 'NFData' instance, so only its WHNF is forced.
instance NFData Broker where
  rnf broker = rwhnf (brokerProcess broker) `seq` rnf (brokerDirectory broker)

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
-- as a broker left over from an earlier run, since the tests would otherwise
-- run against that one instead.
startBroker :: FilePath -> IO Broker
startBroker mosquitto = do
  portInUse
  directory <- (<> "/mqtt-haskell-integration-" <> show brokerPort) <$> getTemporaryDirectory
  createDirectoryIfMissing True directory
  writeFile (configIn directory) $
    unlines
      [ "max_inflight_messages " <> show brokerInflight,
        "listener " <> show brokerPort <> " " <> brokerHost,
        "max_topic_alias " <> show brokerTopicAliasMaximum,
        "allow_anonymous true",
        "persistence false",
        "log_dest file " <> directory <> "/mosquitto.log"
      ]
  bracketOnError
    (spawn (configIn directory))
    (\handle -> stopBroker (Broker handle directory))
    \handle -> Broker handle directory <$ waitForPort handle attempts
  where
    configIn :: FilePath -> FilePath
    configIn directory = directory <> "/mosquitto.conf"

    spawn :: FilePath -> IO ProcessHandle
    spawn config = do
      (_, _, _, handle) <- createProcess (proc mosquitto ["-c", config]) {std_in = NoStream}
      pure handle

    attempts :: Int
    attempts = 50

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
            ( "port " <> show brokerPort <> " already accepts connections; "
                <> "stop the process listening there (a leftover mosquitto?)"
            )
        )

-- | Try to open a TCP connection to the broker every 100 ms, at most the given
-- number of times. Fails if the broker exits first, for example because the
-- port is taken.
waitForPort :: ProcessHandle -> Int -> IO ()
waitForPort handle remaining = do
  exited <- getProcessExitCode handle
  case exited of
    Just code -> ioError (userError ("mosquitto exited at startup: " <> show code))
    Nothing -> do
      opened <- tcpTransport brokerHost (show brokerPort)
      case opened of
        Right transport -> transportClose transport
        Left err
          | remaining <= 1 -> throwIO (userError ("mosquitto did not accept connections: " <> show err))
          | otherwise -> threadDelay 100000 >> waitForPort handle (remaining - 1)

-- | Stop the broker, wait for the process to exit, and remove its directory.
stopBroker :: Broker -> IO ()
stopBroker broker = do
  terminateProcess (brokerProcess broker)
  void (waitForProcess (brokerProcess broker))
  void (try (removeDirectoryRecursive (brokerDirectory broker)) :: IO (Either IOException ()))

-- | A TCP transport to the broker, or an exception saying why there is none.
openTransport :: IO Transport
openTransport = do
  opened <- tcpTransport brokerHost (show brokerPort)
  either (\err -> ioError (userError ("tcpTransport: " <> show err))) pure opened
