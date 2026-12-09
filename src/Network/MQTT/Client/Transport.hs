module Network.MQTT.Client.Transport
  (
    tcpTransport,
    closeQuietly
  )
where

import Control.Concurrent.Async (async, wait)
import Control.Exception (bracketOnError)
import Control.Exception.Safe (tryAny)
import Control.Monad (void)
import Network.Socket (HostName, ServiceName)
import Network.Socket qualified as Socket
import Network.Socket.ByteString qualified as SocketBytes
import System.IO.Error (tryIOError)

import Network.MQTT.Client.ConnectOptions (Transport (..))

--------------------------------------------------------------------------------

tcpTransport :: HostName -> ServiceName -> IO (Either IOError Transport)
tcpTransport host service =
  tryIOError do
    addresses <- wait =<< async resolve
    openFirst addresses
  where
    -- The lookup is a foreign call, which an exception does not interrupt. It
    -- runs in a thread of its own, so that a caller's timeout ends the wait
    -- for it and leaves the lookup to finish by itself.
    resolve :: IO [Socket.AddrInfo]
    resolve = Socket.getAddrInfo (Just hints) (Just host) (Just service)

    hints :: Socket.AddrInfo
    hints = Socket.defaultHints {Socket.addrSocketType = Socket.Stream}

    openFirst :: [Socket.AddrInfo] -> IO Transport
    openFirst [] = ioError (userError ("Network.MQTT.Client.tcpTransport: no address for " ++ host))
    openFirst (address : others) = do
      opened <- tryIOError (open address)
      case opened of
        Right socket -> pure (socketTransport socket)
        Left err
          | null others -> ioError err
          | otherwise -> openFirst others

    open :: Socket.AddrInfo -> IO Socket.Socket
    open address =
      bracketOnError (Socket.openSocket address) Socket.close \socket -> do
        Socket.setSocketOption socket Socket.NoDelay 1
        Socket.connect socket (Socket.addrAddress address)
        pure socket

    socketTransport :: Socket.Socket -> Transport
    socketTransport socket =
      Transport
        { transportSend = SocketBytes.sendAll socket
        , transportRecv = SocketBytes.recv socket
        , transportClose = Socket.close socket
        }

closeQuietly :: Transport -> IO ()
closeQuietly transport = void (tryAny (transportClose transport))
