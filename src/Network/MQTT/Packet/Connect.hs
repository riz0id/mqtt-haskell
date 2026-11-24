module Network.MQTT.Packet.Connect
  ( -- * Connect
    Connect (..)
  )
where

import Data.ByteString (ByteString)
import Data.Text (Text)
import Data.Word (Word16)

import Network.MQTT.ClientId (ClientId)
import Network.MQTT.Message (Message)
import Network.MQTT.Property (Properties)
import Network.MQTT.ProtocolVersion (ProtocolVersion)

-- Connect ---------------------------------------------------------------------

-- | CONNECT (v3 §3.1; v5 §3.1).
data Connect = Connect
  { connectVersion :: ProtocolVersion
    -- ^ protocol version the packet is encoded for
  , connectCleanStart :: Bool
    -- ^ MQTT 3.1.1 calls this CleanSession
  , connectKeepAlive :: Word16
    -- ^ seconds; 0 disables keep-alive
  , connectClientId :: ClientId
    -- ^ client identifier; may be empty in MQTT 5.0
  , connectWill :: Maybe Message
    -- ^ Will message, published by the server if the connection ends abnormally
  , connectUserName :: Maybe Text
    -- ^ user name, if the client supplies one
  , connectPassword :: Maybe ByteString
    -- ^ password, if the client supplies one
  , connectProperties :: Properties
    -- ^ MQTT 5.0 properties; must be empty for MQTT 3.1.1
  }
  deriving stock (Eq, Show)
