module Network.MQTT.Client.ConnectOptions
  ( -- * SessionPolicy
    SessionPolicy (..),
    -- * AuthHandler
    AuthHandler,
    -- * Transport
    Transport (..),
    -- * ConnectOptions
    ConnectOptions (..)
  )
where

import Data.ByteString (ByteString)
import Data.Text (Text)
import Data.Word (Word16, Word32, Word64)

import Network.MQTT.ClientId (ClientId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Property (Properties)
import Network.MQTT.ProtocolVersion (ProtocolVersion)
import Network.MQTT.Session (SessionStore (..))

-- SessionPolicy ---------------------------------------------------------------

-- | How session state is kept across connections.
data SessionPolicy
  = CleanSession
    -- ^ discard session state on disconnect
  | PersistentSession Word32
    -- ^ keep session state for this many seconds; MQTT 3.1.1 uses 0xFFFFFFFF
  deriving stock (Eq, Show)

-- AuthHandler -----------------------------------------------------------------

-- | Answers an AUTH challenge from the server with the client's response (v5 §4.12).
type AuthHandler = Auth -> IO Auth

-- Transport -------------------------------------------------------------------

-- | The byte stream the client runs over. TCP and TLS both fit this shape.
data Transport = Transport
  { transportSend :: ByteString -> IO ()
    -- ^ write all of the bytes
  , transportRecv :: Int -> IO ByteString
    -- ^ read up to n bytes; an empty result means the peer closed
  , transportClose :: IO ()
    -- ^ close the stream; safe to call more than once
  }

-- ConnectOptions --------------------------------------------------------------

-- | Everything needed to open a connection.
data ConnectOptions = ConnectOptions
  { optionsVersion :: ProtocolVersion
    -- ^ protocol version to speak
  , optionsClientId :: ClientId
    -- ^ client identifier; empty asks the server to assign one (MQTT 5.0)
  , optionsKeepAlive :: Word16
    -- ^ keep-alive in seconds; 0 disables it
  , optionsSession :: SessionPolicy
    -- ^ whether session state survives a disconnect
  , optionsWill :: Maybe Message
    -- ^ Will message
  , optionsUserName :: Maybe Text
    -- ^ user name, if any
  , optionsPassword :: Maybe ByteString
    -- ^ password, if any
  , optionsProperties :: Properties
    -- ^ MQTT 5.0 CONNECT properties; must be empty for MQTT 3.1.1
  , optionsDeliveryCapacity :: Int
    -- ^ size of the inbound delivery queue; advertised as Receive Maximum
  , optionsPingTimeout :: Word64
    -- ^ nanoseconds to wait for PINGRESP after a PINGREQ before closing the
    -- connection (plan §8: undefined timeouts are configurable). The value 0
    -- selects the default of 30 seconds (30,000,000,000 ns).
  , optionsConnectTimeout :: Maybe Word64
    -- ^ nanoseconds to wait for CONNACK after sending CONNECT; when none
    -- arrives in time, 'Network.MQTT.Client.connect' fails with
    -- 'Network.MQTT.Client.ConnectTimeout' (plan §8: undefined timeouts are
    -- configurable). 'Nothing' selects the default of 30 seconds
    -- (30,000,000,000 ns).
  , optionsPayloadFormatCheck :: Bool
    -- ^ validate payloads flagged as UTF-8
  , optionsAuth :: Maybe AuthHandler
    -- ^ answers AUTH challenges (MQTT 5.0)
  , optionsTransport :: Transport
    -- ^ the byte stream to run over
  , optionsSessionStore :: Maybe SessionStore
    -- ^ where a session is kept between connections and processes. With a
    -- store, a session that outlives its connection is written when the
    -- connection ends, and a 'PersistentSession' connect with a ClientId
    -- resumes the stored one. 'Nothing' keeps sessions in memory only (see
    -- "Network.MQTT.Session")
  }
