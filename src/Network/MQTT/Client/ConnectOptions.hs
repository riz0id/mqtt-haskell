module Network.MQTT.Client.ConnectOptions
  (
    SessionPolicy (..),
    AuthHandler,
    Transport (..),
    ConnectOptions (..),
  )
where

import Data.ByteString (ByteString)
import Data.Text (Text)
import Data.Time.Clock (DiffTime)
import Data.Word (Word32)

import Network.MQTT.Core (ClientId, ProtocolVersion)
import Network.MQTT.Message (Message)
import Network.MQTT.Topic (TopicName)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.Connect (ConnectProperties, WillProperties)
import Network.MQTT.Property (KeepAlive (..), ReceiveMaximum)
import Network.MQTT.Session (SessionFailure, SessionStore (..))

data SessionPolicy
  = CleanSession
  | PersistentSession Word32
  deriving stock (Eq, Show)

type AuthHandler = Auth -> IO Auth

-- | The connection the client reads and writes. An exception from any of the
-- three ends the connection with 'Network.MQTT.Engine.Output.ClosedTransport'.
-- That carries an 'IOError': an exception of another type is reported as a
-- 'userError' with the exception's message.
data Transport = Transport
  { transportSend :: ByteString -> IO ()
  , transportRecv :: Int -> IO ByteString
  , transportClose :: IO ()
  }

data ConnectOptions = ConnectOptions
  { optionsVersion :: ProtocolVersion
  , optionsClientId :: ClientId
  , optionsKeepAlive :: KeepAlive
  , optionsSession :: SessionPolicy
  , optionsWill :: Maybe (Message TopicName WillProperties)
  , optionsUserName :: Maybe Text
  , optionsPassword :: Maybe ByteString
  , optionsProperties :: ConnectProperties
    -- ^ for MQTT 5.0, the Session Expiry Interval and Receive Maximum are set
    -- from 'optionsSession' and 'optionsDeliveryCapacity', so any value given
    -- here for them is replaced
  , optionsDeliveryCapacity :: ReceiveMaximum
  , optionsPingTimeout :: Maybe DiffTime
    -- ^ how long to wait for PINGRESP. 'Nothing', or zero or less, is 30 s.
  , optionsConnectTimeout :: Maybe DiffTime
    -- ^ how long to wait for CONNACK. 'Nothing', or zero or less, is 30 s.
  , optionsPayloadFormatCheck :: Bool
  , optionsAuth :: Maybe AuthHandler
  , optionsTransport :: Transport
  , optionsSessionStore :: Maybe SessionStore
  , optionsSessionFailure :: SessionFailure -> IO ()
    -- ^ called when 'optionsSessionStore' throws, or holds a session that
    -- cannot be resumed. The connection goes on without the stored session.
    -- An exception this throws is dropped.
  }
