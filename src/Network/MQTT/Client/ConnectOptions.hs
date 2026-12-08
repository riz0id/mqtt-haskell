module Network.MQTT.Client.ConnectOptions
  (
    SessionPolicy (..),
    AuthHandler,
    Transport (..),
    ConnectOptions (..)
  )
where

import Data.ByteString (ByteString)
import Data.Text (Text)
import Data.Word (Word16, Word32, Word64)

import Network.MQTT.ClientId (ClientId)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.Connect (ConnectProperties, WillProperties)
import Network.MQTT.ProtocolVersion (ProtocolVersion)
import Network.MQTT.Session (SessionStore (..))

data SessionPolicy
  = CleanSession
  | PersistentSession Word32
  deriving stock (Eq, Show)

type AuthHandler = Auth -> IO Auth

data Transport = Transport
  { transportSend :: ByteString -> IO ()
  , transportRecv :: Int -> IO ByteString
  , transportClose :: IO ()
  }

data ConnectOptions = ConnectOptions
  { optionsVersion :: ProtocolVersion
  , optionsClientId :: ClientId
  , optionsKeepAlive :: Word16
  , optionsSession :: SessionPolicy
  , optionsWill :: Maybe (Message WillProperties)
  , optionsUserName :: Maybe Text
  , optionsPassword :: Maybe ByteString
  , optionsProperties :: ConnectProperties
  , optionsDeliveryCapacity :: Int
  , optionsPingTimeout :: Word64
  , optionsConnectTimeout :: Maybe Word64
  , optionsPayloadFormatCheck :: Bool
  , optionsAuth :: Maybe AuthHandler
  , optionsTransport :: Transport
  , optionsSessionStore :: Maybe SessionStore
  }
