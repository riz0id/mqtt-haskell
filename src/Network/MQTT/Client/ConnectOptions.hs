module Network.MQTT.Client.ConnectOptions
  (
    SessionPolicy (..),
    AuthHandler,
    Transport (..),
    ConnectOptions (..),
    connectOptions,
  )
where

import Control.DeepSeq (NFData (..), rwhnf)
import Data.ByteString (ByteString)
import Data.Data (Data)
import Data.Default (def)
import Data.Text (Text)
import Data.Time.Clock (DiffTime)
import Data.Word (Word32)

import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)
import Network.MQTT.Core (ClientId, ProtocolVersion)
import Network.MQTT.Message (Message)
import Network.MQTT.Packet.Auth (Auth)
import Network.MQTT.Packet.Connect (ConnectProperties, WillProperties)
import Network.MQTT.Property (KeepAlive (..), ReceiveMaximum)
import Network.MQTT.Session (SessionFailure, SessionStore (..))
import Network.MQTT.Topic (Topic)

data SessionPolicy
  = CleanSession
  | PersistentSession Word32
  deriving stock (Data, Eq, Generic, Lift, Ord, Read, Show)
  deriving anyclass (NFData)

type AuthHandler = Auth -> IO Auth

-- | The connection the client reads and writes. An exception from any of the
-- three ends the connection with 'Network.MQTT.Engine.Output.ClosedTransport'.
-- That carries an 'IOError': an exception of another type is reported as a
-- 'userError' with the exception's message.
--
-- The bytes given to 'transportSend' are valid only until it returns: the
-- client writes its next batch into the same memory. A transport that keeps
-- them, to send later or to record them, must copy them with
-- 'Data.ByteString.copy'.
--
-- 'transportRecv' returns at most the number of bytes it is asked for, and no
-- bytes when the peer has closed the connection.
data Transport = Transport
  { transportSend  :: ByteString -> IO ()
  , transportRecv  :: Int -> IO ByteString
  , transportClose :: IO ()
  }
  deriving stock (Generic)

-- | The fields are functions, which have no normal form beyond WHNF.
instance NFData Transport where
  rnf = rwhnf

data ConnectOptions = ConnectOptions
  { optionsVersion            :: ProtocolVersion
  , optionsClientId           :: ClientId
  , optionsKeepAlive          :: KeepAlive
  , optionsSession            :: SessionPolicy
  , optionsWill               :: Maybe (Message Topic WillProperties)
  , optionsUserName           :: Maybe Text
  , optionsPassword           :: Maybe ByteString
  , optionsProperties         :: ConnectProperties
    -- ^ for MQTT 5.0, the Session Expiry Interval and Receive Maximum are set
    -- from 'optionsSession' and 'optionsDeliveryCapacity', so any value given
    -- here for them is replaced
  , optionsDeliveryCapacity   :: ReceiveMaximum
  , optionsPingTimeout        :: Maybe DiffTime
    -- ^ how long to wait for PINGRESP. 'Nothing', or zero or less, is 30 s.
  , optionsConnectTimeout     :: Maybe DiffTime
    -- ^ how long to wait for CONNACK. 'Nothing', or zero or less, is 30 s.
  , optionsPayloadFormatCheck :: Bool
  , optionsAuth               :: Maybe AuthHandler
  , optionsTransport          :: Transport
  , optionsSessionStore       :: Maybe SessionStore
  , optionsSessionFailure     :: SessionFailure -> IO ()
    -- ^ called when 'optionsSessionStore' throws, or holds a session that
    -- cannot be resumed. The connection goes on without the stored session.
    -- An exception this throws is dropped.
  }
  deriving stock (Generic)

-- | The fields include functions, which have no normal form beyond WHNF.
instance NFData ConnectOptions where
  rnf = rwhnf

-- | Options with the defaults of a clean session with no Will, no
-- authentication and no session store, for this protocol version, ClientId
-- and transport. Record update sets anything else.
--
-- @since 1.0.0
connectOptions :: ProtocolVersion -> ClientId -> Transport -> ConnectOptions
connectOptions version clientId transport =
  ConnectOptions
    { optionsVersion = version,
      optionsClientId = clientId,
      optionsKeepAlive = KeepAliveDisabled,
      optionsSession = CleanSession,
      optionsWill = Nothing,
      optionsUserName = Nothing,
      optionsPassword = Nothing,
      optionsProperties = def,
      optionsDeliveryCapacity = def,
      optionsPingTimeout = Nothing,
      optionsConnectTimeout = Nothing,
      optionsPayloadFormatCheck = False,
      optionsAuth = Nothing,
      optionsTransport = transport,
      optionsSessionStore = Nothing,
      optionsSessionFailure = const (pure ())
    }
