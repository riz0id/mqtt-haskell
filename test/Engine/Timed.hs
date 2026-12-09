-- | Engine inputs as the engine tests write them, with the time on the tick.
--
-- 'Engine.step' takes the time of every input. A test run keeps its clock in
-- the engine: only a 'Tick' moves it, and every other input is stepped at the
-- time it shows, as in a runtime that reads the clock only when it ticks.
module Engine.Timed
  ( Input (..),
    step,
    stepAt
  )
where

import Data.Text (Text)
import Nanotime (MonoTime)

import Network.MQTT.Codec (DecodeError)
import Network.MQTT.Core (PacketId)
import Network.MQTT.Engine (Engine (..))
import Network.MQTT.Engine qualified as Engine
import Network.MQTT.Engine.Config (Config)
import Network.MQTT.Engine.Input (Command)
import Network.MQTT.Engine.Input qualified as Engine
import Network.MQTT.Engine.Output (Output)
import Network.MQTT.Packet (Packet)
import Network.MQTT.Packet.Auth (Auth)

-- | An input of a test run. Every constructor but 'Tick' is the engine's.
data Input
  = Command Command
  | Received Packet
  | Malformed DecodeError
  | Tick MonoTime
    -- ^ move the clock to this time, and tick the engine there
  | TransportFailed IOError
  | Enqueued PacketId
  | AuthAnswer Auth
  | AuthFailed Text
  | Oversized
  | ReadPaused
  | ReadResumed
  deriving stock (Eq, Show)

-- | Step the engine with this input, at the time of the input if it is a
-- 'Tick' and at the time of the step before it otherwise.
step :: Config -> Input -> Engine -> (Engine, [Output])
step config input engine = stepAt config now input engine
  where
    now :: MonoTime
    now =
      case input of
        Tick time -> time
        _ -> engineClock engine

-- | Step the engine with this input at this time, whatever its clock shows.
stepAt :: Config -> MonoTime -> Input -> Engine -> (Engine, [Output])
stepAt config now input = Engine.step config now (engineInput input)

engineInput :: Input -> Engine.Input
engineInput input =
  case input of
    Command command -> Engine.Command command
    Received packet -> Engine.Received packet
    Malformed err -> Engine.Malformed err
    Tick _ -> Engine.Tick
    TransportFailed err -> Engine.TransportFailed err
    Enqueued packetId -> Engine.Enqueued packetId
    AuthAnswer answer -> Engine.AuthAnswer answer
    AuthFailed detail -> Engine.AuthFailed detail
    Oversized -> Engine.Oversized
    ReadPaused -> Engine.ReadPaused
    ReadResumed -> Engine.ReadResumed
