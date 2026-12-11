{-# OPTIONS_GHC -Wno-orphans #-}

-- | 'NFData' instances for types from dependencies that do not provide one.
-- Imported for its instances by the modules that derive 'NFData'.
module Network.MQTT.Orphans
  ()
where

import Control.DeepSeq (NFData (..))

import Nanotime (MonoTime (..), TimeDelta, timeDeltaToNanos)

import Control.Exception (IOException, SomeException)

-- | Forces the nanosecond count the time converts to.
instance NFData TimeDelta where
  rnf td = case timeDeltaToNanos td of
    (sign, mag) -> sign `seq` rnf mag

instance NFData MonoTime where
  rnf = rnf . unMonoTime

-- | 'IOException' and 'SomeException' have no 'NFData' instance, so they are
-- forced through their rendered messages.
instance NFData IOException where
  rnf = rnf . show

instance NFData SomeException where
  rnf = rnf . show
