module Network.MQTT.QoS
  ( -- * QoS
    QoS (..)
  )
where

-- QoS -------------------------------------------------------------------------

-- | TODO: docs
data QoS
  = AtMostOnce
    -- ^ TODO: docs
  | AtLeastOnce
    -- ^ TODO: docs
  | ExactlyOnce
    -- ^ TODO: docs
  deriving stock (Bounded, Enum, Eq, Ord, Show)
