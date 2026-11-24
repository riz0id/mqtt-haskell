module Network.MQTT.QoS
  ( -- * QoS
    QoS (..)
  )
where

-- QoS -------------------------------------------------------------------------

-- | Delivery guarantee of a message (v3 §4.3; v5 §4.3).
data QoS
  = AtMostOnce
  | AtLeastOnce
  | ExactlyOnce
  deriving stock (Eq, Ord, Show, Enum, Bounded)
