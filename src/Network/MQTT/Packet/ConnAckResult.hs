module Network.MQTT.Packet.ConnAckResult
  ( -- * ConnAckResult
    ConnAckResult (..),
    -- * ConnectReturnCode
    ConnectReturnCode (..)
  )
where

import Data.Word (Word8)

import Network.MQTT.ReasonCode (ReasonCode)

-- ConnAckResult ---------------------------------------------------------------

-- | The result code in CONNACK. The constructor follows the protocol version.
data ConnAckResult
  = ConnAckV311 ConnectReturnCode
  | ConnAckV50 ReasonCode
  deriving stock (Eq, Show)

-- ConnectReturnCode -----------------------------------------------------------

-- | MQTT 3.1.1 CONNACK return code (v3 §3.2.2.3, Table 3.1).
data ConnectReturnCode
  = ReturnAccepted
    -- ^ 0x00
  | ReturnUnacceptableProtocolLevel
    -- ^ 0x01
  | ReturnIdentifierRejected
    -- ^ 0x02
  | ReturnServerUnavailable
    -- ^ 0x03
  | ReturnBadUserNameOrPassword
    -- ^ 0x04
  | ReturnNotAuthorized
    -- ^ 0x05
  | ReturnReserved Word8
    -- ^ 0x06 to 0xFF, reserved
  deriving stock (Eq, Show)

instance Enum ConnectReturnCode where
  fromEnum ReturnAccepted = 0
  fromEnum ReturnUnacceptableProtocolLevel = 1
  fromEnum ReturnIdentifierRejected = 2
  fromEnum ReturnServerUnavailable = 3
  fromEnum ReturnBadUserNameOrPassword = 4
  fromEnum ReturnNotAuthorized = 5
  fromEnum (ReturnReserved w) = fromIntegral w

  toEnum 0 = ReturnAccepted
  toEnum 1 = ReturnUnacceptableProtocolLevel
  toEnum 2 = ReturnIdentifierRejected
  toEnum 3 = ReturnServerUnavailable
  toEnum 4 = ReturnBadUserNameOrPassword
  toEnum 5 = ReturnNotAuthorized
  toEnum n
      | n >= 6 && n <= 255 = ReturnReserved (fromIntegral n)
      | otherwise = error ("toEnum: " ++ show n ++ " is not a CONNACK return code")

  enumFrom x = enumFromTo x maxBound

  enumFromThen x y = enumFromThenTo x y (if fromEnum y >= fromEnum x then maxBound else minBound)

instance Bounded ConnectReturnCode where
  minBound = ReturnAccepted

  maxBound = ReturnReserved 0xFF
