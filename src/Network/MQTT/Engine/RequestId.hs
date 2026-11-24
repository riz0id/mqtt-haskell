module Network.MQTT.Engine.RequestId
  ( -- * RequestId
    RequestId (..)
  )
where

import Data.Word (Word64)

-- RequestId -------------------------------------------------------------------

-- | Identifies one application request, so its result can be returned to the caller.
newtype RequestId = RequestId
  { getRequestId :: Word64 }
  deriving stock (Eq, Ord, Show)
