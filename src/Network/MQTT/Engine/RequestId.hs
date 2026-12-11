module Network.MQTT.Engine.RequestId
  ( -- * RequestId
    RequestId (..)
  )
where

import Control.DeepSeq (NFData)
import Data.Word (Word64)
import GHC.Generics (Generic)

-- RequestId -------------------------------------------------------------------

-- | Identifies one application request, so its result can be returned to the caller.
newtype RequestId = RequestId
  { getRequestId :: Word64 }
  deriving newtype (Bounded, Enum, Eq, Ord, Show)
  deriving stock (Generic)
  deriving anyclass (NFData)
