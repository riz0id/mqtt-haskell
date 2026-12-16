module Network.MQTT.Engine.RequestId
  ( -- * RequestId
    RequestId (..)
  )
where

import Control.DeepSeq (NFData)
import Data.Data (Data)
import Data.Word (Word64)
import GHC.Generics (Generic)
import Language.Haskell.TH.Syntax (Lift)

-- RequestId -------------------------------------------------------------------

-- | Identifies one application request, so its result can be returned to the caller.
newtype RequestId = RequestId
  { getRequestId :: Word64 }
  deriving newtype (Bounded, Enum, Eq, Ord, Read, Show)
  deriving stock (Data, Generic, Lift)
  deriving anyclass (NFData)
