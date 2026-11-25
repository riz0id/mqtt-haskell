-- | A naive reference matcher, written independently of the library.
module Topic.Reference
  ( refMatches,
  )
where

import Data.Text (Text)
import Data.Text qualified as Text

-- | Reference matching over level lists: try every way "#" could absorb.
refMatches :: Text -> Text -> Bool
refMatches filt topic =
  not (dollar && wildFirst) && ok (levels filt) (levels topic)
  where
    levels = map Text.unpack . Text.splitOn (Text.pack "/")
    dollar = Text.take 1 topic == Text.pack "$"
    wildFirst = take 1 (levels filt) `elem` [["+"], ["#"]]

    ok :: [String] -> [String] -> Bool
    ok ["#"] _ = True
    ok [] ts = null ts
    ok (f : fs) (x : xs) = (f == "+" || f == x) && ok fs xs
    ok _ [] = False
