{-# LANGUAGE OverloadedStrings #-}
-- | Extracts the Appendix B normative statement tags from both MQTT
-- specifications, normalises their spellings (implementation plan section 7)
-- and writes the draft @docs/conformance.md@.
--
-- The "Test or reason" column is filled by hand. Before it writes the file,
-- the script reads the existing @docs/conformance.md@, if there is one, and
-- keeps that column for every tag still in the output, matching rows by tag
-- within each table.
--
-- Run from the repository root, so that attoparsec from the package's
-- dependencies is on the path: @cabal exec -- runghc scripts/traceability.hs@
module Main (main) where

import Control.Applicative (optional, (<|>))
import Data.Attoparsec.Combinator (sepBy1)
import Data.Attoparsec.Text qualified as AP
import Data.Char (isDigit, isSpace)
import Data.List (dropWhileEnd, intercalate, isPrefixOf, isSuffixOf, stripPrefix)
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe, isJust)
import qualified Data.Set as Set
import qualified Data.Text as Text
import qualified Data.Text.IO as Text.IO
import System.Directory (createDirectoryIfMissing, doesFileExist)
import System.FilePath (takeDirectory)

-- ROW ------------------------------------------------------------------------

-- | One Appendix B row: the tag as printed, and its statement text.
data Row = Row
  { rowRaw  :: String
    -- ^ Tag exactly as printed, without brackets.
  , rowText :: String
    -- ^ Statement text with whitespace collapsed.
  }

-- SPEC -----------------------------------------------------------------------

-- | A specification copy and the markers delimiting its Appendix B.
data Spec = Spec
  { specTitle :: String
    -- ^ Heading used in the output.
  , specPath  :: FilePath
    -- ^ Path of the Markdown copy.
  , specStart :: String -> Bool
    -- ^ Recognises the Appendix B heading line (not the table of contents).
  }

specs :: [Spec]
specs =
  [ Spec "MQTT 3.1.1" "docs/mqtt-v3.1.1-specification.md" $ \l ->
      "Appendix B. Mandatory normative statements" `isPrefixOf` l
        && not (".." `isInfixOf'` l)
  , Spec "MQTT 5.0" "docs/mqtt-v5.0-specification.md" $ \l ->
      "## Appendix B." `isPrefixOf` l
  ]

isInfixOf' :: String -> String -> Bool
isInfixOf' n h = any (n `isPrefixOf`) (suffixes h)
  where
    suffixes [] = [[]]
    suffixes s@(_ : t) = s : suffixes t

-- PARSING --------------------------------------------------------------------

-- | Lines of Appendix B: from its heading to the line before Appendix C.
appendixB :: Spec -> [String] -> [String]
appendixB spec ls =
  takeWhile (not . isC) (drop 1 (dropWhile (not . specStart spec) ls))
  where
    isC l = "Appendix C." `isPrefixOf` dropHashes l
    dropHashes = dropWhile (\c -> c == '#' || c == ' ')

-- | Splits Appendix B into rows. A row starts at a line beginning with
-- @[MQTT-...]@ and continues until the next such line.
rows :: [String] -> [Row]
rows = go . filter (not . isComment)
  where
    isComment l = "<!--" `isPrefixOf` dropWhile isSpace l
    go [] = []
    go (l : ls) = case tagStart l of
      Nothing -> go ls
      Just (tag, rest) ->
        let (more, ls') = break (isJust . tagStart) ls
            body = unwords (words (unwords (rest : more)))
         in Row tag body : go ls'

-- | Recognises a leading @[MQTT-...]@, returning the tag (with its @MQTT-@
-- prefix) and the remainder of the line.
tagStart :: String -> Maybe (String, String)
tagStart l = either (const Nothing) Just (AP.parseOnly tagLine (Text.pack l))

tagLine :: AP.Parser (String, String)
tagLine = do
  AP.skipSpace
  body <- AP.string "[MQTT-" *> AP.takeWhile (/= ']') <* AP.char ']'
  rest <- AP.takeText
  pure ("MQTT-" ++ Text.unpack body, Text.unpack rest)

-- NORMALISATION --------------------------------------------------------------

-- | A tag body after @MQTT-@: the numbers of its section, then the number of
-- the statement. The forms the specifications use are:
--
--   * @3.1.2-7@ and @3.1.0-1@: a section, a hyphen, and the number;
--   * @3.1.2.7@: a section and the number, joined by a dot;
--   * @3.3.1.-1@: a dot before the hyphen;
--   * @3-8.3-4@: a stray hyphen where the section's first dot belongs.
data Tag = Tag [String] String

tagBody :: AP.Parser Tag
tagBody = strayHyphen <|> dotted
  where
    -- "3-8.3-4"
    strayHyphen = do
      first <- number
      _ <- AP.char '-'
      middle <- numbers
      _ <- AP.char '-'
      Tag (first : middle) <$> number
    -- "3.1.2-7", "3.3.1.-1" and "3.1.2.7", where the last number is the
    -- statement's when no hyphen separates it.
    dotted = do
      sec <- numbers
      _ <- optional (AP.char '.')
      (AP.char '-' *> (Tag sec <$> number)) <|> dotOnly sec
    dotOnly sec = case sec of
      _ : _ : _ -> pure (Tag (init sec) (last sec))
      _ -> fail "no separator before the statement number"

number :: AP.Parser String
number = Text.unpack <$> AP.takeWhile1 isDigit

numbers :: AP.Parser [String]
numbers = number `sepBy1` AP.char '.'

-- | Normalises a tag to @MQTT-<section>-<n>@ with a dotted section number.
--
--   * @MQTT-3-8.3-4@ becomes @MQTT-3.8.3-4@ (stray hyphen in the section).
--   * @MQTT-3.1.2.7@ becomes @MQTT-3.1.2-7@ (dot where the hyphen belongs).
--   * @MQTT-3.3.1.-1@ becomes @MQTT-3.3.1-1@ (trailing dot in the section).
--   * @MQTT-4.2.0-1@ becomes @MQTT-4.2-1@ (chapter-level @.0@ suffix).
--
-- 'Nothing' if the tag is not one of the forms in 'Tag', or its section has
-- fewer than two numbers.
normalise :: String -> Maybe String
normalise raw =
  case AP.parseOnly (tagBody <* AP.endOfInput) (Text.pack (drop 5 raw)) of
    Right (Tag sec n) | length sec >= 2 ->
      Just ("MQTT-" ++ intercalate "." (dropZero sec) ++ "-" ++ n)
    _ -> Nothing
  where
    dropZero [a, b, "0"] = [a, b]
    dropZero s = s

-- EXISTING CELLS -------------------------------------------------------------

-- | The non-empty "Test or reason" cells of an existing matrix, keyed by the
-- table's title (for example @MQTT 5.0@) and the tag.
type Cells = Map.Map (String, String) String

-- | Reads the cells of the matrix at the path; none if there is no file. The
-- file is read strictly, so it can be overwritten afterwards.
readCells :: FilePath -> IO Cells
readCells path = do
  exists <- doesFileExist path
  if exists
    then parseCells . map Text.unpack . Text.lines <$> Text.IO.readFile path
    else pure Map.empty

parseCells :: [String] -> Cells
parseCells ls =
  Map.fromList
    [ ((title, tag), cell)
    | (title, l) <- zip (drop 1 (scanl inTable "" ls)) ls
    , Just (tag, cell) <- [rowCell l]
    , not (null cell)
    ]
  where
    inTable title l = fromMaybe title (tableTitle l)

-- | The title of a table heading @## <title> (<n> tags)@.
tableTitle :: String -> Maybe String
tableTitle l =
  dropWhileEnd isSpace . takeWhile (/= '(') <$> stripPrefix "## " l

-- | The tag and last cell of a row @| `[<tag>]` | <excerpt> | <cell> |@.
rowCell :: String -> Maybe (String, String)
rowCell l = case map trim (splitRow l) of
  ["", tagCell, _, cell, ""] | Just t <- rowTag tagCell -> Just (t, cell)
  _ -> Nothing
  where
    trim = dropWhileEnd isSpace . dropWhile isSpace
    rowTag c = case stripPrefix "`[" c of
      Just rest | "]`" `isSuffixOf` rest -> Just (take (length rest - 2) rest)
      _ -> Nothing

-- | Splits a table row at each @|@ not escaped as @\\|@.
splitRow :: String -> [String]
splitRow = go ""
  where
    go acc [] = [reverse acc]
    go acc ('\\' : c : cs) = go (c : '\\' : acc) cs
    go acc ('|' : cs) = reverse acc : go "" cs
    go acc (c : cs) = go (c : acc) cs

-- OUTPUT ---------------------------------------------------------------------

excerpt :: String -> String
excerpt s
  | length s <= 100 = esc s
  | otherwise = esc (take 97 s) ++ "..."
  where
    esc = concatMap (\c -> if c == '|' then "\\|" else [c])

-- | Result of processing one specification.
data Result = Result
  { resTitle   :: String
  , resRows    :: [(String, Row)]
    -- ^ Normalised tag and row, in specification order.
  , resChanged :: [(String, String)]
    -- ^ Raw spelling and normalised spelling, where they differ.
  , resBad     :: [String]
    -- ^ Tags that could not be parsed.
  , resDups    :: [String]
    -- ^ Normalised tags that occur more than once.
  }

process :: Spec -> IO Result
process spec = do
  txt <- Text.IO.readFile (specPath spec)
  let ls = map Text.unpack (Text.lines txt)
      rs = rows (appendixB spec ls)
      normalised = [(normalise (rowRaw r), r) | r <- rs]
      good = [(t, r) | (Just t, r) <- normalised]
      bad = [r | (Nothing, r) <- normalised]
      counts = Map.fromListWith (+) [(t, 1 :: Int) | (t, _) <- good]
  pure Result
    { resTitle = specTitle spec
    , resRows = good
    , resChanged = [(rowRaw r, t) | (t, r) <- good, rowRaw r /= t]
    , resBad = map rowRaw bad
    , resDups = [t | (t, n) <- Map.toList counts, n > 1]
    }

-- | The matrix, with the cells kept from the existing file.
render :: Cells -> [Result] -> String
render cells results = unlines $
  [ "# Conformance matrix (draft)"
  , ""
  , "Generated by `cabal exec -- runghc scripts/traceability.hs` from Appendix B"
  , "of each specification. Do not edit the tag columns by hand. The last column"
  , "is written by hand, and the script keeps it, matched by tag within each"
  , "table, when it regenerates this file. The MQTT 5.0 table is complete: each"
  , "row names the test that covers the tag, or gives the reason it is not"
  , "tested or not applicable to a client. The MQTT 3.1.1 table is not yet"
  , "mapped."
  , ""
  ] ++ concatMap section results
  where
    section r =
      [ "## " ++ resTitle r ++ " (" ++ show (length (resRows r)) ++ " tags)"
      , ""
      , "| Tag | Statement (excerpt) | Test or reason |"
      , "|---|---|---|"
      ] ++
      [ "| `[" ++ t ++ "]` | " ++ excerpt (rowText row) ++ " | "
          ++ maybe "|" (++ " |") (Map.lookup (resTitle r, t) cells)
      | (t, row) <- resRows r ] ++
      [ ""
      , "Spellings normalised:"
      , ""
      ] ++
      (if null (resChanged r) then ["- none"]
       else [ "- `" ++ a ++ "` to `" ++ b ++ "`" | (a, b) <- resChanged r ]) ++
      [ "" ]

main :: IO ()
main = do
  results <- mapM process specs
  let out = "docs/conformance.md"
  cells <- readCells out
  let present = Set.fromList [(resTitle r, t) | r <- results, (t, _) <- resRows r]
      kept = Map.restrictKeys cells present
      dropped = Map.keys (Map.difference cells kept)
  createDirectoryIfMissing True (takeDirectory out)
  writeFile out (render kept results)
  mapM_ report results
  putStrLn ("kept " ++ show (Map.size kept) ++ " cells")
  mapM_ (\(title, t) -> putStrLn ("  dropped cell: " ++ title ++ " " ++ t)) dropped
  putStrLn ("wrote " ++ out)
  where
    report r = do
      putStrLn (resTitle r ++ ": " ++ show (length (resRows r)) ++ " tags, "
                ++ show (length (resChanged r)) ++ " normalised, "
                ++ show (length (resBad r)) ++ " unparsed, "
                ++ show (length (resDups r)) ++ " duplicate after normalising")
      mapM_ (\b -> putStrLn ("  unparsed: " ++ b)) (resBad r)
      mapM_ (\d -> putStrLn ("  duplicate: " ++ d)) (resDups r)
