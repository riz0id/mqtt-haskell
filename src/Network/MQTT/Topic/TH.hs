{-# LANGUAGE TemplateHaskellQuotes #-}

-- | A quasi-quoter for topic names with holes. The same text is a pattern or
-- an expression:
--
-- @
-- sensorRoom :: TopicName -> Maybe TopicLevel
-- sensorRoom [topic|sensors/+room/temp|] = Just room
-- sensorRoom _ = Nothing
--
-- sensorTopic :: TopicLevel -> TopicName
-- sensorTopic room = [topic|sensors/+room/temp|]
-- @
--
-- A level @+name@ binds or takes one level, and @#name@ binds or takes the
-- levels after it, as a list. A bare @+@ or @#@ matches without binding, and
-- is not allowed in an expression. Literal levels are checked when the program
-- compiles, and a quote that is wrong is a compile error. See
-- "Network.MQTT.Topic.Template" for the rules.
--
-- A pattern compiles to a view pattern, so the module that uses it needs
-- @ViewPatterns@ as well as @QuasiQuotes@.
module Network.MQTT.Topic.TH
  ( topic,
  )
where

import Control.Monad (when)
import Data.Maybe (fromMaybe, isNothing)
import Data.Text (Text)
import Data.Text qualified as Text
import Language.Haskell.TH (Exp, Pat, Q, appE, conP, listE, listP, tupP, varE, varP, viewP, wildP)
import Language.Haskell.TH.Quote (QuasiQuoter (..))
import Language.Haskell.TH.Syntax (lift, mkName)

import Network.MQTT.Topic (TopicName, TopicNameError, mkTopicName)
import Network.MQTT.Topic.Template
  ( Template (..),
    TemplateError,
    Tail (..),
    Level (..),
    checkExpression,
    checkPattern,
    fillTemplate,
    matchTemplate,
    parseTemplate,
    renderTemplate,
  )

-- | The quasi-quoter for a topic name with holes. See the module for the
-- syntax.
topic :: QuasiQuoter
topic = QuasiQuoter
  { quoteExp = expression
  , quotePat = pattern'
  , quoteType = \_ -> fail "topic: a topic is not a type"
  , quoteDec = \_ -> fail "topic: a topic is not a declaration"
  }

expression :: String -> Q Exp
expression text = do
  template <- parsed text
  check (checkExpression template)
  when (literalOnly template) (checkLiteral template)
  [| fromMaybe (error "topic: missing hole value") (fillTemplate $(lift template) $(listE (map valueOf (holeNames template))) $(maybe (listE []) valueOf (tailName template))) |]

pattern' :: String -> Q Pat
pattern' text = do
  template <- parsed text
  check (checkPattern template)
  viewP
    (appE (varE 'matchTemplate) (lift template))
    (conP 'Just [tupP [listP (map bindOf (holeNames template)), maybe wildP bindOf (tailName template)]])
  where
    bindOf :: Text -> Q Pat
    bindOf name = varP (mkName (Text.unpack name))

valueOf :: Text -> Q Exp
valueOf name = varE (mkName (Text.unpack name))

parsed :: String -> Q Template
parsed = either (fail . show) pure . parseTemplate . Text.pack

check :: Either TemplateError () -> Q ()
check = either (fail . show) pure

-- A template with no hole has a fixed name, which is checked for the byte
-- limit when the program compiles.
literalOnly :: Template -> Bool
literalOnly template = null (holeNames template) && isNothing (tailName template)

checkLiteral :: Template -> Q ()
checkLiteral template =
  either (fail . show) (const (pure ())) (mkTopicName (renderTemplate template) :: Either TopicNameError TopicName)

holeNames :: Template -> [Text]
holeNames template = [name | Hole name <- templateLevels template]

tailName :: Template -> Maybe Text
tailName template = case templateTail template of
  Just (TailBind name) -> Just name
  _ -> Nothing
