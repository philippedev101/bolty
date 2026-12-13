-- | JSON\/Aeson interoperability for PackStream ('Ps') and
-- t'Database.Bolty.Value.Type.Bolt' values.
--
-- Two conversion styles are provided:
--
-- * __Typed single-key JSON__ ('psToAeson', 'parsePs', 'propsToAeson',
--   'propsFromAeson'): preserves binary values (@{\"bytes\": \"\<base64\>\"}@)
--   and Neo4j temporal, spatial, graph, and unrecognized structure values using
--   the same single-key JSON encoding as t'Database.Bolty.Value.Type.Bolt'\'s
--   t'Data.Aeson.ToJSON' \/ t'Data.Aeson.FromJSON' instances. Suitable for
--   round-tripping trusted Neo4j JSON payloads or CLI parameters.
-- * __Plain untrusted JSON__ ('aesonToPsPlain', 'parsePsPlain',
--   'propsFromAesonPlain'): converts every JSON object strictly into a
--   'PsDictionary' without recognizing magic single-key wrappers. Use this when
--   binding arbitrary user-supplied JSON as Cypher parameters so keys like
--   @\"bytes\"@, @\"date\"@, or @\"node\"@ cannot be misinterpreted as typed
--   Bolt structures.
--
-- All parsers fall back to 'PsFloat' when a JSON integer exceeds the signed
-- 64-bit @[-2^63, 2^63-1]@ range rather than truncating or materializing
-- huge bignums.
module Database.Bolty.Aeson
  ( -- * Typed JSON interop (round-trips Neo4j structures & bytes)
    psToAeson
  , parsePs
  , propsToAeson
  , propsFromAeson
    -- * Plain JSON interop (untrusted JSON maps, no magic wrappers)
  , aesonToPsPlain
  , parsePsPlain
  , propsFromAesonPlain
  ) where

import           Data.Aeson                (FromJSON(parseJSON), ToJSON(toJSON))
import qualified Data.Aeson                as Aeson
import qualified Data.Aeson.KeyMap         as KM
import           Data.Aeson.Types          (Parser)
import qualified Data.HashMap.Strict       as HM
import           Data.Int                  (Int64)
import           Data.PackStream.Ps        (Ps(..))
import           Data.Scientific           (Scientific, toBoundedInteger, toRealFloat)
import qualified Data.Text                 as T
import qualified Data.Vector               as V

import           Database.Bolty.Value.Type (boltToPs, psToBolt)


-- | Convert a PackStream property value to JSON.
--
-- Known Neo4j PackStream structures (temporal, spatial, and graph values) and
-- unrecognized structures are serialized via t'Database.Bolty.Value.Type.Bolt'\'s
-- t'Data.Aeson.ToJSON' instance.
psToAeson :: Ps -> Aeson.Value
psToAeson = toJSON . psToBolt

-- | Parse a JSON value as a PackStream property value.
--
-- Recognizes @{\"bytes\": \"\<base64\>\"}@ and the typed single-key JSON shapes
-- for Neo4j temporal, spatial, graph, and unrecognized structures, falling back
-- to a plain 'PsDictionary' when the inner shape does not match.
parsePs :: Aeson.Value -> Parser Ps
parsePs = fmap boltToPs . parseJSON

-- | Encode a property map to a JSON object.
propsToAeson :: HM.HashMap T.Text Ps -> Aeson.Value
propsToAeson = Aeson.Object . KM.fromHashMapText . HM.map psToAeson

-- | Parse a JSON object as a property map using 'parsePs'.
propsFromAeson :: Aeson.Value -> Parser (HM.HashMap T.Text Ps)
propsFromAeson = Aeson.withObject "properties" (traverse parsePs . KM.toHashMapText)

-- | Total conversion from plain JSON to 'Ps' without recognizing any magic
-- single-key Neo4j wrapper objects. Safe for untrusted external JSON input.
--
-- Integers in @[-2^63, 2^63-1]@ become 'PsInteger'; all other numbers (including
-- huge exponents) become 'PsFloat' in @O(1)@ without materializing bignums.
aesonToPsPlain :: Aeson.Value -> Ps
aesonToPsPlain = \case
  Aeson.Null     -> PsNull
  Aeson.Bool b   -> PsBoolean b
  Aeson.Number n -> scientificToPs n
  Aeson.String t -> PsString t
  Aeson.Array v  -> PsList (V.map aesonToPsPlain v)
  Aeson.Object o -> PsDictionary (HM.map aesonToPsPlain (KM.toHashMapText o))

-- | t'Data.Aeson.Types.Parser' wrapper around 'aesonToPsPlain' for symmetry
-- with 'parsePs'.
parsePsPlain :: Aeson.Value -> Parser Ps
parsePsPlain = pure . aesonToPsPlain

-- | Parse a JSON object as a property map using 'aesonToPsPlain' (no magic
-- single-key wrapper recognition). Safe for untrusted external JSON objects.
propsFromAesonPlain :: Aeson.Value -> Parser (HM.HashMap T.Text Ps)
propsFromAesonPlain = Aeson.withObject "properties" (pure . HM.map aesonToPsPlain . KM.toHashMapText)

scientificToPs :: Scientific -> Ps
scientificToPs n = case toBoundedInteger n :: Maybe Int64 of
  Just i  -> PsInteger i
  Nothing -> PsFloat (toRealFloat n)
