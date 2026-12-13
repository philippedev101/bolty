-- | Multi-pass decoding of query results.
--
-- 'ResultSet' bundles column header names with raw records so you can decode
-- the same rows with multiple 'RowDecoder's (or inspect malformed rows via
-- 'decodeResultSetEither') without re-running the query.
--
-- For parent-child graphs, prefer Cypher @COLLECT()@ or pattern comprehensions
-- to aggregate children server-side:
--
-- @
-- MATCH (p:Parent)
-- OPTIONAL MATCH (p)-[:HAS]->(c:Child)
-- RETURN p, COLLECT(c) AS children
-- @
module Database.Bolty.ResultSet
  ( ResultSet(..)
  , decodeResultSet
  , decodeResultSetEither
  , decodeHead
  , decodeHeadMaybe
  ) where

import           Data.Kind             (Type)
import qualified Data.Text             as T
import qualified Data.Vector           as V

import           Database.Bolty.Decode (DecodeError(..), RowDecoder(..), decodeRows,
                                        decodeRowsEither)
import           Database.Bolty.Record (Record)


-- | A query result: field (column) names paired with the result records.
-- Supports multi-pass decoding without re-running the query.
type ResultSet :: Type
data ResultSet = ResultSet
  { fields  :: !(V.Vector T.Text)
  , records :: !(V.Vector Record)
  } deriving stock (Show, Eq)


-- | Decode every record in a 'ResultSet' using a pre-compiled 'RowDecoder'.
-- Validates column names even when 'records' is empty, and stops on the first
-- 'DecodeError'.
decodeResultSet :: RowDecoder a -> ResultSet -> Either DecodeError (V.Vector a)
decodeResultSet decoder (ResultSet fs rs) = decodeRows decoder fs rs


-- | Decode every record in a 'ResultSet', keeping per-row failures paired with
-- their raw 'Record' so callers can inspect or skip malformed rows.
-- Schema-level column mismatches are returned in the outer @Left@.
decodeResultSetEither
  :: RowDecoder a
  -> ResultSet
  -> Either DecodeError (V.Vector (Either (Record, DecodeError) a))
decodeResultSetEither decoder (ResultSet fs rs) = decodeRowsEither decoder fs rs


-- | Decode the first record of a 'ResultSet'. Validates column names first,
-- returning @Left ('MissingField' ...)@ on schema mismatch or
-- @Left 'EmptyResultSet'@ when the column headers match but zero rows were
-- returned.
decodeHead :: RowDecoder a -> ResultSet -> Either DecodeError a
decodeHead decoder (ResultSet fs rs) = do
  run <- compileRowDecoder decoder fs
  case V.uncons rs of
    Nothing       -> Left EmptyResultSet
    Just (rec, _) -> run rec


-- | Decode the first record of a 'ResultSet' if present. Validates column
-- names first, returning @Left ('MissingField' ...)@ on schema mismatch or
-- @Right Nothing@ when the column headers match and zero rows were returned.
decodeHeadMaybe :: RowDecoder a -> ResultSet -> Either DecodeError (Maybe a)
decodeHeadMaybe decoder (ResultSet fs rs) = do
  run <- compileRowDecoder decoder fs
  case V.uncons rs of
    Nothing       -> Right Nothing
    Just (rec, _) -> Just <$> run rec
