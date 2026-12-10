-- | Query statistics (nodes created, relationships deleted, etc.).
module Database.Bolty.Stats
  ( QueryStats(..)
  , parseStats
  , formatStatsLine
  ) where

import           Prelude

import           Data.Int                      (Int64)
import           Data.Kind                     (Type)
import           Data.Maybe                    (fromMaybe)
import qualified Data.HashMap.Lazy             as H
import qualified Data.Text                     as T

import           Data.PackStream.Ps            (Ps(..))
import           Data.PackStream.Integer       (fromPSInteger)


-- | Typed query statistics from the PULL SUCCESS metadata.
-- All integer fields default to 0 and booleans to False when absent.
type QueryStats :: Type
data QueryStats = QueryStats
  { nodesCreated          :: !Int64
  , nodesDeleted          :: !Int64
  , relationshipsCreated  :: !Int64
  , relationshipsDeleted  :: !Int64
  , propertiesSet         :: !Int64
  , labelsAdded           :: !Int64
  , labelsRemoved         :: !Int64
  , indexesAdded           :: !Int64
  , indexesRemoved         :: !Int64
  , constraintsAdded      :: !Int64
  , constraintsRemoved    :: !Int64
  , containsUpdates       :: !Bool
  , containsSystemUpdates :: !Bool
  , systemUpdates         :: !Int64
  }
  deriving stock (Show, Eq)


-- | Parse the raw @stats@ field from PULL SUCCESS metadata.
-- Returns 'Nothing' if the field is absent (read-only queries).
-- The server uses hyphenated keys (e.g. @"nodes-created"@).
-- Per the Bolt specification, Neo4j omits @"contains-updates"@ when any
-- mutation counter is non-zero, so 'containsUpdates' is derived from both
-- the explicit flag and the mutation counters (and likewise for
-- 'containsSystemUpdates').
parseStats :: Maybe Ps -> Maybe QueryStats
parseStats Nothing = Nothing
parseStats (Just (PsDictionary m)) = Just QueryStats
  { nodesCreated          = nc
  , nodesDeleted          = nd
  , relationshipsCreated  = rc
  , relationshipsDeleted  = rd
  , propertiesSet         = ps
  , labelsAdded           = la
  , labelsRemoved         = lr
  , indexesAdded          = ia
  , indexesRemoved        = ir
  , constraintsAdded      = ca
  , constraintsRemoved    = cr
  , containsUpdates       = boolField "contains-updates" m || hasDataUpdates
  , containsSystemUpdates = boolField "contains-system-updates" m || su > 0
  , systemUpdates         = su
  }
  where
    nc = intField "nodes-created" m
    nd = intField "nodes-deleted" m
    rc = intField "relationships-created" m
    rd = intField "relationships-deleted" m
    ps = intField "properties-set" m
    la = intField "labels-added" m
    lr = intField "labels-removed" m
    ia = intField "indexes-added" m
    ir = intField "indexes-removed" m
    ca = intField "constraints-added" m
    cr = intField "constraints-removed" m
    su = intField "system-updates" m
    hasDataUpdates = any (> 0) [nc, nd, rc, rd, ps, la, lr, ia, ir, ca, cr]
parseStats (Just _) = Nothing


intField :: T.Text -> H.HashMap T.Text Ps -> Int64
intField key m = case H.lookup key m of
  Just (PsInteger n) -> fromMaybe 0 (fromPSInteger n)
  _                  -> 0


boolField :: T.Text -> H.HashMap T.Text Ps -> Bool
boolField key m = case H.lookup key m of
  Just (PsBoolean b) -> b
  _                  -> False


-- | One-line summary of every counter on a 'QueryStats' record. Format:
--
-- > Stats: +nodes=1 -nodes=0 +rels=0 -rels=0 props=1 +labels=1 -labels=0 +idx=0 -idx=0 +constr=0 -constr=0
--
-- Useful for diagnostic logging and CLI rollback messages where you want
-- the whole counter set on one line for terse comparison across runs.
formatStatsLine :: QueryStats -> T.Text
formatStatsLine s = T.concat
  [ "Stats: "
  , "+nodes=", T.pack (show (nodesCreated s))
  , " -nodes=", T.pack (show (nodesDeleted s))
  , " +rels=", T.pack (show (relationshipsCreated s))
  , " -rels=", T.pack (show (relationshipsDeleted s))
  , " props=", T.pack (show (propertiesSet s))
  , " +labels=", T.pack (show (labelsAdded s))
  , " -labels=", T.pack (show (labelsRemoved s))
  , " +idx=", T.pack (show (indexesAdded s))
  , " -idx=", T.pack (show (indexesRemoved s))
  , " +constr=", T.pack (show (constraintsAdded s))
  , " -constr=", T.pack (show (constraintsRemoved s))
  ]
