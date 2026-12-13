-- | Query statistics (nodes created, relationships deleted, schema and system updates).
module Database.Bolty.Stats
  ( QueryStats(..)
  , parseStats
  , hasAnyUpdates
  , formatStatsLine
  ) where

import           Prelude

import qualified Data.HashMap.Strict        as HM
import           Data.Int                   (Int64)
import           Data.Kind                  (Type)
import           Data.PackStream.Ps         (Ps(..))
import qualified Data.Text                  as T
import qualified Data.Text.Lazy             as TL
import qualified Data.Text.Lazy.Builder     as TLB
import qualified Data.Text.Lazy.Builder.Int as TLBI


-- | Typed query statistics from @PULL@ @SUCCESS@ metadata.
-- All integer fields default to @0@ and booleans to 'False' when absent.
type QueryStats :: Type
data QueryStats = QueryStats
  { nodesCreated          :: {-# UNPACK #-} !Int64
  , nodesDeleted          :: {-# UNPACK #-} !Int64
  , relationshipsCreated  :: {-# UNPACK #-} !Int64
  , relationshipsDeleted  :: {-# UNPACK #-} !Int64
  , propertiesSet         :: {-# UNPACK #-} !Int64
  , labelsAdded           :: {-# UNPACK #-} !Int64
  , labelsRemoved         :: {-# UNPACK #-} !Int64
  , indexesAdded          :: {-# UNPACK #-} !Int64
  , indexesRemoved        :: {-# UNPACK #-} !Int64
  , constraintsAdded      :: {-# UNPACK #-} !Int64
  , constraintsRemoved    :: {-# UNPACK #-} !Int64
  , containsUpdates       :: !Bool
  , containsSystemUpdates :: !Bool
  , systemUpdates         :: {-# UNPACK #-} !Int64
  }
  deriving stock (Show, Eq)


-- | Parse the raw @stats@ field from @PULL@ @SUCCESS@ metadata.
-- Returns 'Nothing' if the field is absent (read-only queries).
-- The server uses hyphenated keys (e.g. @\"nodes-created\"@).
-- Per the Bolt specification, Neo4j omits @\"contains-updates\"@ when any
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
    hasDataUpdates =
         nc > 0 || nd > 0 || rc > 0 || rd > 0 || ps > 0
      || la > 0 || lr > 0 || ia > 0 || ir > 0 || ca > 0 || cr > 0
parseStats (Just _) = Nothing


hasDataCounters :: QueryStats -> Bool
hasDataCounters s =
     nodesCreated s > 0
  || nodesDeleted s > 0
  || relationshipsCreated s > 0
  || relationshipsDeleted s > 0
  || propertiesSet s > 0
  || labelsAdded s > 0
  || labelsRemoved s > 0
  || indexesAdded s > 0
  || indexesRemoved s > 0
  || constraintsAdded s > 0
  || constraintsRemoved s > 0


-- | Return 'True' if the query performed any data, schema, or system updates
-- ('containsUpdates', 'containsSystemUpdates', 'systemUpdates', or any
-- positive mutation counter).
--
-- Useful when gating read-only transactions with t'Database.Bolty.TxDecision'
-- so administrative system mutations cannot slip past a check on
-- 'containsUpdates' alone.
hasAnyUpdates :: QueryStats -> Bool
hasAnyUpdates s =
     containsUpdates s
  || containsSystemUpdates s
  || systemUpdates s > 0
  || hasDataCounters s


intField :: T.Text -> HM.HashMap T.Text Ps -> Int64
intField key m = case HM.lookup key m of
  Just (PsInteger n) -> n
  _                  -> 0


boolField :: T.Text -> HM.HashMap T.Text Ps -> Bool
boolField key m = case HM.lookup key m of
  Just (PsBoolean b) -> b
  _                  -> False


-- | One-line summary of every counter on a 'QueryStats' record. Format:
--
-- > Stats: +nodes=1 -nodes=0 +rels=0 -rels=0 props=1 +labels=1 -labels=0 +idx=0 -idx=0 +constr=0 -constr=0
--
-- Appends @sys=N@ when 'systemUpdates' is non-zero. Useful for diagnostic
-- logging and CLI rollback messages where you want the whole counter set on
-- one line for terse comparison across runs.
formatStatsLine :: QueryStats -> T.Text
formatStatsLine s = TL.toStrict $ TLB.toLazyText $
  "Stats: "
    <> "+nodes="  <> TLBI.decimal (nodesCreated s)
    <> " -nodes=" <> TLBI.decimal (nodesDeleted s)
    <> " +rels="  <> TLBI.decimal (relationshipsCreated s)
    <> " -rels="  <> TLBI.decimal (relationshipsDeleted s)
    <> " props="  <> TLBI.decimal (propertiesSet s)
    <> " +labels=" <> TLBI.decimal (labelsAdded s)
    <> " -labels=" <> TLBI.decimal (labelsRemoved s)
    <> " +idx="   <> TLBI.decimal (indexesAdded s)
    <> " -idx="   <> TLBI.decimal (indexesRemoved s)
    <> " +constr=" <> TLBI.decimal (constraintsAdded s)
    <> " -constr=" <> TLBI.decimal (constraintsRemoved s)
    <> if systemUpdates s /= 0
         then " sys=" <> TLBI.decimal (systemUpdates s)
         else mempty
