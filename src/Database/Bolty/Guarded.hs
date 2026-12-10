-- | Stat-gated transactions for ad-hoc Cypher tools, CLIs, migration scripts,
-- and sandbox executors - not intended for normal application code.
--
-- __Note on scope:__ This module is /not/ for Neo4j server or security
-- administration (@CREATE USER@, @CREATE DATABASE@, @SHOW DATABASES@, etc.;
-- @systemUpdates@ are excluded from the gates below). It wraps an explicit
-- @BEGIN@\/@COMMIT@\/@ROLLBACK@ with server-reported mutation statistics so
-- operator-supplied Cypher cannot commit unexpected writes:
--
-- * 'withReadOnlyTransaction' opens a read transaction (@mode=\"r\"@) /and/
--   inspects 'Database.Bolty.Stats.containsUpdates' post-hoc, rolling back
--   with 'ReadAbortedByWrite' if any write slipped through.
-- * 'withConfirmedWriteTransaction' compares 'totalAffected' against a
--   caller-supplied expected count, rolling back with 'WriteAbortedMismatch'
--   unless the counts match exactly.
--
-- Typical two-step operator workflow (discover blast radius, then commit):
--
-- @
-- import Database.Bolty.Guarded
--
-- -- Step 1: dry-run with an intentionally mismatched count (-1)
-- Right (WriteAbortedMismatch _ actual _) <-
--   withConfirmedWriteTransaction' pool \"MATCH (n:Tmp) DETACH DELETE n\" mempty (-1)
-- -- Step 2: after operator confirms @actual@, re-run to commit
-- outcome <-
--   withConfirmedWriteTransaction' pool \"MATCH (n:Tmp) DETACH DELETE n\" mempty actual
-- @
--
-- Normal application code should use 'Database.Bolty.withTransaction',
-- 'Database.Bolty.withReadTransaction', or "Database.Bolty.Session" instead.
module Database.Bolty.Guarded
  ( -- * Outcomes
    ReadOutcome(..)
  , WriteOutcome(..)
  , describeReadOutcome
  , describeWriteOutcome
    -- * Internal exceptions (escape hatches)
  , ReadModeViolation(..)
  , WriteCountMismatch(..)
    -- * Read-only gated transactions
  , withReadOnlyTransaction
  , withReadOnlyTransaction'
    -- * Confirm-gated write transactions
  , withConfirmedWriteTransaction
  , withConfirmedWriteTransaction'
    -- * Affected-count helper used by the gate
  , totalAffected
  ) where

import           Prelude

import           Control.Exception               (Exception, SomeException, fromException, throwIO)
import qualified Data.HashMap.Lazy               as H
import           Data.Int                        (Int64)
import           Data.Kind                       (Type)
import qualified Data.Text                       as T
import qualified Data.Vector                     as V
import           GHC.Stack                       (HasCallStack)

import           Data.PackStream.Ps              (Ps)
import           Database.Bolty.AccessMode       (AccessMode(..))
import           Database.Bolty.Connection       (queryPMetaIO, withTxMode)
import qualified Database.Bolty.Connection.Pipe  as P
import           Database.Bolty.Connection.Type  (Connection)
import           Database.Bolty.Message.Request  (Begin(..))
import           Database.Bolty.Message.Response (QueryMeta(..))
import           Database.Bolty.Pool             (BoltPool, withConnectionBeginTx)
import           Database.Bolty.ResultSet        (ResultSet(..))
import           Database.Bolty.Stats            (QueryStats(..), formatStatsLine)


-- =====================================================================
-- Outcomes
-- =====================================================================

-- | Outcome of a 'withReadOnlyTransaction' run that didn't fail with a
-- non-validation error. 'ReadAbortedByWrite' fires when the query produced
-- any updates, which forces the transaction to roll back.
--
-- No 'Show' instance: 'QueryMeta' has one only via a stock derive in
-- "Database.Bolty.Message.Response", and you generally don't want a
-- multi-kilobyte stat dump in your logs. Use 'describeReadOutcome' for
-- a one-liner.
type ReadOutcome :: Type
data ReadOutcome
  = ReadOK !ResultSet !QueryMeta
  | ReadAbortedByWrite !QueryStats


-- | One-line description of a 'ReadOutcome' suitable for assertion
-- messages and logging.
describeReadOutcome :: ReadOutcome -> T.Text
describeReadOutcome (ReadOK _ _)           = "ReadOK"
describeReadOutcome (ReadAbortedByWrite s) =
  "ReadAbortedByWrite (" <> formatStatsLine s <> ")"


-- | Outcome of a 'withConfirmedWriteTransaction' run. 'WriteAbortedMismatch'
-- fires when the actual affected count doesn't match the caller-supplied
-- confirm number; the transaction is rolled back in that case.
type WriteOutcome :: Type
data WriteOutcome
  = WriteCommitted !ResultSet !QueryMeta
  | WriteAbortedMismatch !Int64 !Int64 !(Maybe QueryStats)
    -- ^ expected, actual, stats (if any)


-- | One-line description of a 'WriteOutcome' suitable for assertion
-- messages and logging.
describeWriteOutcome :: WriteOutcome -> T.Text
describeWriteOutcome (WriteCommitted _ _) = "WriteCommitted"
describeWriteOutcome (WriteAbortedMismatch ex actual mStats) =
  "WriteAbortedMismatch expected=" <> T.pack (show ex)
  <> " actual=" <> T.pack (show actual)
  <> maybe "" (\s -> " (" <> formatStatsLine s <> ")") mStats


-- =====================================================================
-- Internal-but-exported rollback exceptions
-- =====================================================================

-- | Thrown inside 'withReadOnlyTransaction' to trigger a rollback. Caught
-- and converted to 'ReadAbortedByWrite' before returning, so callers
-- normally don't see it. Exported only as an escape hatch for code that
-- builds its own wrappers around the primitive.
type ReadModeViolation :: Type
data ReadModeViolation = ReadModeViolation !QueryStats
  deriving stock (Show)
instance Exception ReadModeViolation


-- | Thrown inside 'withConfirmedWriteTransaction' to trigger a rollback.
-- Same exported-as-escape-hatch caveat as 'ReadModeViolation'.
type WriteCountMismatch :: Type
data WriteCountMismatch = WriteCountMismatch !Int64 !Int64 !(Maybe QueryStats)
  deriving stock (Show)
instance Exception WriteCountMismatch


-- =====================================================================
-- Read-only query execution (gated)
-- =====================================================================

-- | Run a single query in an explicit read transaction on the given
-- connection. The transaction is opened with @mode=\"r\"@ (routed to a
-- follower in clusters, with Neo4j read-only enforcement) /and/ inspects
-- 'parsedStats' post-hoc, rolling back with 'ReadAbortedByWrite' if
-- 'containsUpdates' is 'True'.
--
-- Caveats:
--
-- * Procedures with external side effects (e.g. @apoc.export.csv@) cannot be
--   undone - use 'withReadOnlyTransaction' for pure Cypher only.
-- * 'containsSystemUpdates' (@CREATE DATABASE@, @CREATE USER@, etc.) is not
--   gated.
withReadOnlyTransaction
  :: HasCallStack
  => Connection
  -> T.Text
  -> H.HashMap T.Text Ps
  -> IO (Either SomeException ReadOutcome)
withReadOnlyTransaction conn query params = do
  result <- P.trySync $ withTxMode ReadAccess conn $ \tConn -> do
    (rs, meta) <- runQuery tConn query params
    case parsedStats meta of
      Just s | containsUpdates s -> throwIO (ReadModeViolation s)
      _                          -> pure (rs, meta)
  case result of
    Right (rs, meta) -> pure $ Right (ReadOK rs meta)
    Left e -> case fromException e of
      Just (ReadModeViolation s) -> pure $ Right (ReadAbortedByWrite s)
      Nothing                    -> pure $ Left e


-- | Pool variant of 'withReadOnlyTransaction'. Acquires a connection from
-- the pool for the duration of the call. Synchronous pool-level failures
-- are captured in the returned 'Either'; asynchronous exceptions propagate.
withReadOnlyTransaction'
  :: HasCallStack
  => BoltPool
  -> T.Text
  -> H.HashMap T.Text Ps
  -> IO (Either SomeException ReadOutcome)
withReadOnlyTransaction' pool query params =
  P.trySync $
    withConnectionBeginTx pool
      (\conn -> P.beginTx conn (Begin V.empty Nothing H.empty ReadAccess Nothing Nothing))
      $ \restore tConn -> do
          (rs, meta) <- restore (runQuery tConn query params)
          case parsedStats meta of
            Just s | containsUpdates s -> do
              P.tryRollback tConn
              pure (ReadAbortedByWrite s)
            _ -> do
              _ <- P.commitTx tConn
              pure (ReadOK rs meta)


-- =====================================================================
-- Confirm-gated write transactions
-- =====================================================================

-- | Run a query in an explicit write transaction on the given connection,
-- gated by an expected affected-entity count (see 'totalAffected'). Commits
-- only when the actual count equals @expected@; otherwise rolls back and
-- returns 'WriteAbortedMismatch'.
withConfirmedWriteTransaction
  :: HasCallStack
  => Connection
  -> T.Text
  -> H.HashMap T.Text Ps
  -> Int64       -- ^ expected total affected count
  -> IO (Either SomeException WriteOutcome)
withConfirmedWriteTransaction conn query params expected = do
  result <- P.trySync $ withTxMode WriteAccess conn $ \tConn -> do
    (rs, meta) <- runQuery tConn query params
    let stats  = parsedStats meta
        actual = totalAffected stats
    if actual /= expected
      then throwIO (WriteCountMismatch expected actual stats)
      else pure (rs, meta)
  case result of
    Right (rs, meta) -> pure $ Right (WriteCommitted rs meta)
    Left e -> case fromException e of
      Just (WriteCountMismatch ex ac st) ->
        pure $ Right (WriteAbortedMismatch ex ac st)
      Nothing -> pure $ Left e


-- | Pool variant of 'withConfirmedWriteTransaction'. Synchronous pool-level
-- failures are captured in the returned 'Either'; asynchronous exceptions
-- propagate.
withConfirmedWriteTransaction'
  :: HasCallStack
  => BoltPool
  -> T.Text
  -> H.HashMap T.Text Ps
  -> Int64
  -> IO (Either SomeException WriteOutcome)
withConfirmedWriteTransaction' pool query params expected =
  P.trySync $
    withConnectionBeginTx pool
      (\conn -> P.beginTx conn (Begin V.empty Nothing H.empty WriteAccess Nothing Nothing))
      $ \restore tConn -> do
          (rs, meta) <- restore (runQuery tConn query params)
          let stats  = parsedStats meta
              actual = totalAffected stats
          if actual /= expected
            then do
              P.tryRollback tConn
              pure (WriteAbortedMismatch expected actual stats)
            else do
              _ <- P.commitTx tConn
              pure (WriteCommitted rs meta)


-- =====================================================================
-- Affected-count helper
-- =====================================================================

-- | Sum every mutation counter on a 'QueryStats' record. Used by
-- 'withConfirmedWriteTransaction' to compare actual versus expected effect.
--
-- Includes data and schema mutations within the current database (nodes,
-- relationships, properties, labels, indexes, and constraints, created and
-- removed). Excludes the derived 'containsUpdates' \/ 'containsSystemUpdates'
-- booleans and 'systemUpdates' (@CREATE DATABASE@, @CREATE USER@, etc.).
totalAffected :: Maybe QueryStats -> Int64
totalAffected Nothing  = 0
totalAffected (Just s) =
    nodesCreated s + nodesDeleted s
  + relationshipsCreated s + relationshipsDeleted s
  + propertiesSet s
  + labelsAdded s + labelsRemoved s
  + indexesAdded s + indexesRemoved s
  + constraintsAdded s + constraintsRemoved s


-- =====================================================================
-- Internals
-- =====================================================================

runQuery :: HasCallStack => Connection -> T.Text -> H.HashMap T.Text Ps -> IO (ResultSet, QueryMeta)
runQuery conn query params = do
  (fs, rs, meta) <- queryPMetaIO conn query params
  pure (ResultSet fs rs, meta)
