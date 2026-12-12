-- | Sessions: managed transactions with automatic bookmark tracking for causal
-- consistency across cluster members.
--
-- Typical usage:
--
-- @
-- import Control.Monad (void)
-- import qualified Data.HashMap.Lazy as H
-- import Data.PackStream.Ps (toPs)
-- import Data.Text (Text)
-- import Database.Bolty
--
-- runWorkflow :: RoutingPool -> IO [Text]
-- runWorkflow rp = do
--   -- Inherits rp's target database (rpRoutingDb); explicit Just db must match rpRoutingDb.
--   sess <- createRoutingSession rp defaultSessionConfig
--   writeTransaction sess $ \\conn ->
--     runBolt conn $ execute \"CREATE (:Note {body: $b})\" (H.singleton \"b\" (toPs (\"hi\" :: Text)))
--   -- Subsequent readTransaction receives the write's bookmark automatically,
--   -- guaranteeing causal consistency even when routed to a read replica.
--   void $ readTransaction sess $ \\conn ->
--     runBolt conn $ queryWith (field \"body\" text) \"MATCH (n:Note) RETURN n.body AS body\" mempty
--   -- Pass bookmarks to another session if causal consistency spans requests:
--   getLastBookmarks sess
-- @
module Database.Bolty.Session
  ( -- * Bookmark management
    BookmarkManager
  , newBookmarkManager
  , getBookmarks
  , updateBookmark
    -- * Session
  , Session
  , SessionConfig(..)
  , defaultSessionConfig
  , createSession
  , createRoutingSession
    -- * Managed transactions
  , readTransaction
  , writeTransaction
    -- * Querying
  , getLastBookmarks
    -- * Internals (exported for companion packages such as @bolty-streamly@)
  , SessionPool(..)
  , sPool
  , sBookmarks
  , sConfig
  , sRetry
  , sTelemetrySent
  ) where

import           Control.Exception              (onException, throwIO)
import           Control.Monad                  (unless, void)
import           Data.Foldable                  (forM_)
import qualified Data.HashMap.Lazy              as H
import           Data.IORef                     (IORef, atomicModifyIORef', atomicWriteIORef,
                                                 newIORef, readIORef)
import           Data.Kind                      (Type)
import           Data.Text                      (Text)
import qualified Data.Vector                    as V
import           GHC.Stack                      (HasCallStack, withFrozenCallStack)

import           Database.Bolty.AccessMode      (AccessMode(..))
import qualified Database.Bolty.Connection.Pipe as P
import           Database.Bolty.Connection.Type (Connection, Error(WrongMessageFormat))
import           Database.Bolty.Message.Request (Begin(Begin), TelemetryApi(..))
import           Database.Bolty.Pool
import           Database.Bolty.Routing         (RoutingPool, invalidateRoutingTable, rpPoolConfig,
                                                 rpRoutingDb, withRoutingConnectionBeginTx)


-- ---------------------------------------------------------------------------
-- Bookmark management
-- ---------------------------------------------------------------------------

-- | Mutable bookmark holder for causal consistency across transactions.
-- Within a session, each committed transaction produces a bookmark that
-- supersedes all previous bookmarks. The manager tracks the latest
-- bookmark(s) so they can be passed to the next transaction's BEGIN.
type BookmarkManager :: Type
newtype BookmarkManager = BookmarkManager (IORef [Text])

-- | Create a bookmark manager with optional initial bookmarks.
newBookmarkManager :: [Text] -> IO BookmarkManager
newBookmarkManager initial = BookmarkManager <$> newIORef initial

-- | Get the current bookmarks.
getBookmarks :: BookmarkManager -> IO [Text]
getBookmarks (BookmarkManager ref) = readIORef ref

-- | Replace the current bookmarks with the new one from a COMMIT response.
updateBookmark :: BookmarkManager -> Text -> IO ()
updateBookmark (BookmarkManager ref) bm = atomicWriteIORef ref [bm]


-- ---------------------------------------------------------------------------
-- Session
-- ---------------------------------------------------------------------------

-- | Session configuration.
type SessionConfig :: Type
data SessionConfig = SessionConfig
  { database         :: !(Maybe Text)
  -- ^ Database to use ('Nothing' = server default database).
  , sessionBookmarks :: ![Text]
  -- ^ Initial bookmarks for causal consistency (e.g. from a previous session).
  }

-- | Default session configuration: default database, no initial bookmarks.
defaultSessionConfig :: SessionConfig
defaultSessionConfig = SessionConfig
  { database         = Nothing
  , sessionBookmarks = []
  }


-- | Which pool type the session uses (internal).
type SessionPool :: Type
data SessionPool
  = DirectPool !BoltPool
  | RoutedPool !RoutingPool

-- | A session bundles a connection pool with bookmark management and configuration.
-- Sessions track bookmarks automatically across managed transactions
-- ('readTransaction', 'writeTransaction') to ensure causal consistency.
type Session :: Type
data Session = Session
  { _sPool          :: !SessionPool
  , _sBookmarks     :: !BookmarkManager
  , _sConfig        :: !SessionConfig
  , _sRetry         :: !RetryConfig
  , _sTelemetrySent :: !(IORef Bool)
  }

-- | Read-only accessor for the underlying direct or routing connection pool (internal).
sPool :: Session -> SessionPool
sPool = _sPool

-- | Read-only accessor for the bookmark manager tracking causal-consistency tokens (internal).
sBookmarks :: Session -> BookmarkManager
sBookmarks = _sBookmarks

-- | Read-only accessor for the effective session configuration, including resolved target database (internal).
sConfig :: Session -> SessionConfig
sConfig = _sConfig

-- | Read-only accessor for the retry configuration inherited from the underlying pool (internal).
sRetry :: Session -> RetryConfig
sRetry = _sRetry

-- | Read-only accessor tracking whether managed-transaction telemetry has already been sent (internal).
sTelemetrySent :: Session -> IORef Bool
sTelemetrySent = _sTelemetrySent


-- | Create a session using a direct (non-routing) connection pool.
createSession :: BoltPool -> SessionConfig -> IO Session
createSession pool cfg = do
  bm <- newBookmarkManager (sessionBookmarks cfg)
  ts <- newIORef False
  pure Session
    { _sPool          = DirectPool pool
    , _sBookmarks     = bm
    , _sConfig        = cfg
    , _sRetry         = bpRetryConfig pool
    , _sTelemetrySent = ts
    }


-- | Create a session using a routing-aware connection pool.
-- When @database cfg@ is 'Nothing', the session inherits the routing pool's
-- target database ('rpRoutingDb'). When @database cfg@ is @Just db@, it must
-- match 'rpRoutingDb' or 'WrongMessageFormat' is thrown so transactions cannot
-- silently route using one database's topology while executing against another.
createRoutingSession :: HasCallStack => RoutingPool -> SessionConfig -> IO Session
createRoutingSession rp cfg = withFrozenCallStack $ do
  effectiveDb <- case (database cfg, rpRoutingDb rp) of
    (Nothing, rDb) -> pure rDb
    (Just sDb, Just rDb)
      | sDb == rDb -> pure (Just sDb)
      | otherwise  -> throwIO $ WrongMessageFormat $
          "SessionConfig database (" <> sDb <> ") does not match RoutingPool routingDb (" <> rDb <> ")"
    (Just sDb, Nothing) -> throwIO $ WrongMessageFormat $
      "SessionConfig database (" <> sDb <> ") does not match RoutingPool routingDb (Nothing / default database)"
  bm <- newBookmarkManager (sessionBookmarks cfg)
  ts <- newIORef False
  pure Session
    { _sPool          = RoutedPool rp
    , _sBookmarks     = bm
    , _sConfig        = cfg { database = effectiveDb }
    , _sRetry         = retryConfig (rpPoolConfig rp)
    , _sTelemetrySent = ts
    }


-- | Get the last bookmarks from the session. Pass these to a new session's
-- 'SessionConfig' to ensure the new session sees all committed writes.
getLastBookmarks :: Session -> IO [Text]
getLastBookmarks Session{_sBookmarks} = getBookmarks _sBookmarks


-- ---------------------------------------------------------------------------
-- Managed transactions
-- ---------------------------------------------------------------------------

-- | Run a read transaction. Uses 'ReadAccess' for routing (directs to
-- read replicas in a cluster). Automatically handles BEGIN, COMMIT,
-- ROLLBACK, bookmark propagation, and retries on transient failures.
readTransaction :: HasCallStack => Session -> (Connection -> IO a) -> IO a
readTransaction session = managedTransaction session ReadAccess


-- | Run a write transaction. Uses 'WriteAccess' for routing (directs to
-- the leader in a cluster). Automatically handles BEGIN, COMMIT,
-- ROLLBACK, bookmark propagation, and retries on transient failures.
writeTransaction :: HasCallStack => Session -> (Connection -> IO a) -> IO a
writeTransaction session = managedTransaction session WriteAccess


-- | Internal: run a managed transaction with the given access mode.
-- Re-acquires a connection on each retry so that routing errors (NotALeader,
-- DatabaseUnavailable) result in fresh routing table lookups.
managedTransaction :: HasCallStack => Session -> AccessMode -> (Connection -> IO a) -> IO a
managedTransaction Session{_sPool, _sBookmarks, _sConfig, _sRetry, _sTelemetrySent} mode action =
  retryTxLoop _sRetry (invalidatePool _sPool) $
    withSessionBeginTx _sPool mode beginWithBookmarks $ \restore conn -> do
      res <- restore (action conn) `onException` P.tryRollback conn
      -- Commit and update bookmark while masked so an async exception
      -- cannot drop the committed bookmark.
      mbBookmark <- P.commitTx conn `onException` P.tryRollback conn
      forM_ mbBookmark (updateBookmark _sBookmarks)
      -- Send best-effort telemetry unmasked after first successful managed
      -- transaction; never fail or retry an already-committed transaction if
      -- telemetry errors.
      alreadySent <- atomicModifyIORef' _sTelemetrySent (True,)
      unless alreadySent $
        void $ P.trySync (restore (P.sendTelemetry conn ManagedTransactions))
      pure res
  where
    beginWithBookmarks conn = do
      bms <- getBookmarks _sBookmarks
      P.beginTx conn $ Begin (V.fromList bms) Nothing H.empty mode (database _sConfig) Nothing

    invalidatePool (RoutedPool rp) = Just (invalidateRoutingTable rp)
    invalidatePool (DirectPool _)  = Nothing


-- | Acquire a connection and run @BEGIN@ based on pool type and access mode,
-- retrying stale idle connections on @BEGIN@ while never silently re-executing
-- a transaction after @BEGIN@ succeeds.
withSessionBeginTx
  :: HasCallStack
  => SessionPool
  -> AccessMode
  -> (Connection -> IO ())
  -> ((forall x. IO x -> IO x) -> Connection -> IO a)
  -> IO a
withSessionBeginTx (DirectPool pool) _mode = withConnectionBeginTx pool
withSessionBeginTx (RoutedPool rp) mode    = withRoutingConnectionBeginTx rp mode
