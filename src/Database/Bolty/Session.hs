-- | Sessions: managed transactions with automatic bookmark tracking for causal
-- consistency across cluster members.
--
-- Typical usage:
--
-- @
-- import Control.Monad (void)
-- import qualified Data.HashMap.Strict as HM
-- import Data.PackStream.Ps (toPs)
-- import Data.Text (Text)
-- import Database.Bolty
--
-- runWorkflow :: RoutingPool -> IO [Text]
-- runWorkflow rp = do
--   -- Inherits rp's target database (rpRoutingDb); explicit Just db must match rpRoutingDb.
--   sess <- createRoutingSession rp defaultSessionConfig
--   writeTransaction sess $ \\conn ->
--     runBolt conn $ execute \"CREATE (:Note {body: $b})\" (HM.singleton \"b\" (toPs (\"hi\" :: Text)))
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
  , withSessionTxConfig
  , withSessionTxOutcome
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

import           Control.Exception              (SomeException, catch, onException, throwIO)
import           Control.Monad                  (unless, void)
import           Data.Foldable                  (forM_)
import           Data.IORef                     (IORef, atomicModifyIORef', atomicWriteIORef,
                                                 newIORef, readIORef)
import           Data.Kind                      (Type)
import           Data.Text                      (Text)
import qualified Data.Vector                    as V
import           GHC.Stack                      (HasCallStack, withFrozenCallStack)

import           Database.Bolty.AccessMode      (AccessMode(..))
import qualified Database.Bolty.Connection.Pipe as P
import           Database.Bolty.Connection.Type (Connection, Error(..), TelemetryApi(..),
                                                 TxConfig(..), TxDecision, TxOutcome(..),
                                                 defaultTxConfig)
import           Database.Bolty.Internal.Wire   (txConfigToBegin)
import           Database.Bolty.Pool
import           Database.Bolty.Routing         (RoutingPool, invalidateRoutingTable,
                                                 maybeInvalidateRoutingErr, rpPoolConfig,
                                                 rpRoutingDb, withRoutingConnectionBeginTx)


-- ---------------------------------------------------------------------------
-- Bookmark management
-- ---------------------------------------------------------------------------

-- | Mutable bookmark holder for causal consistency across transactions.
-- Within a session, each committed transaction produces a bookmark that
-- supersedes all previous bookmarks.
type BookmarkManager :: Type
newtype BookmarkManager = BookmarkManager (IORef [Text])

-- | Create a bookmark manager with optional initial bookmarks.
newBookmarkManager :: [Text] -> IO BookmarkManager
newBookmarkManager initial = BookmarkManager <$> newIORef initial

-- | Get the current bookmarks.
getBookmarks :: BookmarkManager -> IO [Text]
getBookmarks (BookmarkManager ref) = readIORef ref

-- | Replace the current bookmarks with the new one from a @COMMIT@ response.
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
--
-- __Concurrency note:__ A 'Session' is lightweight and intended for sequential
-- transactions within a single logical request or task (matching the Neo4j
-- driver specification). Do not run concurrent transactions on the same
-- 'Session' handle, as bookmark updates are last-write-wins; create a separate
-- 'Session' per concurrent task sharing the underlying 'BoltPool' or
-- 'RoutingPool'.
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

-- | Read-only accessor for the effective session configuration (internal).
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
-- match 'rpRoutingDb' or 'WrongMessageFormat' is thrown.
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

-- | Run a read transaction. Uses 'ReadAccess' for routing. Automatically
-- handles @BEGIN@, @COMMIT@, @ROLLBACK@, bookmark propagation, and retries on
-- transient failures.
readTransaction :: HasCallStack => Session -> (Connection -> IO a) -> IO a
readTransaction session = withSessionTxConfig session defaultTxConfig { txMode = ReadAccess }


-- | Run a write transaction. Uses 'WriteAccess' for routing. Automatically
-- handles @BEGIN@, @COMMIT@, @ROLLBACK@, bookmark propagation, and retries on
-- transient failures.
writeTransaction :: HasCallStack => Session -> (Connection -> IO a) -> IO a
writeTransaction session = withSessionTxConfig session defaultTxConfig { txMode = WriteAccess }


resolveSessionDb :: HasCallStack => Session -> Maybe Text -> IO (Maybe Text)
resolveSessionDb Session{_sPool, _sConfig} mDb = withFrozenCallStack $
  case (mDb, database _sConfig) of
    (Nothing, sDb) -> pure sDb
    (Just tDb, Just sDb)
      | tDb == sDb -> pure (Just tDb)
      | otherwise  -> throwIO $ WrongMessageFormat $
          "TxConfig txDatabase (" <> tDb <> ") does not match Session database (" <> sDb <> ")"
    (Just tDb, Nothing) -> case _sPool of
      DirectPool _ -> pure (Just tDb)
      RoutedPool _ -> throwIO $ WrongMessageFormat $
        "TxConfig txDatabase (" <> tDb <> ") does not match RoutingPool routingDb (Nothing / default database)"


mergeSessionBookmarks :: BookmarkManager -> V.Vector Text -> IO (V.Vector Text)
mergeSessionBookmarks bmMgr extraBms = do
  sessionBms <- getBookmarks bmMgr
  let base = V.fromList sessionBms
  pure $ if V.null extraBms then base else base <> extraBms


sendSessionTelemetryOnce :: IORef Bool -> (forall x. IO x -> IO x) -> Connection -> IO ()
sendSessionTelemetryOnce sentRef restore conn = do
  alreadySent <- atomicModifyIORef' sentRef (True,)
  unless alreadySent $
    void $ P.trySync (restore (P.sendTelemetry conn ManagedTransactions))


maybeInvalidateSessionPool :: SessionPool -> SomeException -> IO ()
maybeInvalidateSessionPool (DirectPool _) _     = pure ()
maybeInvalidateSessionPool (RoutedPool rp) err  = maybeInvalidateRoutingErr rp err


-- | Run a retrying managed transaction on a 'Session' with full 'TxConfig'
-- options (mode, timeout, metadata, extra bookmarks, database, impersonation).
--
-- Inherits the session's database when @txDatabase@ is 'Nothing' (rejecting
-- mismatched explicit databases with 'WrongMessageFormat'), merges session
-- bookmarks with @txBookmarks@, updates the session bookmark on commit, and
-- sends @ManagedTransactions@ telemetry once.
withSessionTxConfig :: HasCallStack => Session -> TxConfig -> (Connection -> IO a) -> IO a
withSessionTxConfig sess@Session{_sPool, _sBookmarks, _sRetry, _sTelemetrySent} txCfg action = do
  effectiveDb <- resolveSessionDb sess (txDatabase txCfg)
  let beginWithBookmarks conn = do
        bms <- mergeSessionBookmarks _sBookmarks (txBookmarks txCfg)
        P.beginTx conn $ txConfigToBegin txCfg { txDatabase = effectiveDb, txBookmarks = bms }
      invalidatePool (RoutedPool rp) = Just (invalidateRoutingTable rp)
      invalidatePool (DirectPool _)  = Nothing
  retryTxLoop _sRetry (invalidatePool _sPool) $
    withSessionBeginTx _sPool (txMode txCfg) beginWithBookmarks $ \restore conn -> do
      res <- restore (action conn) `onException` P.tryRollback conn
      mbBookmark <- P.commitTx conn `onException` P.tryRollback conn
      forM_ mbBookmark (updateBookmark _sBookmarks)
      sendSessionTelemetryOnce _sTelemetrySent restore conn
      pure res


-- | Run a single-attempt (non-retrying) explicit-decision transaction on a
-- 'Session' with full 'TxConfig' options.
--
-- On a routed session, retries once after refreshing the routing table if all
-- cached servers fail or a per-address pool is evicted before @BEGIN@ succeeds
-- (never re-running the user callback). Updates the session bookmark and sends
-- @ManagedTransactions@ telemetry only on 'TxCommitted'; leaves session
-- bookmarks untouched on 'TxRolledBack' or 'TxCommitUnconfirmed'.
withSessionTxOutcome
  :: HasCallStack
  => Session
  -> TxConfig
  -> (Connection -> IO (a, TxDecision))
  -> IO (TxOutcome a)
withSessionTxOutcome sess@Session{_sPool, _sBookmarks, _sTelemetrySent} txCfg action = do
  effectiveDb <- resolveSessionDb sess (txDatabase txCfg)
  let beginWithBookmarks conn = do
        bms <- mergeSessionBookmarks _sBookmarks (txBookmarks txCfg)
        P.beginTx conn $ txConfigToBegin txCfg { txDatabase = effectiveDb, txBookmarks = bms }
      runOnce =
        withSessionBeginTx _sPool (txMode txCfg) beginWithBookmarks $ \restore conn -> do
          bodyRes <- P.trySync (restore (action conn)) `onException` P.tryRollback conn
          case bodyRes of
            Left err -> do
              maybeInvalidateSessionPool _sPool err
              P.tryRollback conn
              throwIO err
            Right (val, decision) -> do
              outcome <- P.finishTxOutcome conn restore (maybeInvalidateSessionPool _sPool) val decision
              case outcome of
                TxCommitted _ mbBookmark -> do
                  forM_ mbBookmark (updateBookmark _sBookmarks)
                  sendSessionTelemetryOnce _sTelemetrySent restore conn
                TxRolledBack _          -> pure ()
                TxCommitUnconfirmed _ _ -> pure ()
              pure outcome
  case _sPool of
    DirectPool _ -> runOnce `catch` \(PreBeginUnavailable orig) -> throwIO orig
    RoutedPool _ ->
      runOnce `catch` \(PreBeginUnavailable _) ->
        runOnce `catch` \(PreBeginUnavailable orig) -> throwIO orig


withSessionBeginTx
  :: HasCallStack
  => SessionPool
  -> AccessMode
  -> (Connection -> IO ())
  -> ((forall x. IO x -> IO x) -> Connection -> IO a)
  -> IO a
withSessionBeginTx (DirectPool pool) _mode = withConnectionBeginTx pool
withSessionBeginTx (RoutedPool rp) mode    = withRoutingConnectionBeginTx rp mode
