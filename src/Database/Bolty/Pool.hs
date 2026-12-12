-- | Connection pooling with health-check validation, max-lifetime recycling,
-- observability hooks, and retry configuration.
--
-- Typical setup:
--
-- @
-- import Data.Default (def)
-- import Control.Exception (bracket)
-- import Validation (Validation(..))
-- import Database.Bolty
--
-- main :: IO ()
-- main = do
--   let cfg = def { host = \"127.0.0.1\", scheme = Basic \"neo4j\" \"password\" }
--   vc <- case validateConfig cfg of
--     Success v -> pure v
--     Failure e -> fail (show e)
--   let poolCfg = defaultPoolConfig
--         { maxConnections = 16
--         , validationStrategy = PingIfIdle 30
--         , poolEventLogger = Just (\\ev -> putStrLn (\"pool event: \" <> show ev))
--         }
--   bracket (createPool vc poolCfg) destroyPool $ \\pool ->
--     withTransaction' pool $ \\conn ->
--       runBolt conn $ execute \"CREATE (:Ping)\" mempty
-- @
module Database.Bolty.Pool
  ( BoltPool
  , bpRetryConfig
  , PoolConfig(..)
  , defaultPoolConfig
  , ValidationStrategy(..)
  , RetryConfig(..)
  , defaultRetryConfig
  , PoolCounters(..)
  , PoolEvent(..)
  , createPool
  , destroyPool
  , withConnection
  , CheckedOutConnection
  , cocConnection
  , acquireConnection
  , releaseConnection
  , releaseConnectionOnError
  , poolCounters
    -- * Internals (exported for testing, routing, and sessions)
  , validatePoolConfig
  , createPoolWithHint
  , withConnectionBeginTx
  , PreBeginUnavailable(..)
  , retryTxLoop
  , isConnectionError
  , computeMaxLifetimeNs
  , clampInitialDelay
  , nextRetryDelay
  , firePoolEventTo
  , catchConnectFailure
  ) where

import           Control.Concurrent             (threadDelay)
import           Control.Exception              (Exception, Handler(..), IOException, SomeAsyncException,
                                                 SomeException, bracket, catches, finally, fromException,
                                                 mask, mask_, onException, throwIO, try,
                                                 uninterruptibleMask_)
import           Control.Monad                  (void, when)
import           Data.Foldable                  (forM_)
import           Data.Int                       (Int64)
import           Data.IORef                     (IORef, atomicModifyIORef', atomicWriteIORef, newIORef,
                                                 readIORef)
import           Data.Kind                      (Type)
import           Data.Ord                       (clamp)
import           Data.Pool                      (Pool)
import qualified Data.Pool                      as Pool
import           Data.Word                      (Word64)
import           GHC.Clock                      (getMonotonicTimeNSec)
import           GHC.Stack                      (HasCallStack, withFrozenCallStack)

import qualified Database.Bolty.Connection.Pipe as P
import           Database.Bolty.Connection.Pipe (connectionCreatedAt, connectionLastActivity,
                                                 connectionServerIdleTimeout, touchConnection)
import           Database.Bolty.Connection.Type (Connection(server_state), Error(..), ServerState(..),
                                                 ValidatedConfig(..), isRoutingError, isTransient)


-- | Configuration for retry logic on transient failures.
type RetryConfig :: Type
data RetryConfig = RetryConfig
  { maxRetries   :: !Int
  -- ^ Maximum number of retry attempts. Default: 5.
  , initialDelay :: !Int
  -- ^ Initial delay in microseconds before first retry. Default: 200000 (200ms).
  , maxDelay     :: !Int
  -- ^ Maximum delay in microseconds between retries. Default: 5000000 (5s).
  }
  deriving stock (Show, Eq)

-- | Default retry configuration: 5 retries, 200ms initial delay, 5s max delay.
defaultRetryConfig :: RetryConfig
defaultRetryConfig = RetryConfig
  { maxRetries   = 5
  , initialDelay = 200_000
  , maxDelay     = 5_000_000
  }

-- | Clamp initial retry delay to @[0, max 0 maxDelay]@.
clampInitialDelay :: RetryConfig -> Int
clampInitialDelay RetryConfig{initialDelay, maxDelay} =
  clamp (0, max 0 maxDelay) initialDelay

-- | Compute the next doubled retry delay without signed 'Int' overflow,
-- clamped to @[0, max 0 maxDelay]@.
nextRetryDelay :: Int -> Int -> Int
nextRetryDelay maxD curDelay =
  let cap = max 0 maxD
      d   = max 0 curDelay
  in if d >= cap || d > maxBound `div` 2
       then cap
       else min cap (d * 2)


-- | Strategy for validating connections checked out from the pool.
type ValidationStrategy :: Type
data ValidationStrategy
  = AlwaysPing
  -- ^ Always send RESET to verify connection health on checkout.
  | PingIfIdle !Int
  -- ^ Only ping if the connection has been idle for at least N seconds.
  -- Avoids a round-trip on recently-used connections while still catching stale ones.
  | NeverPing
  -- ^ Never ping on checkout. Fastest, relies on stale-connection retry on error.
  deriving stock (Show, Eq)


-- | Configuration for a connection pool.
type PoolConfig :: Type
data PoolConfig = PoolConfig
  { maxConnections     :: !Int
  -- ^ Maximum number of open connections in the pool. Default: 10.
  , idleTimeout        :: !Double
  -- ^ Seconds before an unused connection is closed. Default: 60.
  , maxPingRetries     :: !Int
  -- ^ How many stale connections to discard and retry before failing. Default: 1.
  , retryConfig        :: !RetryConfig
  -- ^ Retry configuration for transient transaction failures.
  , validationStrategy :: !ValidationStrategy
  -- ^ How to validate connections on checkout. Default: @PingIfIdle 30@.
  , fetchSize          :: !Int64
  -- ^ Maximum records per PULL batch (-1 for unlimited). Default: 1000.
  , maxLifetime        :: !Double
  -- ^ Maximum lifetime of a connection in seconds before it is proactively
  -- recycled on checkout (even if actively used). Default: 3600 (1 hour).
  -- Set to @0@ to disable lifetime recycling.
  -- Prevents long-lived connections from accumulating server-side state or
  -- hitting cloud load-balancer / NAT timeouts.
  , poolEventLogger    :: !(Maybe (PoolEvent -> IO ()))
  -- ^ Optional callback fired on notable pool lifecycle events (connect
  -- failures, ping validation failures, max-lifetime recycles, retry
  -- exhaustion). Default: 'Nothing'.
  --
  -- Synchronous exceptions thrown by the callback are swallowed so an
  -- observability bug can never break connection checkout; asynchronous
  -- exceptions propagate normally.
  }

-- | Notable pool lifecycle events emitted to 'poolEventLogger'.
type PoolEvent :: Type
data PoolEvent
  = PoolConnectFailed !SomeException
  -- ^ Opening a new Bolt connection to the server failed (network error,
  -- timeout, TLS\/auth failure). Fired right before the exception propagates.
  | PoolValidationFailed
  -- ^ A checked-out connection failed its health-check ping ('Database.Bolty.Connection.Pipe.ping') and
  -- was discarded; the pool will acquire a replacement.
  | PoolLifetimeRecycle
  -- ^ A checked-out connection exceeded 'maxLifetime' and was proactively
  -- discarded in favour of a fresh connection.
  | PoolRetriesExhausted
  -- ^ 'maxPingRetries' consecutive checkout attempts failed validation;
  -- 'withConnection' \/ 'acquireConnection' is about to fail.
  deriving stock (Show)

-- | Default pool configuration: 10 max connections, 60s idle timeout, 1 ping retry,
-- PingIfIdle 30s validation, fetchSize 1000, maxLifetime 3600s, no event logger.
defaultPoolConfig :: PoolConfig
defaultPoolConfig = PoolConfig
  { maxConnections     = 10
  , idleTimeout        = 60
  , maxPingRetries     = 1
  , retryConfig        = defaultRetryConfig
  , validationStrategy = PingIfIdle 30
  , fetchSize          = 1000
  , maxLifetime        = 3600
  , poolEventLogger    = Nothing
  }


-- | Fire a 'PoolEvent' to the given optional callback. Synchronous exceptions
-- from the callback are swallowed so observability can never disrupt pool
-- checkout; asynchronous exceptions still propagate.
firePoolEventTo :: Maybe (PoolEvent -> IO ()) -> PoolEvent -> IO ()
firePoolEventTo mCb ev = forM_ mCb (\cb -> void $ P.trySync (cb ev))

firePoolEvent :: BoltPool -> PoolEvent -> IO ()
firePoolEvent bp = firePoolEventTo (bpEventLogger bp)


-- | A pool of Neo4j connections with health-check and retry configuration.
type BoltPool :: Type
data BoltPool = BoltPool
  { bpPool           :: !(Pool Connection)
  , bpMaxConnections :: !Int
  , bpMaxRetries     :: !Int
  , _bpRetryConfig   :: !RetryConfig
  , bpValidation     :: !ValidationStrategy
  , bpMaxLifetimeNs  :: !Word64
  , bpActiveConns    :: !(IORef Int)
  , bpTotalAcqs      :: !(IORef Int)
  , bpTotalWaitNs    :: !(IORef Word64)
  , bpCheckedOut     :: !(IORef [Connection])
  -- ^ Strong references to connections checked out via 'acquireConnection',
  -- preventing GHC GC from running underlying Socket finalizers in the same
  -- GC cycle as a caller's stream/bracket finalizer before 'releaseConnection'
  -- returns the connection to the pool.
  , bpClosed         :: !(IORef Bool)
  -- ^ Set to 'True' by 'destroyPool' so new checkouts fail fast and in-flight
  -- connections are destroyed immediately on return rather than stranded idle.
  , bpEventLogger    :: !(Maybe (PoolEvent -> IO ()))
  }

-- | Read-only accessor for the retry configuration used for transient
-- transaction failures on this 'BoltPool'.
bpRetryConfig :: BoltPool -> RetryConfig
bpRetryConfig = _bpRetryConfig


-- | Snapshot of pool-level counters.
type PoolCounters :: Type
data PoolCounters = PoolCounters
  { pcActive      :: !Int
  -- ^ Number of connections currently checked out.
  , pcTotalAcqs   :: !Int
  -- ^ Lifetime count of validated connection acquisitions.
  , pcTotalWaitNs :: !Word64
  -- ^ Cumulative time spent waiting to acquire connections, in nanoseconds.
  }
  deriving stock (Show, Eq)


-- | Create a connection pool from a validated configuration and pool settings.
-- Probes the server once to check for the @connection.recv_timeout_seconds@
-- hint; if present, caps 'idleTimeout' to @(serverHint - 5)@ seconds and
-- 'maxLifetime' to @(serverHint * 2)@ seconds.
createPool :: HasCallStack => ValidatedConfig -> PoolConfig -> IO BoltPool
createPool = createPoolInternal True Nothing

-- | Internal pool creation with an already-known server idle-timeout hint
-- (skipping the initial probe). Used by "Database.Bolty.Routing" for
-- per-address pools.
createPoolWithHint :: HasCallStack => Maybe Int -> ValidatedConfig -> PoolConfig -> IO BoltPool
createPoolWithHint = createPoolInternal False

-- | Compute the effective connection max lifetime in nanoseconds from a
-- configured 'maxLifetime' (seconds) and an optional server idle timeout hint
-- (seconds). Returns @0@ when disabled (non-positive, @NaN@, or infinite), and
-- clamps extreme finite values to @maxBound :: Word64@.
computeMaxLifetimeNs :: Double -> Maybe Int -> Word64
computeMaxLifetimeNs configured serverHint
  | isNaN configured || isInfinite configured || configured <= 0 = 0
  | otherwise =
      let capped = case serverHint of
            Just serverSecs | serverSecs > 0 ->
              min configured (fromIntegral serverSecs * 2)
            _ -> configured
          nsDouble = capped * 1_000_000_000
      in if isNaN nsDouble || isInfinite nsDouble
           then maxBound
           else
             let nsInt :: Integer
                 nsInt = round nsDouble
             in if nsInt >= toInteger (maxBound :: Word64)
                  then maxBound
                  else max 1 (fromInteger nsInt)

-- | Validate 'PoolConfig' fields before creating a 'BoltPool' or
-- t'Database.Bolty.Routing.RoutingPool'.
-- Throws 'WrongMessageFormat' if @fetchSize@ is @0@ or @< -1@, @maxConnections <= 0@,
-- or @idleTimeout@ is non-positive, @NaN@, or infinite.
validatePoolConfig :: HasCallStack => PoolConfig -> IO ()
validatePoolConfig PoolConfig{maxConnections, idleTimeout, fetchSize = fs} = withFrozenCallStack $ do
  when (fs == 0 || fs < -1) $
    throwIO $ WrongMessageFormat "PoolConfig fetchSize must be > 0 or -1"
  when (maxConnections <= 0) $
    throwIO $ WrongMessageFormat "PoolConfig maxConnections must be > 0"
  when (isNaN idleTimeout || isInfinite idleTimeout || idleTimeout <= 0) $
    throwIO $ WrongMessageFormat "PoolConfig idleTimeout must be finite and > 0"

createPoolInternal :: HasCallStack => Bool -> Maybe Int -> ValidatedConfig -> PoolConfig -> IO BoltPool
createPoolInternal doProbe knownHint cfg0 pc = do
  validatePoolConfig pc
  let PoolConfig{maxConnections, idleTimeout, maxPingRetries, retryConfig, validationStrategy, fetchSize = fs, maxLifetime, poolEventLogger = eventLogger} = pc
  let cfg = cfg0 { vcFetchSize = fs }
  closedRef <- newIORef False
  let connectRaw = P.connect cfg `catchConnectFailure` eventLogger
      create = do
        closed <- readIORef closedRef
        when closed $
          throwIO $ InvalidState Disconnected "BoltPool has been destroyed"
        connectRaw
  serverHint <- if doProbe
    then do
      probeRes <- P.trySync $
        bracket connectRaw P.close (pure . connectionServerIdleTimeout)
      case probeRes of
        Right hint -> pure hint
        Left _     -> pure Nothing
    else pure knownHint
  let effectiveIdle = case serverHint of
        Just serverSecs | serverSecs > 0 ->
          min idleTimeout (max 1 (fromIntegral (serverSecs - 5)))
        _ -> idleTimeout
  let maxLifetimeNs = computeMaxLifetimeNs maxLifetime serverHint
  let poolCfg = Pool.setNumStripes (Just 1)
              $ Pool.defaultPoolConfig
                  create
                  P.close
                  effectiveIdle
                  maxConnections
  pool <- Pool.newPool poolCfg
  activeRef     <- newIORef 0
  acqRef        <- newIORef 0
  waitRef       <- newIORef 0
  checkedOutRef <- newIORef []
  pure BoltPool
    { bpPool           = pool
    , bpMaxConnections = maxConnections
    , bpMaxRetries     = maxPingRetries
    , _bpRetryConfig   = retryConfig
    , bpValidation     = validationStrategy
    , bpMaxLifetimeNs  = maxLifetimeNs
    , bpActiveConns    = activeRef
    , bpTotalAcqs      = acqRef
    , bpTotalWaitNs    = waitRef
    , bpCheckedOut     = checkedOutRef
    , bpClosed         = closedRef
    , bpEventLogger    = eventLogger
    }


-- | Wrap a connect action so a synchronous failure fires 'PoolConnectFailed'
-- through the supplied logger (if any) and then re-raises the original
-- exception. Asynchronous exceptions propagate directly without firing
-- 'PoolConnectFailed'.
catchConnectFailure :: IO a -> Maybe (PoolEvent -> IO ()) -> IO a
catchConnectFailure action Nothing = action
catchConnectFailure action mLogger = do
  r <- P.trySync action
  case r of
    Right v  -> pure v
    Left exc -> do
      firePoolEventTo mLogger (PoolConnectFailed exc)
      throwIO exc


-- | Destroy the pool, marking it closed and closing all idle connections.
-- Any connections still checked out keep their GC pins until released and are
-- destroyed immediately upon return rather than placed back in the pool.
destroyPool :: BoltPool -> IO ()
destroyPool BoltPool{bpPool, bpClosed} = mask_ $ do
  atomicWriteIORef bpClosed True
  Pool.destroyAllResources bpPool

-- | Return a healthy 'Ready' connection to the pool when @allowReturn@ is
-- 'True' and the pool is still open; otherwise destroy it immediately.
-- Re-checks 'bpClosed' after 'Pool.putResource' to close the TOCTOU window
-- against a concurrent 'destroyPool'. Must be called under 'mask' \/ 'mask_'.
returnOrDestroy :: BoltPool -> Pool.LocalPool Connection -> Connection -> Bool -> IO ()
returnOrDestroy BoltPool{bpPool, bpClosed} localPool conn allowReturn = do
  st <- P.getState conn
  closed <- readIORef bpClosed
  if allowReturn && st == Ready && not closed
    then do
      touchConnection conn
      uninterruptibleMask_ $ Pool.putResource localPool conn
      closedAfter <- readIORef bpClosed
      when closedAfter $ void $ P.trySync (Pool.destroyAllResources bpPool)
    else
      Pool.destroyResource bpPool localPool conn


-- | Shared validated checkout core used by both 'withConnection' and
-- 'acquireConnection'. Must be called under 'mask', receiving its @restore@.
-- On success, 'bpActiveConns' has been incremented by 1 and 'bpTotalAcqs' by 1.
checkoutValidated
  :: BoltPool
  -> (forall x. IO x -> IO x)
  -> IO (Connection, Pool.LocalPool Connection)
checkoutValidated bp@BoltPool{bpPool, bpMaxConnections, bpMaxRetries, bpValidation, bpMaxLifetimeNs, bpActiveConns, bpTotalAcqs, bpTotalWaitNs, bpClosed} restore =
  go (maxPingAttempts bpMaxRetries) bpMaxConnections
  where
    go n _ | n <= 0 = do
      restore $ firePoolEvent bp PoolRetriesExhausted
      fail "BoltPool: no healthy connection available"
    go n recyclesLeft = do
      closedBefore <- readIORef bpClosed
      when closedBefore $
        throwIO $ InvalidState Disconnected "BoltPool has been destroyed"
      t0 <- getMonotonicTimeNSec
      (conn, localPool) <- Pool.takeResource bpPool
      t1 <- getMonotonicTimeNSec
      atomicModifyIORef' bpActiveConns $ \x -> (x + 1, ())
      atomicModifyIORef' bpTotalWaitNs $ \x -> (x + (t1 - t0), ())
      let decActive     = atomicModifyIORef' bpActiveConns $ \x -> (x - 1, ())
          destroyAndDec = Pool.destroyResource bpPool localPool conn `finally` decActive
      closedNow <- readIORef bpClosed
      when closedNow $ do
        destroyAndDec
        throwIO $ InvalidState Disconnected "BoltPool has been destroyed"
      let age = t1 - connectionCreatedAt conn
      if bpMaxLifetimeNs > 0 && age > bpMaxLifetimeNs && recyclesLeft > 0
        then do
          destroyAndDec
          restore $ firePoolEvent bp PoolLifetimeRecycle
          go n (recyclesLeft - 1)
        else do
          healthy <- (restore $ do
            shouldPing <- needsPing bpValidation conn
            if shouldPing then P.ping conn else pure True) `onException` destroyAndDec
          if healthy
            then do
              atomicModifyIORef' bpTotalAcqs $ \x -> (x + 1, ())
              pure (conn, localPool)
            else do
              destroyAndDec
              restore $ firePoolEvent bp PoolValidationFailed
              go (n - 1) recyclesLeft


-- | Acquire a healthy connection from the pool, run an action, then release it.
-- Validates the connection using the configured 'ValidationStrategy'.
-- On connection failure ('IOException' or 'TimeOut') during the action,
-- discards the dead connection and retries once with a fresh one.
--
-- __Idempotency note:__ because a 'TimeOut' or transport drop can occur after
-- the server has already processed a request, only use 'withConnection' directly
-- for idempotent operations (or handle idempotency yourself). Pooled explicit
-- transaction helpers ('Database.Bolty.withTransaction'',
-- 'Database.Bolty.withReadTransaction'', 'Database.Bolty.Routing.withRoutingTransaction',
-- 'Database.Bolty.Session.readTransaction', 'Database.Bolty.Session.writeTransaction',
-- and "Database.Bolty.Guarded" pool wrappers) retry dead idle connections only on
-- @BEGIN@ (via 'withConnectionBeginTx' \/ 'Database.Bolty.Routing.withRoutingConnectionBeginTx')
-- so a timeout during @COMMIT@ cannot silently re-execute a non-idempotent
-- transaction.
withConnection :: HasCallStack => BoltPool -> (Connection -> IO a) -> IO a
withConnection bp@BoltPool{bpPool, bpActiveConns} action = withFrozenCallStack $ go True
  where
    go canRetryDead = mask $ \restore -> do
      (conn, localPool) <- checkoutValidated bp restore
      let decActive     = atomicModifyIORef' bpActiveConns $ \x -> (x - 1, ())
          destroyAndDec = Pool.destroyResource bpPool localPool conn `finally` decActive
      result <- try $ restore (action conn)
      case result of
        Right x -> do
          returnOrDestroy bp localPool conn True `finally` decActive
          pure x
        Left (e :: SomeException)
          | canRetryDead, isConnectionError e -> do
              destroyAndDec
              restore $ go False
          | otherwise -> do
              returnOrDestroy bp localPool conn (not (isConnectionError e)) `finally` decActive
              restore $ throwIO e


-- | Acquire a validated connection and run a pre-action setup step (typically
-- @BEGIN@). If the setup step itself fails with 'isConnectionError' (e.g. a
-- stale idle socket closed by Neo4j\/NAT under 'PingIfIdle' or 'NeverPing',
-- before any user query executes), discards the dead connection and retries
-- once with a fresh one. Once setup succeeds, the transaction body runs under
-- 'mask' (receiving @restore@) and is never silently re-executed on transport
-- errors or timeouts. Cleanly rolled-back 'Ready' connections are returned to
-- the pool; any non-'Ready' connection is destroyed.
withConnectionBeginTx
  :: BoltPool
  -> (Connection -> IO ())
  -> ((forall x. IO x -> IO x) -> Connection -> IO a)
  -> IO a
withConnectionBeginTx bp beginAction txBody = go True
  where
    go canRetryBegin = mask $ \restore -> do
      coc <- acquireConnection bp
      let conn = cocConnection coc
      beginRes <- P.trySync (beginAction conn) `onException` releaseConnectionOnError coc
      case beginRes of
        Left e
          | canRetryBegin, isConnectionError e -> do
              releaseConnectionOnError coc
              restore $ go False
          | otherwise -> do
              if isConnectionError e
                then releaseConnectionOnError coc
                else releaseConnection coc
              throwIO e
        Right () -> do
          res <- txBody restore conn `onException`
            (P.tryRollback conn `finally` releaseConnection coc)
          releaseConnection coc
          pure res


-- | Internal exception tagging a pre-@BEGIN@ server-unavailable failure
-- (before any user query ran) so 'Database.Bolty.Routing.withRoutingTransaction'
-- and "Database.Bolty.Session" can refresh the routing table and retry without
-- ever retrying post-@BEGIN@ timeouts or IO errors.
type PreBeginUnavailable :: Type
newtype PreBeginUnavailable = PreBeginUnavailable SomeException
  deriving stock (Show)

instance Exception PreBeginUnavailable


-- | Shared exponential-backoff transaction retry loop used by "Database.Bolty",
-- "Database.Bolty.Routing", and "Database.Bolty.Session".
--
-- When @mOnInvalidate@ is @Nothing@ (non-routed connections and pools), only
-- 'isTransient' errors are retried so non-transient routing client errors
-- (@NotALeader@, @ForbiddenOnReadOnlyDatabase@) fail fast without hammering the
-- same server, and 'PreBeginUnavailable' is immediately unwrapped and rethrown.
-- When @mOnInvalidate@ is @Just onInvalidate@ (routed pools), 'isRoutingError'
-- and 'RoutingTableError' trigger @onInvalidate@ and retry;
-- 'PreBeginUnavailable' also retries without invoking @onInvalidate@ a second
-- time (the thrower, e.g. routing round-robin checkout, has already invalidated
-- the routing table) and is unwrapped to its underlying exception when retries
-- are exhausted.
retryTxLoop :: RetryConfig -> Maybe (IO ()) -> IO a -> IO a
retryTxLoop rc mOnInvalidate attempt =
  go (maxRetries rc) (clampInitialDelay rc) (maxDelay rc)
  where
    unwrapFinal =
      attempt `catches`
        [ Handler $ \(PreBeginUnavailable orig) -> throwIO orig
        , Handler $ \(err :: Error) -> do
            forM_ mOnInvalidate $ \onInvalidate ->
              when (shouldInvalidate err) onInvalidate
            throwIO err
        ]

    shouldInvalidate err = case err of
      RoutingTableError _ -> True
      _                   -> isRoutingError err

    go n _ _ | n <= 0 = unwrapFinal
    go n delay maxD = do
      result <- (Right <$> attempt) `catches`
        [ Handler $ \(err :: Error) -> pure (Left (Left err))
        , Handler $ \(PreBeginUnavailable orig) -> pure (Left (Right orig))
        ]
      case result of
        Right x -> pure x
        Left (Right orig) -> case mOnInvalidate of
          Just _ -> do
            threadDelay delay
            go (n - 1) (nextRetryDelay maxD delay) maxD
          Nothing -> throwIO orig
        Left (Left err)
          | Just onInvalidate <- mOnInvalidate, shouldInvalidate err -> do
              onInvalidate
              threadDelay delay
              go (n - 1) (nextRetryDelay maxD delay) maxD
          | isTransient err -> do
              threadDelay delay
              go (n - 1) (nextRetryDelay maxD delay) maxD
          | otherwise -> throwIO err


-- | Overflow-safe total checkout attempt count (@1 + max 0 maxPingRetries@).
maxPingAttempts :: Int -> Int
maxPingAttempts r
  | r <= 0        = 1
  | r == maxBound = maxBound
  | otherwise     = r + 1


-- | Check whether an exception represents a dead\/timed-out transport
-- connection rather than a query-level error. Asynchronous exceptions always
-- return 'False'.
isConnectionError :: SomeException -> Bool
isConnectionError e
  | Just (_ :: SomeAsyncException) <- fromException e = False
  | Just (_ :: IOException) <- fromException e        = True
  | Just (TimeOut _)        <- fromException e        = True
  | otherwise = False


-- | Check if a connection needs a ping based on the validation strategy.
needsPing :: ValidationStrategy -> Connection -> IO Bool
needsPing AlwaysPing _    = pure True
needsPing NeverPing _     = pure False
needsPing (PingIfIdle secs) _ | secs <= 0 = pure True
needsPing (PingIfIdle secs) conn = do
  now <- getMonotonicTimeNSec
  lastAct <- connectionLastActivity conn
  let idleNs = now - lastAct
  pure (toInteger idleNs >= toInteger secs * 1_000_000_000)


-- | A checked-out connection handle, bundling the connection with its
-- local pool reference for proper release.
type CheckedOutConnection :: Type
data CheckedOutConnection = CheckedOutConnection
  { _cocConnection :: !Connection
  , cocLocalPool   :: !(Pool.LocalPool Connection)
  , cocBoltPool    :: !BoltPool
  }

-- | Read-only accessor for the underlying Bolt 'Connection' borrowed from the pool.
cocConnection :: CheckedOutConnection -> Connection
cocConnection = _cocConnection


-- | Acquire a validated connection from the pool. The caller is responsible
-- for releasing it with 'releaseConnection' or 'releaseConnectionOnError'.
--
-- This is the low-level acquire\/release counterpart to 'withConnection' (used
-- internally by 'withConnectionBeginTx' and streaming). Prefer 'withConnection'
-- for simple request-response patterns, and use 'acquireConnection' when you
-- need the connection to outlive a callback (e.g. for streaming with
-- @bracketIO@).
acquireConnection :: BoltPool -> IO CheckedOutConnection
acquireConnection bp = mask $ \restore -> do
  (conn, localPool) <- checkoutValidated bp restore
  atomicModifyIORef' (bpCheckedOut bp) $ \cs -> (conn : cs, ())
  pure CheckedOutConnection
    { _cocConnection = conn
    , cocLocalPool   = localPool
    , cocBoltPool    = bp
    }


-- | Strictly remove the first matching connection (by 'server_state' IORef
-- pointer identity) so no thunk retains a reference to the removed connection.
removeCheckedOut :: Connection -> [Connection] -> [Connection]
removeCheckedOut target = go
  where
    targetRef = server_state target
    go [] = []
    go (c:cs)
      | server_state c == targetRef = cs
      | otherwise                   = let !rest = go cs in c : rest


-- | Release a connection back to the pool after successful use.
-- If the connection is no longer in 'Ready' state or the pool has been
-- destroyed, it is destroyed immediately instead of being returned to the pool.
releaseConnection :: CheckedOutConnection -> IO ()
releaseConnection coc@CheckedOutConnection{_cocConnection = conn, cocLocalPool, cocBoltPool} = mask_ $ do
  st <- P.getState conn
  closed <- readIORef (bpClosed cocBoltPool)
  if st == Ready && not closed
    then
      returnOrDestroy cocBoltPool cocLocalPool conn True `finally` do
        atomicModifyIORef' (bpCheckedOut cocBoltPool) $ \cs ->
          let !cs' = removeCheckedOut conn cs in (cs', ())
        atomicModifyIORef' (bpActiveConns cocBoltPool) $ \x -> (x - 1, ())
    else
      releaseConnectionOnError coc


-- | Release a connection after an error, destroying it instead of returning
-- it to the pool (since it may be in a bad state).
releaseConnectionOnError :: CheckedOutConnection -> IO ()
releaseConnectionOnError CheckedOutConnection{_cocConnection = conn, cocLocalPool, cocBoltPool} = mask_ $ do
  atomicModifyIORef' (bpCheckedOut cocBoltPool) $ \cs ->
    let !cs' = removeCheckedOut conn cs in (cs', ())
  Pool.destroyResource (bpPool cocBoltPool) cocLocalPool conn
    `finally` atomicModifyIORef' (bpActiveConns cocBoltPool) (\x -> (x - 1, ()))


-- | Read a snapshot of the pool's lifetime counters.
poolCounters :: BoltPool -> IO PoolCounters
poolCounters BoltPool{bpActiveConns, bpTotalAcqs, bpTotalWaitNs} = do
  active <- readIORef bpActiveConns
  acqs   <- readIORef bpTotalAcqs
  waitNs <- readIORef bpTotalWaitNs
  pure PoolCounters{pcActive = active, pcTotalAcqs = acqs, pcTotalWaitNs = waitNs}
