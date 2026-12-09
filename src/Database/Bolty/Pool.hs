-- | Connection pooling with health-check validation and retry configuration.
module Database.Bolty.Pool
  ( BoltPool
  , bpRetryConfig
  , PoolConfig(..)
  , defaultPoolConfig
  , ValidationStrategy(..)
  , RetryConfig(..)
  , defaultRetryConfig
  , PoolCounters(..)
  , createPool
  , destroyPool
  , withConnection
  , CheckedOutConnection
  , cocConnection
  , acquireConnection
  , releaseConnection
  , releaseConnectionOnError
  , poolCounters
  ) where

import           Control.Exception                (IOException, SomeException, bracket, mask, mask_, onException, try, fromException, throwIO)
import           Data.Int                         (Int64)
import           Data.IORef                       (IORef, newIORef, readIORef, atomicModifyIORef')
import           Data.Pool                        (Pool)
import qualified Data.Pool                        as Pool
import           Data.Word                        (Word64)
import           GHC.Clock                        (getMonotonicTimeNSec)
import           GHC.Stack                        (HasCallStack)

import           Data.Kind                        (Type)
import           Database.Bolty.Connection.Type   (Connection(server_state), ServerState(..), ValidatedConfig(..), Error(..))
import qualified Database.Bolty.Connection.Pipe   as P
import           Database.Bolty.Connection.Pipe   (touchConnection, connectionLastActivity,
                                                   connectionServerIdleTimeout, connectionCreatedAt)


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


-- | Strategy for validating connections when they are checked out of the pool.
type ValidationStrategy :: Type
data ValidationStrategy
  = AlwaysPing
  -- ^ Always send RESET before use (safest).
  | PingIfIdle !Int
  -- ^ Only ping if the connection has been idle for more than N seconds.
  -- Connections used within the last N seconds are assumed healthy.
  | NeverPing
  -- ^ Skip health check entirely (fastest, use only in trusted environments).
  deriving stock (Show, Eq)

-- | Configuration for the connection pool.
type PoolConfig :: Type
data PoolConfig = PoolConfig
  { maxConnections     :: Int
  -- ^ Maximum number of open connections. Default: 10.
  , idleTimeout        :: Double
  -- ^ Seconds before an idle connection is closed. Default: 60.
  , maxPingRetries     :: Int
  -- ^ Number of additional attempts after a ping failure. Default: 1.
  -- Total attempts = 1 + maxPingRetries.
  , retryConfig        :: RetryConfig
  -- ^ Retry configuration for transient failures. Default: 'defaultRetryConfig'.
  , validationStrategy :: ValidationStrategy
  -- ^ How to validate connections on checkout. Default: @'PingIfIdle' 30@.
  , fetchSize          :: Int64
  -- ^ Maximum number of records per PULL batch. Default: 1000.
  -- Official Neo4j drivers (Java, Python, JS, .NET) default to 1000.
  -- Use @-1@ to request all records in a single batch (no back-pressure).
  , maxLifetime        :: Double
  -- ^ Maximum lifetime of a connection in seconds. Default: 3600 (1 hour).
  -- Connections older than this are discarded on checkout and replaced with fresh ones.
  -- Official Neo4j drivers default to 1 hour.
  }

-- | Default pool configuration: 10 max connections, 60 second idle timeout, 1 ping retry, @'PingIfIdle' 30@, 1000 fetch size, 1 hour max lifetime.
defaultPoolConfig :: PoolConfig
defaultPoolConfig = PoolConfig
  { maxConnections     = 10
  , idleTimeout        = 60
  , maxPingRetries     = 1
  , retryConfig        = defaultRetryConfig
  , validationStrategy = PingIfIdle 30
  , fetchSize          = 1000
  , maxLifetime        = 3600
  }


-- | A pool of Neo4j connections with health-check and retry configuration.
type BoltPool :: Type
data BoltPool = BoltPool
  { bpPool           :: !(Pool Connection)
  , bpMaxRetries     :: !Int
  , bpRetryConfig    :: !RetryConfig
  -- ^ Retry configuration used for transient transaction failures on this pool.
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
  }


-- | Snapshot of pool-level counters.
type PoolCounters :: Type
data PoolCounters = PoolCounters
  { pcActive      :: !Int
  -- ^ Number of connections currently checked out.
  , pcTotalAcqs   :: !Int
  -- ^ Lifetime count of connection acquisitions.
  , pcTotalWaitNs :: !Word64
  -- ^ Cumulative nanoseconds spent waiting for connections.
  } deriving stock (Show, Eq)


-- | Create a new connection pool.
-- If the server advertises @connection.recv_timeout_seconds@, the pool's
-- idle timeout is capped to @min(configured, hint - 5)@ so connections
-- are recycled before the server closes them.
createPool :: HasCallStack => ValidatedConfig -> PoolConfig -> IO BoltPool
createPool cfg0 pc = do
  let PoolConfig{maxConnections, idleTimeout, maxPingRetries, retryConfig, validationStrategy, fetchSize = fs, maxLifetime} = pc
  let cfg = cfg0 { Database.Bolty.Connection.Type.fetchSize = fs }
  -- Probe a connection to discover the server's idle timeout hint.
  -- If the server is unreachable at pool creation time, fall back to the
  -- configured timeouts so checkout callers can observe/handle connect errors.
  probeRes <- try @SomeException $
    bracket (P.connect cfg) P.close (pure . connectionServerIdleTimeout)
  let serverHint = case probeRes of
        Right hint -> hint
        Left _     -> Nothing
  let effectiveIdle = case serverHint of
        Just serverSecs | serverSecs > 5 ->
          min idleTimeout (fromIntegral (serverSecs - 5))
        _ -> idleTimeout
  -- Cap maxLifetime from server hint: use min(configured, 2 * hint) so
  -- connections are recycled before the server considers them stale.
  let effectiveMaxLifetime = case serverHint of
        Just serverSecs | serverSecs > 0 ->
          min maxLifetime (fromIntegral serverSecs * 2)
        _ -> maxLifetime
  let maxLifetimeNs = round (effectiveMaxLifetime * 1_000_000_000) :: Word64
  let poolCfg = Pool.setNumStripes (Just 1)
              $ Pool.defaultPoolConfig
                  (P.connect cfg)           -- create
                  P.close                   -- destroy
                  effectiveIdle             -- idle timeout (seconds)
                  maxConnections            -- max resources
  pool <- Pool.newPool poolCfg
  activeRef     <- newIORef 0
  acqRef        <- newIORef 0
  waitRef       <- newIORef 0
  checkedOutRef <- newIORef []
  pure BoltPool { bpPool = pool, bpMaxRetries = maxPingRetries
                , bpRetryConfig = retryConfig, bpValidation = validationStrategy
                , bpMaxLifetimeNs = maxLifetimeNs
                , bpActiveConns = activeRef, bpTotalAcqs = acqRef, bpTotalWaitNs = waitRef
                , bpCheckedOut = checkedOutRef }


-- | Destroy the pool, closing all connections.
destroyPool :: BoltPool -> IO ()
destroyPool BoltPool{bpPool, bpCheckedOut} = do
  atomicModifyIORef' bpCheckedOut $ \_ -> ([], ())
  Pool.destroyAllResources bpPool


-- | Acquire a healthy connection from the pool, run an action, then release it.
-- Validates the connection using the configured 'ValidationStrategy'.
-- On connection failure during the action, discards the dead connection and
-- retries once with a fresh one.
withConnection :: HasCallStack => BoltPool -> (Connection -> IO a) -> IO a
withConnection BoltPool{bpPool, bpMaxRetries, bpValidation, bpMaxLifetimeNs, bpActiveConns, bpTotalAcqs, bpTotalWaitNs} action =
    go (bpMaxRetries + 1) True
  where
    go 0 _ = fail "withConnection: no healthy connection available"
    go n canRetryDead = mask $ \restore -> do
      t0 <- getMonotonicTimeNSec
      (conn, localPool) <- Pool.takeResource bpPool
      t1 <- getMonotonicTimeNSec
      atomicModifyIORef' bpActiveConns $ \x -> (x + 1, ())
      atomicModifyIORef' bpTotalAcqs $ \x -> (x + 1, ())
      atomicModifyIORef' bpTotalWaitNs $ \x -> (x + (t1 - t0), ())
      let decActive = atomicModifyIORef' bpActiveConns $ \x -> (x - 1, ())
      -- Check max lifetime: discard connections that have been alive too long.
      -- Does not consume a retry — the replacement from the pool will be fresh.
      let age = t1 - connectionCreatedAt conn
      if age > bpMaxLifetimeNs
        then do
          Pool.destroyResource bpPool localPool conn
          decActive
          restore $ go n canRetryDead
        else do
          shouldPing <- needsPing bpValidation conn
          healthy <- if shouldPing then P.ping conn else pure True
          if healthy
            then do
              result <- try $ restore (action conn)
              case result of
                Right x -> do
                  st <- P.getState conn
                  if st == Ready
                    then do
                      touchConnection conn
                      Pool.putResource localPool conn
                    else
                      -- Action returned normally (e.g. caught an error via try)
                      -- but left the connection in a non-Ready state (Defunct,
                      -- Failed, Streaming, TXready, etc.). Discard it rather
                      -- than poisoning the pool.
                      Pool.destroyResource bpPool localPool conn
                  decActive
                  pure x
                Left (e :: SomeException)
                  | canRetryDead, isConnectionError e -> do
                      Pool.destroyResource bpPool localPool conn
                      decActive
                      restore $ go n False   -- retry with fresh connection, no more retries
                  | otherwise -> do
                      Pool.destroyResource bpPool localPool conn
                      decActive
                      restore $ throwIOSome e
            else do
              Pool.destroyResource bpPool localPool conn
              decActive
              restore $ go (n - 1) canRetryDead

    throwIOSome :: SomeException -> IO a
    throwIOSome = throwIO' where
      throwIO' :: SomeException -> IO a
      throwIO' = Control.Exception.throwIO

    isConnectionError :: SomeException -> Bool
    isConnectionError e
      | Just (_ :: IOException) <- fromException e = True
      | Just (NonboltyError _)  <- fromException e = True
      | Just (TimeOut _)        <- fromException e = True
      | otherwise = False


-- | Check if a connection needs a ping based on the validation strategy.
needsPing :: ValidationStrategy -> Connection -> IO Bool
needsPing AlwaysPing _    = pure True
needsPing NeverPing _     = pure False
needsPing (PingIfIdle secs) conn = do
  now <- getMonotonicTimeNSec
  lastAct <- connectionLastActivity conn
  let idleNs = now - lastAct
  let thresholdNs = fromIntegral secs * 1_000_000_000
  pure (idleNs >= thresholdNs)


-- | A checked-out connection handle, bundling the connection with its
-- local pool reference for proper release.
type CheckedOutConnection :: Type
data CheckedOutConnection = CheckedOutConnection
  { cocConnection :: !Connection
  -- ^ The underlying Bolt 'Connection' borrowed from the pool.
  , cocLocalPool  :: !(Pool.LocalPool Connection)
  , cocBoltPool   :: !BoltPool
  }


-- | Acquire a validated connection from the pool. The caller is responsible
-- for releasing it with 'releaseConnection' or 'releaseConnectionOnError'.
--
-- This is the low-level primitive behind 'withConnection'. Prefer
-- 'withConnection' for simple request-response patterns.
-- Use 'acquireConnection' when you need the connection to outlive a callback
-- (e.g. for streaming with @bracketIO@).
acquireConnection :: BoltPool -> IO CheckedOutConnection
acquireConnection bp@BoltPool{bpPool, bpMaxRetries, bpValidation, bpMaxLifetimeNs, bpActiveConns, bpTotalAcqs, bpTotalWaitNs} =
    go (bpMaxRetries + 1)
  where
    go 0 = fail "acquireConnection: no healthy connection available"
    go n = mask $ \restore -> do
      t0 <- getMonotonicTimeNSec
      (conn, localPool) <- Pool.takeResource bpPool
      t1 <- getMonotonicTimeNSec
      atomicModifyIORef' bpActiveConns $ \x -> (x + 1, ())
      atomicModifyIORef' bpTotalAcqs $ \x -> (x + 1, ())
      atomicModifyIORef' bpTotalWaitNs $ \x -> (x + (t1 - t0), ())
      let destroyAndDec = do
            Pool.destroyResource bpPool localPool conn
            atomicModifyIORef' bpActiveConns $ \x -> (x - 1, ())
      -- Check max lifetime: discard connections that have been alive too long.
      -- Does not consume a retry — the replacement from the pool will be fresh.
      let age = t1 - connectionCreatedAt conn
      if age > bpMaxLifetimeNs
        then do
          destroyAndDec
          restore $ go n
        else do
          healthy <- (restore $ do
            shouldPing <- needsPing bpValidation conn
            if shouldPing then P.ping conn else pure True) `onException` destroyAndDec
          if healthy
            then do
              atomicModifyIORef' (bpCheckedOut bp) $ \cs -> (conn : cs, ())
              pure CheckedOutConnection
                { cocConnection = conn, cocLocalPool = localPool, cocBoltPool = bp }
            else do
              destroyAndDec
              restore $ go (n - 1)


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
-- If the connection is no longer in 'Ready' state, it is destroyed instead
-- so a broken or in-flight connection cannot poison the pool.
releaseConnection :: CheckedOutConnection -> IO ()
releaseConnection coc@CheckedOutConnection{cocConnection, cocLocalPool, cocBoltPool} = mask_ $ do
  st <- P.getState cocConnection
  if st == Ready
    then do
      touchConnection cocConnection
      Pool.putResource cocLocalPool cocConnection
      atomicModifyIORef' (bpCheckedOut cocBoltPool) $ \cs ->
        let !cs' = removeCheckedOut cocConnection cs in (cs', ())
      atomicModifyIORef' (bpActiveConns cocBoltPool) $ \x -> (x - 1, ())
    else
      releaseConnectionOnError coc


-- | Release a connection after an error, destroying it instead of returning
-- it to the pool (since it may be in a bad state).
releaseConnectionOnError :: CheckedOutConnection -> IO ()
releaseConnectionOnError CheckedOutConnection{cocConnection, cocLocalPool, cocBoltPool} = mask_ $ do
  atomicModifyIORef' (bpCheckedOut cocBoltPool) $ \cs ->
    let !cs' = removeCheckedOut cocConnection cs in (cs', ())
  Pool.destroyResource (bpPool cocBoltPool) cocLocalPool cocConnection
  atomicModifyIORef' (bpActiveConns cocBoltPool) $ \x -> (x - 1, ())


-- | Read a snapshot of the pool's lifetime counters.
poolCounters :: BoltPool -> IO PoolCounters
poolCounters BoltPool{bpActiveConns, bpTotalAcqs, bpTotalWaitNs} = do
  active <- readIORef bpActiveConns
  acqs   <- readIORef bpTotalAcqs
  waitNs <- readIORef bpTotalWaitNs
  pure PoolCounters{pcActive = active, pcTotalAcqs = acqs, pcTotalWaitNs = waitNs}
