-- | Connection pooling with health-check validation, max-lifetime recycling,
-- observability hooks, explicit-decision transactions, and retry configuration.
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
  , withPoolTxConfig
  , withPoolTxOutcome
  , CheckedOutConnection
  , cocConnection
  , acquireConnection
  , releaseConnection
  , releaseConnectionOnError
  , poolCounters
  , isRetryableException
    -- * Internals (exported for testing, routing, sessions, and companion packages)
  , validatePoolConfig
  , createPoolWithHint
  , withConnectionBeginTx
  , PreBeginUnavailable(..)
  , retryTxLoop
  , shouldInvalidateRouting
  , isConnectionError
  , computeMaxLifetimeNs
  , clampInitialDelay
  , nextRetryDelay
  , firePoolEventTo
  , catchConnectFailure
  ) where

import           Control.Concurrent             (threadDelay)
import           Control.Exception              (Exception, Handler(..), IOException,
                                                 SomeAsyncException, SomeException, bracket,
                                                 catches, finally, fromException, mask, mask_,
                                                 onException, throwIO, try, uninterruptibleMask_)
import           Control.Monad                  (unless, void, when)
import           Data.Foldable                  (forM_)
import           Data.Int                       (Int64)
import           Data.IORef                     (IORef, atomicModifyIORef', atomicWriteIORef,
                                                 newIORef, readIORef)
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
import           Database.Bolty.Connection.Type (Connection, Error(..), ServerState(..),
                                                 TxConfig(..), TxDecision(..), TxOutcome(..),
                                                 ValidatedConfig(..), isRoutingError, isTransient)
import           Database.Bolty.Internal.Wire   (txConfigToBegin)


-- | Configuration for retry logic on transient failures.
type RetryConfig :: Type
data RetryConfig = RetryConfig
  { maxRetries   :: {-# UNPACK #-} !Int
  -- ^ Maximum number of retry attempts. Default: @5@.
  , initialDelay :: {-# UNPACK #-} !Int
  -- ^ Initial delay in microseconds before first retry. Default: @200000@ (200ms).
  , maxDelay     :: {-# UNPACK #-} !Int
  -- ^ Maximum delay in microseconds between retries. Default: @5000000@ (5s).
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
  -- ^ Always send @RESET@ to verify connection health on checkout.
  | PingIfIdle {-# UNPACK #-} !Int
  -- ^ Only ping if the connection has been idle for at least N seconds.
  | NeverPing
  -- ^ Never ping on checkout. Fastest, relies on stale-connection retry on error.
  deriving stock (Show, Eq)


-- | Configuration for a connection pool.
type PoolConfig :: Type
data PoolConfig = PoolConfig
  { maxConnections     :: {-# UNPACK #-} !Int
  -- ^ Maximum number of open connections in the pool. Default: @10@.
  , idleTimeout        :: {-# UNPACK #-} !Double
  -- ^ Seconds before an unused connection is closed. Default: @60@.
  , maxPingRetries     :: {-# UNPACK #-} !Int
  -- ^ How many stale connections to discard and retry before failing. Default: @1@.
  , retryConfig        :: !RetryConfig
  -- ^ Retry configuration for transient transaction failures.
  , validationStrategy :: !ValidationStrategy
  -- ^ How to validate connections on checkout. Default: @PingIfIdle 30@.
  , fetchSize          :: {-# UNPACK #-} !Int64
  -- ^ Maximum records per @PULL@ batch (@-1@ for unlimited). Default: @1000@.
  , maxLifetime        :: {-# UNPACK #-} !Double
  -- ^ Maximum lifetime of a connection in seconds before proactive recycling
  -- on checkout. Default: @3600@ (1 hour). Set to @0@ to disable.
  , poolEventLogger    :: !(Maybe (PoolEvent -> IO ()))
  -- ^ Optional callback fired on notable pool lifecycle events. Synchronous
  -- callback exceptions are swallowed; asynchronous exceptions propagate.
  }

-- | Notable pool lifecycle events emitted to 'poolEventLogger'.
type PoolEvent :: Type
data PoolEvent
  = PoolConnectFailed !SomeException
  -- ^ Opening a new Bolt connection to the server failed.
  | PoolValidationFailed
  -- ^ A checked-out connection failed its health-check ping ('Database.Bolty.ping')
  -- and was discarded.
  | PoolLifetimeRecycle
  -- ^ A checked-out connection exceeded 'maxLifetime' and was proactively
  -- discarded in favour of a fresh connection.
  | PoolRetriesExhausted
  -- ^ 'maxPingRetries' consecutive checkout attempts failed validation.
  deriving stock (Show)

-- | Default pool configuration: 10 max connections, 60s idle timeout, 1 ping retry,
-- @PingIfIdle 30@ validation, fetchSize 1000, maxLifetime 3600s, no event logger.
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
-- from the callback are swallowed; asynchronous exceptions propagate.
firePoolEventTo :: Maybe (PoolEvent -> IO ()) -> PoolEvent -> IO ()
firePoolEventTo mCb ev = forM_ mCb (\cb -> void $ P.trySync (cb ev))

firePoolEvent :: BoltPool -> PoolEvent -> IO ()
firePoolEvent bp = firePoolEventTo (bpEventLogger bp)


-- | A thread-safe pool of Neo4j connections with health-check and retry
-- configuration. Intended to be created once and shared across concurrent
-- worker threads.
type BoltPool :: Type
data BoltPool = BoltPool
  { bpPool           :: !(Pool Connection)
  , bpMaxConnections :: {-# UNPACK #-} !Int
  , bpMaxRetries     :: {-# UNPACK #-} !Int
  , _bpRetryConfig   :: !RetryConfig
  , bpValidation     :: !ValidationStrategy
  , bpMaxLifetimeNs  :: {-# UNPACK #-} !Word64
  , bpActiveConns    :: !(IORef Int)
  , bpTotalAcqs      :: !(IORef Int)
  , bpTotalWaitNs    :: !(IORef Word64)
  , bpClosed         :: !(IORef Bool)
  , bpEventLogger    :: !(Maybe (PoolEvent -> IO ()))
  }

-- | Read-only accessor for the retry configuration used for transient
-- transaction failures on this 'BoltPool'.
bpRetryConfig :: BoltPool -> RetryConfig
bpRetryConfig = _bpRetryConfig


-- | Snapshot of pool-level counters.
type PoolCounters :: Type
data PoolCounters = PoolCounters
  { pcActive      :: {-# UNPACK #-} !Int
  -- ^ Number of connections currently checked out.
  , pcTotalAcqs   :: {-# UNPACK #-} !Int
  -- ^ Lifetime count of validated connection acquisitions.
  , pcTotalWaitNs :: {-# UNPACK #-} !Word64
  -- ^ Cumulative time spent waiting to acquire connections, in nanoseconds.
  }
  deriving stock (Show, Eq)


-- | Create a connection pool from a validated configuration and pool settings.
-- Probes the server once to check for the @connection.recv_timeout_seconds@
-- hint; if present, caps 'idleTimeout' to @(serverHint - 5)@ seconds and
-- 'maxLifetime' to @(serverHint * 2)@ seconds.
createPool :: HasCallStack => ValidatedConfig -> PoolConfig -> IO BoltPool
createPool = createPoolInternal True Nothing

-- | Internal pool creation with an already-known server idle-timeout hint.
createPoolWithHint :: HasCallStack => Maybe Int -> ValidatedConfig -> PoolConfig -> IO BoltPool
createPoolWithHint = createPoolInternal False

-- | Compute the effective connection max lifetime in nanoseconds from a
-- configured 'maxLifetime' (seconds) and an optional server idle timeout hint.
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
      cfg = cfg0 { vcFetchSize = fs }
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
      maxLifetimeNs = computeMaxLifetimeNs maxLifetime serverHint
      poolCfg = Pool.setNumStripes (Just 1)
              $ Pool.defaultPoolConfig
                  create
                  P.close
                  effectiveIdle
                  maxConnections
  pool <- Pool.newPool poolCfg
  activeRef     <- newIORef 0
  acqRef        <- newIORef 0
  waitRef       <- newIORef 0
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
    , bpClosed         = closedRef
    , bpEventLogger    = eventLogger
    }


-- | Wrap a connect action so a synchronous failure fires 'PoolConnectFailed'
-- through the supplied logger (if any) and then re-raises the original exception.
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
destroyPool :: BoltPool -> IO ()
destroyPool BoltPool{bpPool, bpClosed} = mask_ $ do
  atomicWriteIORef bpClosed True
  Pool.destroyAllResources bpPool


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
-- On connection failure ('IOException' or 'TimeOut') during the action,
-- discards the dead connection and retries once with a fresh one.
--
-- __Idempotency note:__ because a 'TimeOut' or transport drop can occur after
-- the server has already processed a request, only use 'withConnection' directly
-- for idempotent operations. Pooled explicit transaction helpers
-- (@withTransaction'@, @withReadTransaction'@,
-- 'withPoolTxConfig', 'withPoolTxOutcome',
-- 'Database.Bolty.Routing.withRoutingTransaction',
-- 'Database.Bolty.Routing.withRoutingTxConfig',
-- 'Database.Bolty.Routing.withRoutingTxOutcome',
-- 'Database.Bolty.Session.readTransaction',
-- 'Database.Bolty.Session.writeTransaction',
-- 'Database.Bolty.Session.withSessionTxConfig',
-- 'Database.Bolty.Session.withSessionTxOutcome') retry dead idle connections
-- only on @BEGIN@ so a timeout during @COMMIT@ cannot silently re-execute a
-- non-idempotent transaction.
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


-- | Run a retrying explicit transaction against a 'BoltPool' using full
-- 'TxConfig' options (mode, timeout, metadata, bookmarks, database,
-- impersonated user) and the pool's 'bpRetryConfig'.
withPoolTxConfig :: HasCallStack => TxConfig -> BoltPool -> (Connection -> IO a) -> IO a
withPoolTxConfig txCfg pool action =
  retryTxLoop (bpRetryConfig pool) Nothing $
    withConnectionBeginTx pool
      (\conn -> P.beginTx conn (txConfigToBegin txCfg))
      $ \restore conn -> do
          res <- restore (action conn) `onException` P.tryRollback conn
          _ <- P.commitTx conn `onException` P.tryRollback conn
          pure res


-- | Run a single-attempt (non-retrying) explicit-decision transaction against
-- a 'BoltPool' using full 'TxConfig' options.
--
-- Recovers a stale idle socket once before @BEGIN@ succeeds (never re-running
-- the user callback), rolls back cleanly on exceptions or 'RollbackTx'
-- (returning the healthy connection to the pool), propagates explicit server
-- rejections ('ResponseErrorFailure') and pre-send 'InvalidState' errors as
-- exceptions, and surfaces genuinely ambiguous wire\/timeout @COMMIT@ failures
-- as 'TxCommitUnconfirmed' while marking the connection defunct so it is
-- discarded from the pool.
withPoolTxOutcome
  :: HasCallStack
  => TxConfig
  -> BoltPool
  -> (Connection -> IO (a, TxDecision))
  -> IO (TxOutcome a)
withPoolTxOutcome txCfg pool action =
  withConnectionBeginTx pool
    (\conn -> P.beginTx conn (txConfigToBegin txCfg))
    $ \restore conn -> do
        (val, decision) <- restore (action conn) `onException` P.tryRollback conn
        P.finishTxOutcome conn restore (\_ -> pure ()) val decision


-- | Acquire a validated connection and run a pre-action setup step (typically
-- @BEGIN@), retrying a stale idle socket once on 'isConnectionError' before
-- running @txBody@.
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


-- | Internal exception tagging a pre-@BEGIN@ server-unavailable failure.
type PreBeginUnavailable :: Type
newtype PreBeginUnavailable = PreBeginUnavailable SomeException
  deriving stock (Show)

instance Exception PreBeginUnavailable


-- | Check whether a Bolt 'Error' indicates that a cached cluster routing table
-- should be invalidated ('RoutingTableError' or 'isRoutingError').
shouldInvalidateRouting :: Error -> Bool
shouldInvalidateRouting (RoutingTableError _) = True
shouldInvalidateRouting err                   = isRoutingError err


-- | Shared exponential-backoff transaction retry loop used by "Database.Bolty",
-- "Database.Bolty.Routing", and "Database.Bolty.Session".
retryTxLoop :: RetryConfig -> Maybe (IO ()) -> IO a -> IO a
retryTxLoop rc mOnInvalidate attempt =
  go (maxRetries rc) (clampInitialDelay rc) (maxDelay rc)
  where
    unwrapFinal =
      attempt `catches`
        [ Handler $ \(PreBeginUnavailable orig) -> throwIO orig
        , Handler $ \(err :: Error) -> do
            forM_ mOnInvalidate $ \onInvalidate ->
              when (shouldInvalidateRouting err) onInvalidate
            throwIO err
        ]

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
          | Just onInvalidate <- mOnInvalidate, shouldInvalidateRouting err -> do
              onInvalidate
              threadDelay delay
              go (n - 1) (nextRetryDelay maxD delay) maxD
          | isTransient err -> do
              threadDelay delay
              go (n - 1) (nextRetryDelay maxD delay) maxD
          | otherwise -> throwIO err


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


-- | Check whether an exception represents a retryable transient, routing, or
-- transport failure suitable for retrying an idempotent operation or
-- pre-commit transaction attempt.
--
-- Returns 'False' for asynchronous exceptions ('SomeAsyncException') and
-- non-retryable client\/database errors. Unwraps internal
-- 'PreBeginUnavailable' wrappers if encountered.
--
-- Includes 'IOException', 'TimeOut', 'ResetFailed', 'isTransient' errors
-- (including 'RoutingTableError'), and 'isRoutingError' errors. Do not blindly
-- retry non-idempotent writes after an ambiguous 'TxCommitUnconfirmed' outcome.
isRetryableException :: SomeException -> Bool
isRetryableException e
  | Just (_ :: SomeAsyncException)  <- fromException e = False
  | Just (PreBeginUnavailable orig) <- fromException e = isRetryableException orig
  | Just (_ :: IOException)         <- fromException e = True
  | Just err <- fromException @Error e = case err of
      TimeOut _   -> True
      ResetFailed -> True
      _           -> isTransient err || isRoutingError err
  | otherwise = False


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
  , cocReleased    :: !(IORef Bool)
  }

-- | Read-only accessor for the underlying Bolt 'Connection' borrowed from the pool.
cocConnection :: CheckedOutConnection -> Connection
cocConnection = _cocConnection


-- | Acquire a validated connection from the pool. The caller is responsible
-- for releasing it with 'releaseConnection' or 'releaseConnectionOnError'.
acquireConnection :: BoltPool -> IO CheckedOutConnection
acquireConnection bp = mask $ \restore -> do
  (conn, localPool) <- checkoutValidated bp restore
  releasedRef <- newIORef False
  pure CheckedOutConnection
    { _cocConnection = conn
    , cocLocalPool   = localPool
    , cocBoltPool    = bp
    , cocReleased    = releasedRef
    }


destroyCheckedOut :: BoltPool -> Pool.LocalPool Connection -> Connection -> IO ()
destroyCheckedOut bp localPool conn =
  Pool.destroyResource (bpPool bp) localPool conn
    `finally` atomicModifyIORef' (bpActiveConns bp) (\x -> (x - 1, ()))


-- | Release a connection back to the pool after successful use.
-- Idempotent: subsequent calls on the same handle are a no-op.
releaseConnection :: CheckedOutConnection -> IO ()
releaseConnection CheckedOutConnection{_cocConnection = conn, cocLocalPool, cocBoltPool, cocReleased} = mask_ $ do
  alreadyReleased <- atomicModifyIORef' cocReleased (True,)
  unless alreadyReleased $ do
    st <- P.getState conn
    closed <- readIORef (bpClosed cocBoltPool)
    if st == Ready && not closed
      then
        returnOrDestroy cocBoltPool cocLocalPool conn True `finally`
          atomicModifyIORef' (bpActiveConns cocBoltPool) (\x -> (x - 1, ()))
      else
        destroyCheckedOut cocBoltPool cocLocalPool conn


-- | Release a connection after an error, destroying it instead of returning
-- it to the pool. Idempotent: subsequent calls on the same handle are a no-op.
releaseConnectionOnError :: CheckedOutConnection -> IO ()
releaseConnectionOnError CheckedOutConnection{_cocConnection = conn, cocLocalPool, cocBoltPool, cocReleased} = mask_ $ do
  alreadyReleased <- atomicModifyIORef' cocReleased (True,)
  unless alreadyReleased $
    destroyCheckedOut cocBoltPool cocLocalPool conn


-- | Read a snapshot of the pool's lifetime counters.
poolCounters :: BoltPool -> IO PoolCounters
poolCounters BoltPool{bpActiveConns, bpTotalAcqs, bpTotalWaitNs} = do
  active <- readIORef bpActiveConns
  acqs   <- readIORef bpTotalAcqs
  waitNs <- readIORef bpTotalWaitNs
  pure PoolCounters { pcActive = active, pcTotalAcqs = acqs, pcTotalWaitNs = waitNs }
