{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RecordWildCards #-}

module Database.Bolty.Pool
  ( BoltPool(..)
  , PoolConfig(..)
  , defaultPoolConfig
  , ValidationStrategy(..)
  , RetryConfig(..)
  , defaultRetryConfig
  , createPool
  , destroyPool
  , withConnection
  ) where

import qualified Control.Exception
import           Control.Exception                (SomeException, mask, try, fromException, throwIO)
import           Data.IORef                       (readIORef, writeIORef)
import           Data.Pool                        (Pool)
import qualified Data.Pool                        as Pool
import           GHC.Clock                        (getMonotonicTimeNSec)
import           GHC.Stack                        (HasCallStack)

import           Database.Bolty.Connection.Type   (Pipe(..), ValidatedConfig, Error(..))
import qualified Database.Bolty.Connection.Pipe   as P


-- | Configuration for retry logic on transient failures.
data RetryConfig = RetryConfig
  { maxRetries   :: !Int
  -- ^ Maximum number of retry attempts. Default: 5.
  , initialDelay :: !Int
  -- ^ Initial delay in microseconds before first retry. Default: 200000 (200ms).
  , maxDelay     :: !Int
  -- ^ Maximum delay in microseconds between retries. Default: 5000000 (5s).
  }
  deriving (Show, Eq)

-- | Default retry configuration: 5 retries, 200ms initial delay, 5s max delay.
defaultRetryConfig :: RetryConfig
defaultRetryConfig = RetryConfig
  { maxRetries   = 5
  , initialDelay = 200_000
  , maxDelay     = 5_000_000
  }


-- | Strategy for validating connections when they are checked out of the pool.
data ValidationStrategy
  = AlwaysPing
  -- ^ Always send RESET before use (current default, safest).
  | PingIfIdle !Int
  -- ^ Only ping if the connection has been idle for more than N seconds.
  -- Connections used within the last N seconds are assumed healthy.
  | NeverPing
  -- ^ Skip health check entirely (fastest, use only in trusted environments).
  deriving (Show, Eq)

-- | Configuration for the connection pool.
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
  -- ^ How to validate connections on checkout. Default: 'AlwaysPing'.
  }

-- | Default pool configuration: 10 max connections, 60 second idle timeout, 1 ping retry.
defaultPoolConfig :: PoolConfig
defaultPoolConfig = PoolConfig
  { maxConnections     = 10
  , idleTimeout        = 60
  , maxPingRetries     = 1
  , retryConfig        = defaultRetryConfig
  , validationStrategy = AlwaysPing
  }


-- | A pool of Neo4j connections with health-check and retry configuration.
data BoltPool = BoltPool
  { bpPool        :: !(Pool Pipe)
  , bpMaxRetries  :: !Int
  , bpRetryConfig :: !RetryConfig
  , bpValidation  :: !ValidationStrategy
  }


-- | Create a new connection pool.
createPool :: HasCallStack => ValidatedConfig -> PoolConfig -> IO BoltPool
createPool cfg PoolConfig{..} = do
  let poolCfg = Pool.setNumStripes (Just 1)
              $ Pool.defaultPoolConfig
                  (P.connect cfg)           -- create
                  P.close                   -- destroy
                  idleTimeout               -- idle timeout (seconds)
                  maxConnections            -- max resources
  pool <- Pool.newPool poolCfg
  pure BoltPool { bpPool = pool, bpMaxRetries = maxPingRetries
                , bpRetryConfig = retryConfig, bpValidation = validationStrategy }


-- | Destroy the pool, closing all connections.
destroyPool :: BoltPool -> IO ()
destroyPool BoltPool{bpPool} = Pool.destroyAllResources bpPool


-- | Acquire a healthy connection from the pool, run an action, then release it.
-- Validates the connection using the configured 'ValidationStrategy'.
-- On connection failure during the action, discards the dead connection and
-- retries once with a fresh one.
withConnection :: HasCallStack => BoltPool -> (Pipe -> IO a) -> IO a
withConnection BoltPool{bpPool, bpMaxRetries, bpValidation} action =
    go (bpMaxRetries + 1) True
  where
    go 0 _ = fail "withConnection: no healthy connection available"
    go n canRetryDead = mask $ \restore -> do
      (pipe, localPool) <- Pool.takeResource bpPool
      shouldPing <- needsPing bpValidation pipe
      healthy <- if shouldPing then P.ping pipe else pure True
      if healthy
        then do
          result <- try $ restore (action pipe)
          case result of
            Right x -> do
              now <- getMonotonicTimeNSec
              writeIORef (lastActivity pipe) now
              Pool.putResource localPool pipe
              pure x
            Left (e :: SomeException)
              | canRetryDead, isConnectionError e -> do
                  Pool.destroyResource bpPool localPool pipe
                  restore $ go n False   -- retry with fresh connection, no more retries
              | otherwise -> do
                  Pool.destroyResource bpPool localPool pipe
                  restore $ throwIOSome e
        else do
          Pool.destroyResource bpPool localPool pipe
          restore $ go (n - 1) canRetryDead

    -- | Check if a connection needs a ping based on the validation strategy.
    needsPing :: ValidationStrategy -> Pipe -> IO Bool
    needsPing AlwaysPing _    = pure True
    needsPing NeverPing _     = pure False
    needsPing (PingIfIdle secs) pipe = do
      now <- getMonotonicTimeNSec
      lastAct <- readIORef (lastActivity pipe)
      let idleNs = now - lastAct
      let thresholdNs = fromIntegral secs * 1_000_000_000
      pure (idleNs >= thresholdNs)

    throwIOSome :: SomeException -> IO a
    throwIOSome = throwIO' where
      throwIO' :: SomeException -> IO a
      throwIO' = Control.Exception.throwIO

    -- | Check if an exception is a connection-level error (not a query error).
    isConnectionError :: SomeException -> Bool
    isConnectionError e = case fromException e :: Maybe Error of
      Just (NonboltyError _) -> True
      _                      -> False
