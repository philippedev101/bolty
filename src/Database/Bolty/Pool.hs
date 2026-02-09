{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RecordWildCards #-}

module Database.Bolty.Pool
  ( BoltPool(..)
  , PoolConfig(..)
  , defaultPoolConfig
  , RetryConfig(..)
  , defaultRetryConfig
  , createPool
  , destroyPool
  , withConnection
  ) where

import           Control.Exception                (mask, onException)
import           Data.Pool                        (Pool)
import qualified Data.Pool                        as Pool
import           GHC.Stack                        (HasCallStack)

import           Database.Bolty.Connection.Type   (Pipe, ValidatedConfig)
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


-- | Configuration for the connection pool.
data PoolConfig = PoolConfig
  { maxConnections :: Int
  -- ^ Maximum number of open connections. Default: 10.
  , idleTimeout    :: Double
  -- ^ Seconds before an idle connection is closed. Default: 60.
  , maxPingRetries :: Int
  -- ^ Number of additional attempts after a ping failure. Default: 1.
  -- Total attempts = 1 + maxPingRetries.
  , retryConfig    :: RetryConfig
  -- ^ Retry configuration for transient failures. Default: 'defaultRetryConfig'.
  }

-- | Default pool configuration: 10 max connections, 60 second idle timeout, 1 ping retry.
defaultPoolConfig :: PoolConfig
defaultPoolConfig = PoolConfig
  { maxConnections = 10
  , idleTimeout    = 60
  , maxPingRetries = 1
  , retryConfig    = defaultRetryConfig
  }


-- | A pool of Neo4j connections with health-check and retry configuration.
data BoltPool = BoltPool
  { bpPool        :: !(Pool Pipe)
  , bpMaxRetries  :: !Int
  , bpRetryConfig :: !RetryConfig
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
  pure BoltPool { bpPool = pool, bpMaxRetries = maxPingRetries, bpRetryConfig = retryConfig }


-- | Destroy the pool, closing all connections.
destroyPool :: BoltPool -> IO ()
destroyPool BoltPool{bpPool} = Pool.destroyAllResources bpPool


-- | Acquire a healthy connection from the pool, run an action, then release it.
-- Pings the connection before use; retries up to @maxPingRetries@ times on failure.
withConnection :: HasCallStack => BoltPool -> (Pipe -> IO a) -> IO a
withConnection BoltPool{bpPool, bpMaxRetries} action =
    go (bpMaxRetries + 1)
  where
    go 0 = fail "withConnection: no healthy connection available"
    go n = mask $ \restore -> do
      (pipe, localPool) <- Pool.takeResource bpPool
      healthy <- P.ping pipe
      if healthy
        then do
          result <- restore (action pipe) `onException` Pool.destroyResource bpPool localPool pipe
          Pool.putResource localPool pipe
          pure result
        else do
          Pool.destroyResource bpPool localPool pipe
          restore $ go (n - 1)
