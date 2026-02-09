{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RecordWildCards #-}

module Database.Bolty.Pool
  ( BoltPool
  , PoolConfig(..)
  , defaultPoolConfig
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


-- | Configuration for the connection pool.
data PoolConfig = PoolConfig
  { maxConnections :: Int
  -- ^ Maximum number of open connections. Default: 10.
  , idleTimeout    :: Double
  -- ^ Seconds before an idle connection is closed. Default: 60.
  , maxPingRetries :: Int
  -- ^ Number of additional attempts after a ping failure. Default: 1.
  -- Total attempts = 1 + maxPingRetries.
  }

-- | Default pool configuration: 10 max connections, 60 second idle timeout, 1 ping retry.
defaultPoolConfig :: PoolConfig
defaultPoolConfig = PoolConfig
  { maxConnections = 10
  , idleTimeout    = 60
  , maxPingRetries = 1
  }


-- | A pool of Neo4j connections with health-check configuration.
data BoltPool = BoltPool
  { bpPool       :: !(Pool Pipe)
  , bpMaxRetries :: !Int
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
  pure BoltPool { bpPool = pool, bpMaxRetries = maxPingRetries }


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
