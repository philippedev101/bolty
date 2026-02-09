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
  }

-- | Default pool configuration: 10 max connections, 60 second idle timeout.
defaultPoolConfig :: PoolConfig
defaultPoolConfig = PoolConfig
  { maxConnections = 10
  , idleTimeout    = 60
  }


-- | A pool of Neo4j connections.
newtype BoltPool = BoltPool (Pool Pipe)


-- | Create a new connection pool.
createPool :: HasCallStack => ValidatedConfig -> PoolConfig -> IO BoltPool
createPool cfg PoolConfig{..} = do
  let poolCfg = Pool.setNumStripes (Just 1)
              $ Pool.defaultPoolConfig
                  (P.connect cfg)           -- create
                  P.close                   -- destroy
                  idleTimeout               -- idle timeout (seconds)
                  maxConnections            -- max resources
  BoltPool <$> Pool.newPool poolCfg


-- | Destroy the pool, closing all connections.
destroyPool :: BoltPool -> IO ()
destroyPool (BoltPool pool) = Pool.destroyAllResources pool


-- | Acquire a connection from the pool, run an action, then release it.
withConnection :: HasCallStack => BoltPool -> (Pipe -> IO a) -> IO a
withConnection (BoltPool pool) = Pool.withResource pool
