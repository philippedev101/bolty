{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RecordWildCards #-}

module Database.Bolty.Routing
  ( -- * Routing table
    getRoutingTable
  , RoutingTable(..)
    -- * Access mode
  , AccessMode(..)
    -- * Routing pool
  , RoutingPool(..)
  , RoutingPoolConfig(..)
  , defaultRoutingPoolConfig
  , createRoutingPool
  , destroyRoutingPool
  , withRoutingConnection
  , withRoutingTransaction
    -- * Internals (exported for testing)
  , parseAddress
  ) where

import           Control.Concurrent             (threadDelay)
import           Control.Concurrent.MVar        (MVar, newMVar, withMVar)
import           Control.Exception              (throwIO)
import           Control.Monad                  (when)
import           Control.Monad.Except           (MonadError(..), runExceptT)
import           Control.Monad.Reader           (MonadReader(..), runReaderT)
import           Control.Monad.Trans            (MonadIO(..))
import           Data.HashMap.Lazy              (HashMap)
import qualified Data.HashMap.Lazy              as H
import           Data.IORef                     (IORef, newIORef, readIORef, writeIORef, atomicModifyIORef')
import           Data.Text                      (Text)
import qualified Data.Text                      as T
import qualified Data.Vector                    as V
import           Data.Word                      (Word16, Word64)
import           GHC.Clock                      (getMonotonicTimeNSec)
import           GHC.Stack                      (HasCallStack)

import           Database.Bolty.Connection.Type
import qualified Database.Bolty.Connection.Pipe as P
import           Database.Bolty.Message.Request (Request(..), Route(..), RouteExtra(..), Begin(..))
import           Database.Bolty.Message.Response (Response(..), Failure(..), RoutingTable(..), parseRoutingTable)
import           Database.Bolty.Pool


-- | Access mode for routing: determines whether to use reader or writer servers.
data AccessMode = ReadAccess | WriteAccess
  deriving (Show, Eq)


-- | Fetch a routing table from the server. The connection must be in Ready state.
-- Does not change the server state.
getRoutingTable :: (MonadIO m, HasCallStack)
                => Maybe Text -> BoltActionT m RoutingTable
getRoutingTable dbName = do
  pipe <- ask
  liftE $ P.requireState pipe [Ready] "ROUTE"
  liftE $ P.flush pipe $ RRoute Route
    { routing   = H.empty
    , bookmarks = V.empty
    , extra     = RouteExtra{db = dbName, imp_user = Nothing}
    }
  response <- P.fetch pipe
  case response of
    RSuccess meta ->
      case parseRoutingTable meta of
        Right rt -> pure rt
        Left err -> throwError $ RoutingTableError err
    RFailure Failure{code, message} -> do
      liftE $ P.setState pipe Failed
      P.reset pipe
      throwError $ ResponseErrorFailure code message
    _ -> do
      P.reset pipe
      throwError $ WrongMessageFormat "Unexpected response to ROUTE"


-- | Configuration for a routing-aware connection pool.
data RoutingPoolConfig = RoutingPoolConfig
  { poolConfig    :: PoolConfig
  -- ^ Per-address pool configuration.
  , routingDb     :: Maybe Text
  -- ^ Database to route for (Nothing = default database).
  , refreshBuffer :: Int
  -- ^ Seconds before TTL expiry to proactively refresh the routing table.
  }

-- | Default routing pool configuration.
defaultRoutingPoolConfig :: RoutingPoolConfig
defaultRoutingPoolConfig = RoutingPoolConfig
  { poolConfig    = defaultPoolConfig
  , routingDb     = Nothing
  , refreshBuffer = 10
  }


-- | Cached routing table with monotonic expiry time.
data CachedRoutingTable = CachedRoutingTable
  { cachedTable  :: !RoutingTable
  , expiresAtNs  :: !Word64
  }

-- | A routing-aware connection pool that directs connections based on access mode.
data RoutingPool = RoutingPool
  { rpConfig       :: !ValidatedConfig
  , rpPoolConfig   :: !PoolConfig
  , rpRoutingDb    :: !(Maybe Text)
  , rpRefreshBuf   :: !Int
  , rpCacheRef     :: !(IORef (Maybe CachedRoutingTable))
  , rpPoolsRef     :: !(IORef (HashMap Text BoltPool))
  , rpRefreshLock  :: !(MVar ())
  , rpCounter      :: !(IORef Int)
  }


-- | Create a routing-aware connection pool. Connects to the seed address,
-- fetches the initial routing table, and sets up per-address pools.
createRoutingPool :: HasCallStack => ValidatedConfig -> RoutingPoolConfig -> IO RoutingPool
createRoutingPool cfg RoutingPoolConfig{..} = do
  let routingCfg = setRouting cfg Routing
  cacheRef <- newIORef Nothing
  poolsRef <- newIORef H.empty
  lock     <- newMVar ()
  counter  <- newIORef 0
  let rp = RoutingPool
        { rpConfig     = routingCfg
        , rpPoolConfig = poolConfig
        , rpRoutingDb  = routingDb
        , rpRefreshBuf = refreshBuffer
        , rpCacheRef   = cacheRef
        , rpPoolsRef   = poolsRef
        , rpRefreshLock = lock
        , rpCounter    = counter
        }
  -- Bootstrap: fetch routing table from seed
  _ <- refreshRoutingTable rp
  pure rp


-- | Destroy all per-address pools in the routing pool.
destroyRoutingPool :: RoutingPool -> IO ()
destroyRoutingPool RoutingPool{rpPoolsRef} = do
  pools <- readIORef rpPoolsRef
  mapM_ destroyPool pools
  writeIORef rpPoolsRef H.empty


-- | Pick the next address from a vector using round-robin.
roundRobin :: RoutingPool -> V.Vector Text -> IO Text
roundRobin RoutingPool{rpCounter} addrs = do
  idx <- atomicModifyIORef' rpCounter $ \n -> (n + 1, n)
  pure $ addrs V.! (idx `mod` V.length addrs)


-- | Acquire a connection routed by access mode, run an action, then release.
withRoutingConnection :: HasCallStack => RoutingPool -> AccessMode -> (Pipe -> IO a) -> IO a
withRoutingConnection rp mode action = do
  rt <- getOrRefreshTable rp
  let addrs = case mode of
        ReadAccess  -> readers rt
        WriteAccess -> writers rt
  when (V.null addrs) $
    throwIO $ RoutingTableError $ "No servers available for " <> T.pack (show mode)
  addr <- roundRobin rp addrs
  pool <- getOrCreatePool rp addr
  withConnection pool action


-- | Run a retrying transaction routed by access mode.
withRoutingTransaction :: HasCallStack => RoutingPool -> AccessMode -> BoltActionT IO a -> IO a
withRoutingTransaction rp mode action = do
  rt <- getOrRefreshTable rp
  let addrs = case mode of
        ReadAccess  -> readers rt
        WriteAccess -> writers rt
  when (V.null addrs) $
    throwIO $ RoutingTableError $ "No servers available for " <> T.pack (show mode)
  addr <- roundRobin rp addrs
  pool <- getOrCreatePool rp addr
  let rc = retryConfig (rpPoolConfig rp)
  withConnection pool $ \pipe -> do
    result <- runExceptT (runReaderT (runBoltActionT (withRetryTx rc action)) pipe)
    case result of
      Right x -> pure x
      Left  e -> throwIO e
  where
    withRetryTx :: RetryConfig -> BoltActionT IO a -> BoltActionT IO a
    withRetryTx RetryConfig{maxRetries, initialDelay, maxDelay} act =
        go maxRetries initialDelay
      where
        go 0 _     = withTx act
        go n delay = withTx act `catchError` \e ->
          if isTransient e then do
            liftIO $ threadDelay delay
            go (n - 1) (min maxDelay (delay * 2))
          else throwError e

    withTx :: MonadIO m => BoltActionT m a -> BoltActionT m a
    withTx act = do
      beginTx
      result <- act `catchError` \e -> do
        pipe <- ask
        st <- liftE $ P.getState pipe
        when (st == TXready || st == TXstreaming) $
          catchError rollbackTx (\_ -> pure ())
        throwError e
      commitTx
      pure result

    beginTx :: MonadIO m => BoltActionT m ()
    beginTx = do
      pipe <- ask
      liftE $ P.requireState pipe [Ready] "BEGIN"
      liftE $ P.flush pipe $ RBegin Begin
        { bookmarks  = V.empty
        , tx_timeout = Nothing
        , tx_metadata = H.empty
        , mode       = 'w'
        , db         = Nothing
        , imp_user   = Nothing
        }
      response <- P.fetch pipe
      case response of
        RSuccess _ -> liftE $ P.setState pipe TXready
        RFailure Failure{code, message} -> do
          liftE $ P.setState pipe Failed
          P.reset pipe
          throwError $ ResponseErrorFailure code message
        _ -> do
          P.reset pipe
          throwError $ WrongMessageFormat "Unexpected response to BEGIN"

    commitTx :: MonadIO m => BoltActionT m ()
    commitTx = do
      pipe <- ask
      liftE $ P.requireState pipe [TXready] "COMMIT"
      liftE $ P.flush pipe RCommit
      response <- P.fetch pipe
      case response of
        RSuccess _ -> liftE $ P.setState pipe Ready
        RFailure Failure{code, message} -> do
          liftE $ P.setState pipe Failed
          P.reset pipe
          throwError $ ResponseErrorFailure code message
        _ -> do
          P.reset pipe
          throwError $ WrongMessageFormat "Unexpected response to COMMIT"

    rollbackTx :: MonadIO m => BoltActionT m ()
    rollbackTx = do
      pipe <- ask
      liftE $ P.requireState pipe [TXready] "ROLLBACK"
      liftE $ P.flush pipe RRollback
      response <- P.fetch pipe
      case response of
        RSuccess _ -> liftE $ P.setState pipe Ready
        RFailure Failure{code, message} -> do
          liftE $ P.setState pipe Failed
          P.reset pipe
          throwError $ ResponseErrorFailure code message
        _ -> do
          P.reset pipe
          throwError $ WrongMessageFormat "Unexpected response to ROLLBACK"


-- | Get the cached routing table, refreshing if expired.
getOrRefreshTable :: RoutingPool -> IO RoutingTable
getOrRefreshTable rp@RoutingPool{rpCacheRef, rpRefreshBuf} = do
  cached <- readIORef rpCacheRef
  now <- getMonotonicTimeNSec
  let bufferNs = fromIntegral rpRefreshBuf * 1_000_000_000
  case cached of
    Just CachedRoutingTable{cachedTable, expiresAtNs}
      | now + bufferNs < expiresAtNs -> pure cachedTable
    _ -> refreshRoutingTable rp


-- | Refresh the routing table by connecting to the seed address.
refreshRoutingTable :: RoutingPool -> IO RoutingTable
refreshRoutingTable rp@RoutingPool{rpConfig, rpRoutingDb, rpCacheRef, rpRefreshLock} =
  withMVar rpRefreshLock $ \_ -> do
    -- Double-check after acquiring lock
    cached <- readIORef rpCacheRef
    now <- getMonotonicTimeNSec
    let bufferNs = fromIntegral (rpRefreshBuf rp) * 1_000_000_000
    case cached of
      Just CachedRoutingTable{cachedTable, expiresAtNs}
        | now + bufferNs < expiresAtNs -> pure cachedTable
      _ -> do
        pipe <- P.connect rpConfig
        result <- runExceptT $ runReaderT (runBoltActionT (getRoutingTable rpRoutingDb)) pipe
        P.close pipe
        case result of
          Left e   -> throwIO e
          Right rt -> do
            let expiresAt = now + fromIntegral (ttl rt) * 1_000_000_000
            writeIORef rpCacheRef $ Just CachedRoutingTable{cachedTable = rt, expiresAtNs = expiresAt}
            pure rt


-- | Get or create a pool for a given address.
getOrCreatePool :: RoutingPool -> Text -> IO BoltPool
getOrCreatePool RoutingPool{rpConfig, rpPoolConfig, rpPoolsRef} addr = do
  pools <- readIORef rpPoolsRef
  case H.lookup addr pools of
    Just pool -> pure pool
    Nothing   -> do
      let (h, p) = parseAddress addr
      let cfg = setHostPort rpConfig h p
      pool <- createPool cfg rpPoolConfig
      atomicModifyIORef' rpPoolsRef $ \ps -> (H.insert addr pool ps, ())
      pure pool


-- | Parse "host:port" into (host, port). Falls back to default port 7687.
parseAddress :: Text -> (Text, Word16)
parseAddress addr =
  case T.splitOn ":" addr of
    [h, p] -> case reads (T.unpack p) of
                [(port, "")] -> (h, port)
                _            -> (h, 7687)
    _       -> (addr, 7687)


-- | Set the routing field on a ValidatedConfig (avoids ambiguous record update).
setRouting :: ValidatedConfig -> Routing -> ValidatedConfig
setRouting ValidatedConfig{host, port, scheme, use_tls, versions, timeout, user_agent} r =
  ValidatedConfig{host, port, scheme, use_tls, versions, timeout, routing = r, user_agent}


-- | Set host and port on a ValidatedConfig (avoids ambiguous record update).
setHostPort :: ValidatedConfig -> Text -> Word16 -> ValidatedConfig
setHostPort ValidatedConfig{scheme, use_tls, versions, timeout, routing, user_agent} h p =
  ValidatedConfig{host = h, port = p, scheme, use_tls, versions, timeout, routing, user_agent}
