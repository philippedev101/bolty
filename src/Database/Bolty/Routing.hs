-- | Cluster-aware routing: automatic server discovery, read\/write splitting,
-- and failover for Neo4j causal clusters.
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
--   let cfg = def
--         { host    = \"router1.example.com\"
--         , scheme  = Basic \"neo4j\" \"password\"
--         , routing = RoutingSpec \"router1.example.com:7687\" mempty
--         }
--   vc <- case validateConfig cfg of
--     Success v -> pure v
--     Failure e -> fail (show e)
--   let rpc = defaultRoutingPoolConfig { routingDb = Just \"neo4j\" }
--   bracket (createRoutingPool vc rpc) destroyRoutingPool $ \\rp -> do
--     withRoutingTransaction rp WriteAccess $ \\conn ->
--       runBolt conn $ execute \"CREATE (:Item)\" mempty
--     counters <- routingPoolCounters rp
--     print counters
-- @
module Database.Bolty.Routing
  ( -- * Routing table
    getRoutingTable
  , RoutingTable(..)
    -- * Routing pool
  , RoutingPool
  , rpPoolConfig
  , rpRoutingDb
  , RoutingPoolConfig(..)
  , defaultRoutingPoolConfig
  , createRoutingPool
  , destroyRoutingPool
  , withRoutingConnection
  , acquireRoutingConnection
  , withRoutingTransaction
  , withRoutingTxConfig
  , withRoutingTxOutcome
  , invalidateRoutingTable
  , routingPoolCounters
    -- * Internals (exported for testing and sessions)
  , parseAddress
  , seedAddress
  , isTableFresh
  , computeExpiresAtNs
  , withRoutingConnectionBeginTx
  , PreBeginUnavailable(..)
  ) where

import           Control.Concurrent.MVar         (MVar, newMVar, withMVar)
import           Control.Exception               (SomeException, bracket, catch, finally,
                                                  fromException, mask, mask_, onException, throwIO,
                                                  toException, try)
import           Control.Monad                   (void, when)
import qualified Data.Foldable                   as F
import           Data.HashMap.Strict             (HashMap)
import qualified Data.HashMap.Strict             as HM
import           Data.HashSet                    (HashSet)
import qualified Data.HashSet                    as HS
import           Data.Int                        (Int64)
import           Data.IORef                      (IORef, atomicModifyIORef', atomicWriteIORef,
                                                  newIORef, readIORef)
import           Data.Kind                       (Type)
import qualified Data.List                       as L
import           Data.PackStream.Ps              (Ps)
import           Data.Text                       (Text)
import qualified Data.Text                       as T
import qualified Data.Text.Read                  as TR
import qualified Data.Vector                     as V
import           Data.Word                       (Word16, Word64)
import           GHC.Clock                       (getMonotonicTimeNSec)
import           GHC.Stack                       (HasCallStack, withFrozenCallStack)

import           Database.Bolty.AccessMode       (AccessMode(..))
import qualified Database.Bolty.Connection.Pipe  as P
import           Database.Bolty.Connection.Type
import qualified Database.Bolty.Connection.Type  as CT
import           Database.Bolty.Internal.Wire   (Request(..), Route(..), RouteExtra(..),
                                                 parseRoutingTable, txConfigToBegin)
import           Database.Bolty.Pool
import           Database.Bolty.Util             (showDecimal)


-- | Fetch the routing table from a Neo4j server using the BOLT @ROUTE@ message.
-- Works on both clusters and standalone Neo4j 4.4+ servers.
getRoutingTable :: HasCallStack => Connection -> Maybe Text -> IO RoutingTable
getRoutingTable conn = getRoutingTableWithContext conn HM.empty

getRoutingTableWithContext
  :: HasCallStack
  => Connection
  -> HashMap Text Ps
  -> Maybe Text
  -> IO RoutingTable
getRoutingTableWithContext conn routingCtx mDb =
  P.roundTripSuccessIO conn [Ready] "ROUTE"
    (RRoute Route
      { routing   = routingCtx
      , bookmarks = V.empty
      , extra     = RouteExtra { db = mDb, imp_user = Nothing }
      })
    $ \meta -> case parseRoutingTable meta of
      Right rt -> pure rt
      Left err -> throwIO $ RoutingTableError err


-- | Configuration for a routing-aware connection pool.
type RoutingPoolConfig :: Type
data RoutingPoolConfig = RoutingPoolConfig
  { poolConfig    :: !PoolConfig
  -- ^ Pool configuration applied to each per-server pool.
  , routingDb     :: !(Maybe Text)
  -- ^ Database name for routing table queries ('Nothing' = default database).
  , refreshBuffer :: {-# UNPACK #-} !Int
  -- ^ Seconds before TTL expiry to proactively refresh the routing table. Default: @10@.
  }

-- | Default routing pool configuration.
defaultRoutingPoolConfig :: RoutingPoolConfig
defaultRoutingPoolConfig = RoutingPoolConfig
  { poolConfig    = defaultPoolConfig
  , routingDb     = Nothing
  , refreshBuffer = 10
  }


type CachedRoutingTable :: Type
data CachedRoutingTable = CachedRoutingTable
  { cachedTable :: !RoutingTable
  , expiresAtNs :: {-# UNPACK #-} !Word64
  }

type CacheState :: Type
data CacheState = CacheState
  { csEpoch        :: {-# UNPACK #-} !Word64
  , csTable        :: !(Maybe CachedRoutingTable)
  , csKnownRouters :: ![Text]
  }

type PoolsState :: Type
data PoolsState = PoolsState
  { psActiveAddrs :: !(HashSet Text)
  , psPools       :: !(HashMap Text BoltPool)
  }

type PoolLookupOutcome :: Type
data PoolLookupOutcome
  = PoolClosed
  | PoolEvicted
  | PoolExisting !BoltPool
  | PoolInserted

-- | A routing-aware connection pool that directs connections based on access mode.
type RoutingPool :: Type
data RoutingPool = RoutingPool
  { rpConfig        :: !ValidatedConfig
  , _rpPoolConfig   :: !PoolConfig
  , _rpRoutingDb    :: !(Maybe Text)
  , rpRefreshBuf    :: {-# UNPACK #-} !Int
  , rpCacheState    :: !(IORef CacheState)
  , rpPoolsRef      :: !(IORef (Maybe PoolsState))
  , rpRefreshLock   :: !(MVar ())
  , rpCounter       :: !(IORef Int)
  , rpServerHintRef :: !(IORef (Maybe Int))
  }

-- | Read-only accessor for the 'PoolConfig' applied to per-server pools
-- managed by this 'RoutingPool'.
rpPoolConfig :: RoutingPool -> PoolConfig
rpPoolConfig = _rpPoolConfig

-- | Read-only accessor for the target database name used for @ROUTE@ queries
-- ('Nothing' = server default).
rpRoutingDb :: RoutingPool -> Maybe Text
rpRoutingDb = _rpRoutingDb


-- | Create a routing-aware connection pool. Connects to the seed address,
-- fetches the initial routing table, and sets up per-address pools.
createRoutingPool :: HasCallStack => ValidatedConfig -> RoutingPoolConfig -> IO RoutingPool
createRoutingPool cfg@ValidatedConfig{vcConfig = Config{routing = cfgRouting}} RoutingPoolConfig{..} = do
  validatePoolConfig poolConfig
  let routingCfg = case cfgRouting of
        NoRouting -> setRouting cfg Routing
        _         -> cfg
  cacheStateRef <- newIORef CacheState { csEpoch = 0, csTable = Nothing, csKnownRouters = [] }
  poolsRef      <- newIORef (Just PoolsState { psActiveAddrs = HS.empty, psPools = HM.empty })
  lock          <- newMVar ()
  counter       <- newIORef 0
  hintRef       <- newIORef Nothing
  let rp = RoutingPool
        { rpConfig        = routingCfg
        , _rpPoolConfig   = poolConfig
        , _rpRoutingDb    = routingDb
        , rpRefreshBuf    = refreshBuffer
        , rpCacheState    = cacheStateRef
        , rpPoolsRef      = poolsRef
        , rpRefreshLock   = lock
        , rpCounter       = counter
        , rpServerHintRef = hintRef
        }
  _ <- refreshRoutingTable rp
  pure rp


destroyPoolsAll :: Foldable t => t BoltPool -> IO ()
destroyPoolsAll = foldr (\p acc -> void (P.trySync (destroyPool p)) `finally` acc) (pure ())


-- | Destroy all per-address pools in the routing pool.
destroyRoutingPool :: RoutingPool -> IO ()
destroyRoutingPool RoutingPool{rpPoolsRef} = mask_ $ do
  mState <- atomicModifyIORef' rpPoolsRef $ \st -> (Nothing, st)
  case mState of
    Nothing                  -> pure ()
    Just PoolsState{psPools} -> destroyPoolsAll psPools


ensureNotClosed :: RoutingPool -> IO ()
ensureNotClosed RoutingPool{rpPoolsRef} = do
  mPools <- readIORef rpPoolsRef
  case mPools of
    Nothing -> throwIO $ InvalidState Disconnected "RoutingPool has been destroyed"
    Just _  -> pure ()


-- | Read an aggregated snapshot of 'PoolCounters' across all currently active
-- per-address pools managed by this 'RoutingPool'.
routingPoolCounters :: RoutingPool -> IO PoolCounters
routingPoolCounters RoutingPool{rpPoolsRef} = do
  mState <- readIORef rpPoolsRef
  case mState of
    Nothing                  -> pure (PoolCounters 0 0 0)
    Just PoolsState{psPools} -> do
      snaps <- traverse poolCounters psPools
      pure $ F.foldl' addCounters (PoolCounters 0 0 0) snaps
  where
    addCounters (PoolCounters a1 q1 w1) (PoolCounters a2 q2 w2) =
      PoolCounters (a1 + a2) (q1 + q2) (w1 + w2)


-- | Invalidate the cached routing table, forcing a refresh on the next operation
-- while retaining previously discovered router addresses for failover.
invalidateRoutingTable :: RoutingPool -> IO ()
invalidateRoutingTable RoutingPool{rpCacheState} =
  atomicModifyIORef' rpCacheState $ \CacheState{csEpoch, csKnownRouters} ->
    (CacheState { csEpoch = csEpoch + 1, csTable = Nothing, csKnownRouters }, ())


nextStartIdx :: RoutingPool -> IO Int
nextStartIdx RoutingPool{rpCounter} =
  atomicModifyIORef' rpCounter $ \n -> (n + 1, n)


selectRoutedAddrs :: HasCallStack => RoutingPool -> AccessMode -> IO (V.Vector Text, Int)
selectRoutedAddrs rp mode = withFrozenCallStack $ do
  (rt, _) <- getOrRefreshTableWithSource rp
  let addrs = case mode of
        ReadAccess  -> readers rt
        WriteAccess -> writers rt
  when (V.null addrs) $ do
    invalidateRoutingTable rp
    throwIO $ RoutingTableError $ "No servers available for " <> T.pack (show mode)
  startIdx <- nextStartIdx rp
  pure (addrs, startIdx)


selectRoutedAddrsForBegin :: HasCallStack => RoutingPool -> AccessMode -> IO (V.Vector Text, Int)
selectRoutedAddrsForBegin rp mode = withFrozenCallStack $ do
  (rt, fromCache) <- getOrRefreshTableWithSource rp
  let addrs = case mode of
        ReadAccess  -> readers rt
        WriteAccess -> writers rt
  if V.null addrs
    then do
      invalidateRoutingTable rp
      let err = RoutingTableError $ "No servers available for " <> T.pack (show mode)
      if fromCache
        then throwIO (PreBeginUnavailable (toException err))
        else throwIO err
    else do
      startIdx <- nextStartIdx rp
      pure (addrs, startIdx)


tryRoundRobin
  :: RoutingPool
  -> V.Vector Text
  -> Int
  -> (SomeException -> IO a)
  -> (SomeException -> IO a)
  -> (BoltPool -> IO a)
  -> IO a
tryRoundRobin rp addrs startIdx onExhausted onEvicted usePool = go 0
  where
    len = V.length addrs
    go offset = do
      let addr = addrs V.! ((startIdx + offset) `mod` len)
      ePool <- try @SomeException (getOrCreatePool rp addr)
      case ePool of
        Left e
          | Just (RoutingTableError _) <- fromException e -> onEvicted e
          | otherwise -> throwIO e
        Right pool -> do
          res <- try (usePool pool)
          case res of
            Right x -> pure x
            Left (e :: SomeException)
              | isConnectionError e ->
                  if offset + 1 < len
                    then go (offset + 1)
                    else do
                      invalidateRoutingTable rp
                      onExhausted e
              | otherwise -> translateEvictedPool rp onEvicted e


translateEvictedPool :: RoutingPool -> (SomeException -> IO a) -> SomeException -> IO a
translateEvictedPool rp onEvicted e = case fromException e of
  Just (InvalidState Disconnected "BoltPool has been destroyed") -> do
    ensureNotClosed rp
    onEvicted (toException (RoutingTableError "Per-address pool was evicted by a routing table refresh"))
  _ -> throwIO e


-- | Acquire a connection routed by access mode, run an action, then release.
withRoutingConnection :: HasCallStack => RoutingPool -> AccessMode -> (Connection -> IO a) -> IO a
withRoutingConnection rp mode action = do
  (addrs, startIdx) <- selectRoutedAddrs rp mode
  tryRoundRobin rp addrs startIdx throwIO throwIO (`withConnection` action)


-- | Acquire a routed connection by access mode. Returns a
-- 'CheckedOutConnection' that must be released by the caller.
acquireRoutingConnection :: HasCallStack => RoutingPool -> AccessMode -> IO CheckedOutConnection
acquireRoutingConnection rp mode = do
  (addrs, startIdx) <- selectRoutedAddrs rp mode
  tryRoundRobin rp addrs startIdx throwIO throwIO acquireConnection


-- | Internal transaction-oriented routed checkout with pre-@BEGIN@ round-robin
-- failover.
withRoutingConnectionBeginTx
  :: HasCallStack
  => RoutingPool
  -> AccessMode
  -> (Connection -> IO ())
  -> ((forall x. IO x -> IO x) -> Connection -> IO a)
  -> IO a
withRoutingConnectionBeginTx rp mode beginAction txBody = do
  (addrs, startIdx) <- selectRoutedAddrsForBegin rp mode
  mask $ \restore -> do
    coc <- tryRoundRobin rp addrs startIdx (throwIO . PreBeginUnavailable) (throwIO . PreBeginUnavailable) (acquireOnPool True)
    let conn = cocConnection coc
    res <- txBody restore conn `onException`
      (P.tryRollback conn `finally` releaseConnection coc)
    releaseConnection coc
    pure res
  where
    isRoutingFailure :: SomeException -> Bool
    isRoutingFailure e = case fromException @Error e of
      Just (RoutingTableError _) -> True
      Just err                   -> isRoutingError err
      Nothing                    -> False

    acquireOnPool canRetryBegin pool = do
      coc <- acquireConnection pool
      beginRes <- P.trySync (beginAction (cocConnection coc))
                    `onException` releaseConnectionOnError coc
      case beginRes of
        Right () -> pure coc
        Left e
          | canRetryBegin, isConnectionError e -> do
              releaseConnectionOnError coc
              acquireOnPool False pool
          | isRoutingFailure e -> do
              releaseConnection coc
              invalidateRoutingTable rp
              throwIO (PreBeginUnavailable e)
          | otherwise -> do
              if isConnectionError e
                then releaseConnectionOnError coc
                else releaseConnection coc
              throwIO e


resolveRoutingDb :: HasCallStack => RoutingPool -> Maybe Text -> IO (Maybe Text)
resolveRoutingDb rp mDb = withFrozenCallStack $ case (mDb, rpRoutingDb rp) of
  (Nothing, rDb) -> pure rDb
  (Just tDb, Just rDb)
    | tDb == rDb -> pure (Just tDb)
    | otherwise  -> throwIO $ WrongMessageFormat $
        "TxConfig txDatabase (" <> tDb <> ") does not match RoutingPool routingDb (" <> rDb <> ")"
  (Just tDb, Nothing) -> throwIO $ WrongMessageFormat $
    "TxConfig txDatabase (" <> tDb <> ") does not match RoutingPool routingDb (Nothing / default database)"


maybeInvalidateRoutingErr :: RoutingPool -> SomeException -> IO ()
maybeInvalidateRoutingErr rp err = case fromException @Error err of
  Just (RoutingTableError _)    -> void $ P.trySync (invalidateRoutingTable rp)
  Just e | isRoutingError e     -> void $ P.trySync (invalidateRoutingTable rp)
  _                             -> pure ()


-- | Run a retrying transaction routed by access mode.
withRoutingTransaction :: HasCallStack => RoutingPool -> AccessMode -> (Connection -> IO a) -> IO a
withRoutingTransaction rp mode = withRoutingTxConfig rp defaultTxConfig { txMode = mode }


-- | Run a retrying routed transaction with full 'TxConfig' options.
-- When @txDatabase@ is 'Nothing', inherits @rpRoutingDb rp@; an explicit
-- @Just db@ must match @rpRoutingDb rp@ or 'WrongMessageFormat' is thrown.
withRoutingTxConfig :: HasCallStack => RoutingPool -> TxConfig -> (Connection -> IO a) -> IO a
withRoutingTxConfig rp txCfg action = do
  effectiveDb <- resolveRoutingDb rp (txDatabase txCfg)
  let effectiveBegin = txConfigToBegin txCfg { txDatabase = effectiveDb }
  retryTxLoop (retryConfig (rpPoolConfig rp)) (Just (invalidateRoutingTable rp)) $
    withRoutingConnectionBeginTx rp (txMode txCfg)
      (\conn -> P.beginTx conn effectiveBegin)
      $ \restore conn -> do
          result <- restore (action conn) `onException` P.tryRollback conn
          _ <- P.commitTx conn `onException` P.tryRollback conn
          pure result


-- | Run a single-attempt (non-retrying) explicit-decision routed transaction
-- with full 'TxConfig' options.
--
-- Inherits or validates @txDatabase@ against 'rpRoutingDb', retries once after
-- refreshing the routing table if all cached servers fail or a per-address pool
-- is evicted before @BEGIN@ succeeds (never re-running the user callback),
-- invalidates the cached routing table if a routing error occurs during
-- execution or @COMMIT@, rolls back cleanly on exceptions or 'RollbackTx',
-- propagates explicit server rejections ('ResponseErrorFailure') and pre-send
-- 'InvalidState' errors as exceptions, and surfaces genuinely ambiguous
-- wire\/timeout @COMMIT@ failures as 'TxCommitUnconfirmed' (marking the
-- connection defunct).
withRoutingTxOutcome
  :: HasCallStack
  => RoutingPool
  -> TxConfig
  -> (Connection -> IO (a, TxDecision))
  -> IO (TxOutcome a)
withRoutingTxOutcome rp txCfg action = do
  effectiveDb <- resolveRoutingDb rp (txDatabase txCfg)
  let effectiveBegin = txConfigToBegin txCfg { txDatabase = effectiveDb }
      runOnce =
        withRoutingConnectionBeginTx rp (txMode txCfg)
          (\conn -> P.beginTx conn effectiveBegin)
          (\restore conn -> do
              bodyRes <- P.trySync (restore (action conn)) `onException` P.tryRollback conn
              case bodyRes of
                Left err -> do
                  maybeInvalidateRoutingErr rp err
                  P.tryRollback conn
                  throwIO err
                Right (val, decision) ->
                  P.finishTxOutcome conn restore (maybeInvalidateRoutingErr rp) val decision)
  runOnce `catch` \(PreBeginUnavailable _) ->
    runOnce `catch` \(PreBeginUnavailable orig) -> throwIO orig


-- | Check whether a cached routing table is still fresh using overflow-safe
-- 'Integer' arithmetic (clamping negative @refreshBuffer@ to @0@).
isTableFresh :: Word64 -> Int -> Word64 -> Bool
isTableFresh now refreshBufSec expiresAtNs =
  let bufNs = toInteger (max 0 refreshBufSec) * 1_000_000_000
  in toInteger now + bufNs < toInteger expiresAtNs


-- | Compute saturating monotonic nanosecond expiry from @now@ and server @ttl@
-- (clamping negative @ttl@ to @0@).
computeExpiresAtNs :: Word64 -> Int64 -> Word64
computeExpiresAtNs now ttlSec =
  let total = toInteger now + toInteger (max 0 ttlSec) * 1_000_000_000
  in if total >= toInteger (maxBound :: Word64)
       then maxBound
       else fromInteger total


getOrRefreshTableWithSource :: RoutingPool -> IO (RoutingTable, Bool)
getOrRefreshTableWithSource rp@RoutingPool{rpCacheState, rpRefreshBuf} = do
  ensureNotClosed rp
  CacheState{csTable} <- readIORef rpCacheState
  now <- getMonotonicTimeNSec
  case csTable of
    Just CachedRoutingTable{cachedTable, expiresAtNs}
      | isTableFresh now rpRefreshBuf expiresAtNs -> pure (cachedTable, True)
    _ -> (, False) <$> refreshRoutingTable rp


refreshRoutingTable :: RoutingPool -> IO RoutingTable
refreshRoutingTable rp@RoutingPool{rpConfig, rpCacheState, rpRefreshLock} =
  withMVar rpRefreshLock $ \_ -> go (2 :: Int)
  where
    go remaining = do
      ensureNotClosed rp
      CacheState{csEpoch = startEpoch, csTable = cached, csKnownRouters} <- readIORef rpCacheState
      now <- getMonotonicTimeNSec
      case cached of
        Just CachedRoutingTable{cachedTable, expiresAtNs}
          | isTableFresh now (rpRefreshBuf rp) expiresAtNs -> pure cachedTable
        _ -> do
          let seedAddr = seedAddress rpConfig
              allAddrs = L.nub (csKnownRouters <> [seedAddr])
          (rt, committed) <- tryRefreshFrom rp startEpoch allAddrs
          if committed
            then pure rt
            else if remaining > 0
              then go (remaining - 1)
              else throwIO $ RoutingTableError
                "Routing table was continuously invalidated during refresh"


isFatalRouterError :: SomeException -> Bool
isFatalRouterError e = case fromException e of
  Just AuthentificationFailed         -> True
  Just (UnsupportedServerVersion _)   -> True
  Just err@(ResponseErrorFailure _ _) -> not (isTransient err) && not (isRoutingError err)
  _                                   -> False


tryRefreshFrom :: RoutingPool -> Word64 -> [Text] -> IO (RoutingTable, Bool)
tryRefreshFrom _rp _startEpoch [] =
  throwIO $ RoutingTableError "Could not reach any router to refresh routing table"
tryRefreshFrom rp@RoutingPool{rpConfig, _rpPoolConfig, _rpRoutingDb, rpCacheState, rpServerHintRef} startEpoch (addr:rest) = do
  let (h, p) = parseAddress addr
      cfg = setHostPort rpConfig h p
      routingCtx = routingContextMap (vcConfig rpConfig).routing
      connectRouter = P.connect cfg `catchConnectFailure` poolEventLogger _rpPoolConfig
  result <- P.trySync $ bracket connectRouter P.close $ \conn -> do
    rt <- getRoutingTableWithContext conn routingCtx _rpRoutingDb
    pure (rt, P.connectionServerIdleTimeout conn)
  case result of
    Right (rt, mHint) -> do
      now' <- getMonotonicTimeNSec
      let expiresAt  = computeExpiresAtNs now' (ttl rt)
          newRouters = V.toList (routers rt)
          activeSet  = HS.fromList (V.toList (routers rt) <> V.toList (readers rt) <> V.toList (writers rt))
      atomicWriteIORef rpServerHintRef mHint
      committed <- mask_ $ do
        atomicModifyIORef' (rpPoolsRef rp) $ \case
          Nothing -> (Nothing, ())
          Just st@PoolsState{psActiveAddrs} ->
            (Just st { psActiveAddrs = HS.union psActiveAddrs activeSet }, ())
        c <- atomicModifyIORef' rpCacheState $ \cur@CacheState{csEpoch, csKnownRouters} ->
          let mergedRouters = if null newRouters then csKnownRouters else newRouters
          in if csEpoch == startEpoch
               then (CacheState csEpoch (Just CachedRoutingTable { cachedTable = rt, expiresAtNs = expiresAt }) mergedRouters, True)
               else (cur { csKnownRouters = mergedRouters }, False)
        when c $ evictStalePools rp rt
        pure c
      pure (rt, committed)
    Left err
      | isFatalRouterError err -> throwIO err
      | not (null rest)        -> tryRefreshFrom rp startEpoch rest
      | otherwise              -> throwIO $ RoutingTableError $
          "Could not reach any router to refresh routing table: " <> T.pack (show err)


evictStalePools :: RoutingPool -> RoutingTable -> IO ()
evictStalePools RoutingPool{rpPoolsRef} rt = mask_ $ do
  let activeSet = HS.fromList (V.toList (routers rt) <> V.toList (readers rt) <> V.toList (writers rt))
      activeMap = HS.toMap activeSet
  evicted <- atomicModifyIORef' rpPoolsRef $ \case
    Nothing -> (Nothing, [])
    Just PoolsState{psPools} ->
      let keep  = HM.intersection psPools activeMap
          stale = HM.elems (HM.difference psPools activeMap)
      in (Just PoolsState { psActiveAddrs = activeSet, psPools = keep }, stale)
  destroyPoolsAll evicted


getOrCreatePool :: RoutingPool -> Text -> IO BoltPool
getOrCreatePool RoutingPool{rpConfig, _rpPoolConfig, rpPoolsRef, rpServerHintRef} addr = do
  mState <- readIORef rpPoolsRef
  case mState of
    Nothing -> throwIO $ InvalidState Disconnected "RoutingPool has been destroyed"
    Just PoolsState{psActiveAddrs, psPools}
      | not (HS.member addr psActiveAddrs) ->
          throwIO $ RoutingTableError $ "Server address no longer in active routing table: " <> addr
      | Just pool <- HM.lookup addr psPools -> pure pool
      | otherwise -> mask $ \restore -> do
          let (h, p) = parseAddress addr
              cfg = setHostPort rpConfig h p
          mHint <- readIORef rpServerHintRef
          newPool <- restore $ createPoolWithHint mHint cfg _rpPoolConfig
          outcome <- atomicModifyIORef' rpPoolsRef $ \case
            Nothing -> (Nothing, PoolClosed)
            Just st@PoolsState{psActiveAddrs = curActive, psPools = ps}
              | not (HS.member addr curActive) ->
                  (Just st, PoolEvicted)
              | Just existing <- HM.lookup addr ps ->
                  (Just st, PoolExisting existing)
              | otherwise ->
                  (Just st { psPools = HM.insert addr newPool ps }, PoolInserted)
          case outcome of
            PoolClosed -> do
              destroyPool newPool
              throwIO $ InvalidState Disconnected "RoutingPool has been destroyed"
            PoolEvicted -> do
              destroyPool newPool
              throwIO $ RoutingTableError $ "Server address no longer in active routing table: " <> addr
            PoolExisting existing -> do
              destroyPool newPool
              pure existing
            PoolInserted -> pure newPool


-- | Parse @\"host:port\"@ or @\"[ipv6]:port\"@ into @(host, port)@.
-- Falls back to default port @7687@ when port is absent, non-numeric, or outside
-- @[1..65535]@.
parseAddress :: Text -> (Text, Word16)
parseAddress addr
  | Just rest <- T.stripPrefix "[" addr =
      case T.breakOn "]" rest of
        (h, afterBracket)
          | Just portPart <- T.stripPrefix "]:" afterBracket -> (h, parsePort portPart)
          | afterBracket == "]" -> (h, 7687)
          | otherwise -> (addr, 7687)
  | otherwise =
      case T.splitOn ":" addr of
        [h, p] -> (h, parsePort p)
        _      -> (addr, 7687)
  where
    parsePort :: Text -> Word16
    parsePort p = case TR.decimal p :: Either String (Integer, Text) of
      Right (n, "") | n >= 1 && n <= 65535 -> fromIntegral n
      _                                    -> 7687


-- | Format a 'ValidatedConfig' host and port as a router address string,
-- bracketing bare IPv6 literals so 'parseAddress' round-trips them cleanly.
seedAddress :: ValidatedConfig -> Text
seedAddress ValidatedConfig{vcConfig = Config{host = h, port = p}} =
  let hPart
        | T.any (== ':') h && not ("[" `T.isPrefixOf` h) = "[" <> h <> "]"
        | otherwise = h
  in hPart <> ":" <> showDecimal p


setRouting :: ValidatedConfig -> Routing -> ValidatedConfig
setRouting vc r = vc { vcConfig = (vcConfig vc) { CT.routing = r } }

setHostPort :: ValidatedConfig -> Text -> Word16 -> ValidatedConfig
setHostPort vc h p = vc { vcConfig = (vcConfig vc) { host = h, port = p } }
