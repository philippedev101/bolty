-- | Internal module. Not part of the public API.
module Database.Bolty.Connection
  ( queryIO
  , queryPIO
  , queryIO'
  , queryPIO'
  , queryPWithFieldsIO
  , queryPMetaIO
  , requestRunStreamWithModeIO
  , requestPullBatchIO
  , requestDiscardIO
  , fireStreamLogger
  , withErrorLogger
  , fireErrorLogger
  , fireErrorLoggerTo
  , withTxMode
  ) where

import           Prelude

import           Control.Exception                (SomeException, bracket_, mask, onException, throwIO)
import           Control.Monad                    (unless, when)
import           Data.Foldable                    (forM_)
import qualified Data.HashMap.Lazy                as H
import           Data.Int                         (Int64)
import           Data.IORef                       (IORef, newIORef, readIORef, writeIORef)
import           Data.Kind                        (Type)
import           Data.PackStream.Ps               (Ps, fromPs)
import           Data.PackStream.Result           (Result(..))
import           Data.Text                        (Text)
import qualified Data.Text                        as T
import qualified Data.Vector                      as V
import qualified Data.Vector.Mutable              as MV
import           Data.Word                        (Word64)
import           Debug.Trace                      (traceEventIO)
import           GHC.Clock                        (getMonotonicTimeNSec)
import           GHC.Stack                        (HasCallStack)

import           Database.Bolty.AccessMode        (AccessMode(..))
import qualified Database.Bolty.Connection.Pipe   as P
import           Database.Bolty.Connection.Pipe   (fireErrorLoggerTo, withErrorLogger)
import           Database.Bolty.Connection.Type
import           Database.Bolty.Logging
import           Database.Bolty.Message.Request
import           Database.Bolty.Message.Response
import           Database.Bolty.Record


-- ---------------------------------------------------------------------------
-- Growable vector (O(n) amortized appends via mutable IOVector + doubling)
-- ---------------------------------------------------------------------------

type GrowVec :: Type -> Type
type role GrowVec representational
data GrowVec a = GrowVec
  { gvBuf :: !(IORef (MV.IOVector a))
  , gvLen :: !(IORef Int)
  }

newGrowVec :: IO (GrowVec a)
newGrowVec = do
  buf <- MV.new 64
  GrowVec <$> newIORef buf <*> newIORef 0

pushGrowVec :: GrowVec a -> a -> IO ()
pushGrowVec GrowVec{gvBuf, gvLen} x = do
  i <- readIORef gvLen
  buf <- readIORef gvBuf
  buf' <- if i >= MV.length buf
          then MV.unsafeGrow buf (MV.length buf)
          else pure buf
  MV.write buf' i x
  writeIORef gvBuf buf'
  writeIORef gvLen (i + 1)

freezeGrowVec :: GrowVec a -> IO (V.Vector a)
freezeGrowVec GrowVec{gvBuf, gvLen} = do
  n <- readIORef gvLen
  buf <- readIORef gvBuf
  V.unsafeFreeze (MV.take n buf)


-- | Run a query, return only records.
queryIO :: HasCallStack => Connection -> Text -> IO (V.Vector Record)
queryIO conn cypher = records <$> queryPIO' conn cypher H.empty

-- | Run a parameterized query, return only records.
queryPIO :: HasCallStack => Connection -> Text -> H.HashMap Text Ps -> IO (V.Vector Record)
queryPIO conn cypher params = records <$> queryPIO' conn cypher params

-- | Run a query, return full response.
queryIO' :: HasCallStack => Connection -> Text -> IO SuccessPull
queryIO' conn cypher = queryPIO' conn cypher H.empty

-- | Run a parameterized query, return full response.
queryPIO' :: HasCallStack => Connection -> Text -> H.HashMap Text Ps -> IO SuccessPull
queryPIO' conn cypher params = do
  (runResp, pullResp, clientNs) <- timedQuery conn cypher params
  fireLogger conn cypher params runResp pullResp clientNs
  fireNotifications conn pullResp
  pure pullResp


-- | Send RUN for a streaming query with an explicit 'AccessMode' (used for
-- auto-commit queries; inside an explicit transaction, the transaction's own
-- @BEGIN@ mode applies).
--
-- Inside an explicit transaction (@TXready@) the connection stays in @TXready@
-- once RUN completes because the wire is idle and Bolt 4+ allows interleaving
-- statements via @qid@. For auto-commit queries (@Ready@), the connection
-- transitions to @Streaming@. Returns @(runResponse, isExplicitTransaction)@.
requestRunStreamWithModeIO
  :: HasCallStack
  => Connection -> AccessMode -> Text -> H.HashMap Text Ps -> IO (SuccessRun, Bool)
requestRunStreamWithModeIO conn accessMode cypher params =
  mask $ \restore -> do
    st <- P.getState conn
    P.requireStateIO conn [Ready, TXready] "RUN"
    let isExplicit = st == TXready
        request = if isExplicit
          then RRunExplicitTransaction $ RunExplicitTransaction cypher params defaultRunExtra
          else RRunAutoCommitTransaction $ mkRunAutoCommitWithMode accessMode cypher params
    response <- restore (P.sendRequestIO conn.rawConnection conn.timeout_milliseconds request
                         >> P.receiveResponseIO conn.rawConnection conn.timeout_milliseconds)
                  `onException` P.setState conn Defunct
    case response of
      RSuccess meta -> do
        P.setState conn $ if isExplicit then TXready else Streaming
        case makeResponseRunAutoCommitTransaction meta of
          Left err -> do
            P.setState conn Defunct
            throwIO $ WrongMessageFormat err
          Right v  -> pure (v, isExplicit)
      RIgnored -> handleFailedOrIgnored restore conn isExplicit ResponseErrorIgnored
      RFailure Failure{code, message} ->
        handleFailedOrIgnored restore conn isExplicit (ResponseErrorFailure code message)
      RRecord _ -> do
        P.setState conn Defunct
        throwIO ResponseErrorRecords

-- | Pull a single batch of up to @batchSize@ records for an open stream cursor.
-- @batchSize@ must be @> 0@ or @-1@ (pull all remaining records).
--
-- Once the batch's terminating @SUCCESS@ arrives, all wire frames for this
-- @PULL@ are drained:
--
-- * Inside an explicit transaction (@isExplicit = True@), the connection
--   returns to @TXready@ even when @has_more = true@, allowing interleaved
--   secondary queries on the same connection via Bolt 4+ @qid@.
-- * For auto-commit queries (@isExplicit = False@), the connection stays in
--   @Streaming@ while @has_more = true@ and transitions to @Ready@ on the
--   final batch.
--
-- Returns @(records, hasMore, finalMeta)@.
requestPullBatchIO
  :: HasCallStack
  => Connection
  -> Int64
  -> Maybe Int64
  -> Bool
  -> IO (V.Vector Record, Bool, Maybe QueryMeta)
requestPullBatchIO conn batchSize mQid isExplicit = do
  when (batchSize == 0 || batchSize < -1) $
    throwIO $ WrongMessageFormat "PULL fetchSize must be > 0 or -1"
  mask $ \restore -> do
    if isExplicit
      then P.requireStateIO conn [TXready] "PULL" >> P.setState conn TXstreaming
      else P.requireStateIO conn [Streaming] "PULL"
    gv <- newGrowVec
    let firstFetch = restore (P.sendRequestIO conn.rawConnection conn.timeout_milliseconds (RPull Pull { n = batchSize, qid = mQid })
                              >> P.receiveResponseIO conn.rawConnection conn.timeout_milliseconds)
                       `onException` P.setState conn Defunct
        recvNext = restore (P.receiveResponseIO conn.rawConnection conn.timeout_milliseconds)
                     `onException` P.setState conn Defunct
        go response = case response of
          RRecord record -> pushGrowVec gv record >> recvNext >>= go
          RSuccess meta -> do
            let more = hasMoreMeta meta
            recs <- freezeGrowVec gv
            if isExplicit
              then P.setState conn TXready
              else unless more $ P.setState conn Ready
            if more
              then pure (recs, True, Nothing)
              else case makeSuccessPull V.empty meta of
                Left err                 -> throwIO $ WrongMessageFormat err
                Right SuccessPull{infos} -> pure (recs, False, Just infos)
          RIgnored -> handleFailedOrIgnored restore conn isExplicit ResponseErrorIgnored
          RFailure Failure{code, message} ->
            handleFailedOrIgnored restore conn isExplicit (ResponseErrorFailure code message)
    firstFetch >>= go

-- | Discard all remaining records for an open stream cursor via Bolt @DISCARD@.
-- Requires a clean wire boundary: @TXready@ for explicit transactions or
-- @Streaming@ for auto-commit queries. Returns the final 'QueryMeta' and leaves
-- the connection in @Ready@ (auto-commit) or @TXready@ (explicit transaction).
requestDiscardIO :: HasCallStack => Connection -> Maybe Int64 -> Bool -> IO QueryMeta
requestDiscardIO conn mQid isExplicit =
  mask $ \restore -> do
    if isExplicit
      then P.requireStateIO conn [TXready] "DISCARD"
      else P.requireStateIO conn [Streaming] "DISCARD"
    let go = do
          response <- restore (P.sendRequestIO conn.rawConnection conn.timeout_milliseconds (RDiscard Discard { n = -1, qid = mQid })
                               >> P.receiveResponseIO conn.rawConnection conn.timeout_milliseconds)
                        `onException` P.setState conn Defunct
          case response of
            RSuccess meta ->
              if hasMoreMeta meta
                then go
                else do
                  P.setState conn $ if isExplicit then TXready else Ready
                  case makeSuccessPull V.empty meta of
                    Left err                 -> throwIO $ WrongMessageFormat err
                    Right SuccessPull{infos} -> pure infos
            RIgnored -> handleFailedOrIgnored restore conn isExplicit ResponseErrorIgnored
            RFailure Failure{code, message} ->
              handleFailedOrIgnored restore conn isExplicit (ResponseErrorFailure code message)
            RRecord _ -> do
              P.setState conn Defunct
              throwIO ResponseErrorRecords
    go

-- | Run a parameterized query, returning column names alongside records.
queryPWithFieldsIO :: HasCallStack => Connection -> T.Text -> H.HashMap T.Text Ps -> IO (V.Vector T.Text, V.Vector Record)
queryPWithFieldsIO conn cypher params = do
  (runResp, pullResp, clientNs) <- timedQuery conn cypher params
  fireLogger conn cypher params runResp pullResp clientNs
  fireNotifications conn pullResp
  pure (successFields runResp, records pullResp)

-- | Run a parameterized query, returning field names, records, and metadata.
queryPMetaIO :: HasCallStack => Connection -> T.Text -> H.HashMap T.Text Ps -> IO (V.Vector T.Text, V.Vector Record, QueryMeta)
queryPMetaIO conn cypher params = do
  (runResp, pullResp, clientNs) <- timedQuery conn cypher params
  fireLogger conn cypher params runResp pullResp clientNs
  fireNotifications conn pullResp
  pure (successFields runResp, records pullResp, infos pullResp)


-- ---------------------------------------------------------------------------
-- Internal: pipelined RUN + PULL, timing & logging
-- ---------------------------------------------------------------------------

hasMoreMeta :: H.HashMap T.Text Ps -> Bool
hasMoreMeta meta = case H.lookup "has_more" meta of
  Just hm -> case fromPs hm of
    Success True -> True
    _            -> False
  Nothing -> False

handleFailedOrIgnored
  :: (forall x. IO x -> IO x)
  -> Connection
  -> Bool
  -> Error
  -> IO a
handleFailedOrIgnored restore conn isExplicit err = do
  P.setState conn Failed
  -- Auto-commit queries recover to Ready immediately; explicit transactions
  -- stay in Failed so subsequent queries cannot silently auto-commit.
  unless isExplicit $ restore (P.safeReset conn)
  throwIO err

-- | Drain the pipelined @PULL@ response (@RIgnored@) after @RUN@ failed or was
-- ignored. Marks 'Defunct' if the server responds with anything other than
-- @RIgnored@ or if draining fails.
drainPipelinedPull :: (forall x. IO x -> IO x) -> Connection -> Bool -> IO ()
drainPipelinedPull restore conn isExplicit = do
  P.setState conn Failed
  cleanupRes <- P.trySync $
    ( restore $ do
        pullDrain <- P.receiveResponseIO conn.rawConnection conn.timeout_milliseconds
        case pullDrain of
          RIgnored -> unless isExplicit $ P.reset conn
          _        -> P.setState conn Defunct
    ) `onException` P.setState conn Defunct
  case cleanupRes of
    Right () -> pure ()
    Left _   -> P.setState conn Defunct

parseRunResponse
  :: (forall x. IO x -> IO x)
  -> Connection
  -> Bool
  -> Response
  -> IO SuccessRun
parseRunResponse restore conn isExplicit runResponse = case runResponse of
  RSuccess meta -> do
    P.setState conn $ if isExplicit then TXstreaming else Streaming
    case makeResponseRunAutoCommitTransaction meta of
      Left err -> P.setState conn Defunct >> throwIO (WrongMessageFormat err)
      Right v  -> pure v
  RFailure Failure{code, message} -> do
    drainPipelinedPull restore conn isExplicit
    throwIO $ ResponseErrorFailure code message
  RIgnored -> do
    drainPipelinedPull restore conn isExplicit
    throwIO ResponseErrorIgnored
  RRecord _ -> do
    P.setState conn Defunct
    throwIO ResponseErrorRecords

-- | Run a query with monotonic clock timing, returning the responses and elapsed nanoseconds.
-- Uses Bolt pipelining: sends RUN + PULL before reading either response,
-- saving one network round-trip compared to the sequential approach.
timedQuery :: HasCallStack => Connection -> T.Text -> H.HashMap T.Text Ps -> IO (SuccessRun, SuccessPull, Word64)
timedQuery conn cypher params = do
  t0 <- getMonotonicTimeNSec
  let runWire = do
        when (conn.fetchSize == 0 || conn.fetchSize < -1) $
          throwIO $ WrongMessageFormat "PULL fetchSize must be > 0 or -1"
        bracket_ (traceEventIO "START boltWireIO") (traceEventIO "STOP boltWireIO") $
          mask $ \restore -> do
            st <- P.getState conn
            P.requireStateIO conn [Ready, TXready] "RUN"
            let isExplicit = st == TXready
                runRequest = if isExplicit
                  then RRunExplicitTransaction $ RunExplicitTransaction cypher params defaultRunExtra
                  else RRunAutoCommitTransaction $ mkRunAutoCommit cypher params
                pull = Pull { n = conn.fetchSize, qid = Nothing }
            runResponse <- restore
              ( P.sendRequestIO conn.rawConnection conn.timeout_milliseconds runRequest
                >> P.sendRequestIO conn.rawConnection conn.timeout_milliseconds (RPull pull)
                >> P.receiveResponseIO conn.rawConnection conn.timeout_milliseconds
              ) `onException` P.setState conn Defunct
            runResp <- parseRunResponse restore conn isExplicit runResponse
            gv <- newGrowVec
            pullResp <- pullRecordsMasked restore conn isExplicit (successQid runResp) gv
            t1 <- getMonotonicTimeNSec
            pure (runResp, pullResp, t1 - t0)
  case conn.queryErrorLogger of
    Nothing -> runWire
    Just _  -> do
      res <- P.trySync runWire
      case res of
        Right ok -> pure ok
        Left err -> do
          t1 <- getMonotonicTimeNSec
          fireErrorLogger conn cypher params err (t1 - t0)
          throwIO err

-- | Pull all records from an in-progress pipelined query while masked.
pullRecordsMasked
  :: HasCallStack
  => (forall x. IO x -> IO x)
  -> Connection
  -> Bool
  -> Maybe Int64
  -> GrowVec Record
  -> IO SuccessPull
pullRecordsMasked restore conn isExplicit mQid gv =
  recvNext >>= go
  where
    recvNext = restore (P.receiveResponseIO conn.rawConnection conn.timeout_milliseconds)
                 `onException` P.setState conn Defunct
    sendAndRecv =
      let pull = Pull { n = conn.fetchSize, qid = mQid }
      in restore (P.sendRequestIO conn.rawConnection conn.timeout_milliseconds (RPull pull)
                  >> P.receiveResponseIO conn.rawConnection conn.timeout_milliseconds)
           `onException` P.setState conn Defunct

    go response = case response of
      RSuccess meta ->
        if hasMoreMeta meta
          then sendAndRecv >>= go
          else do
            recs <- freezeGrowVec gv
            P.setState conn $ if isExplicit then TXready else Ready
            case makeSuccessPull recs meta of
              Left err -> throwIO $ WrongMessageFormat err
              Right v  -> pure v
      RIgnored -> handleFailedOrIgnored restore conn isExplicit ResponseErrorIgnored
      RFailure Failure{code, message} ->
        handleFailedOrIgnored restore conn isExplicit (ResponseErrorFailure code message)
      RRecord record -> pushGrowVec gv record >> recvNext >>= go

emitQueryLog
  :: Connection
  -> T.Text
  -> H.HashMap T.Text Ps
  -> SuccessRun
  -> Int
  -> QueryMeta
  -> Word64
  -> IO ()
emitQueryLog Connection{queryLogger} cypher params runResp rowCount infos clientNs =
  forM_ queryLogger $ \logger ->
    logger QueryLog
      { qlCypher      = cypher
      , qlParameters  = params
      , qlRowCount    = rowCount
      , qlServerFirst = successTFirst runResp
      , qlServerLast  = t_last infos
      , qlClientTime  = fromIntegral clientNs / 1_000_000
      } infos

-- | Fire the query logger callback if configured.
fireLogger :: Connection -> T.Text -> H.HashMap T.Text Ps -> SuccessRun -> SuccessPull -> Word64 -> IO ()
fireLogger conn cypher params runResp SuccessPull{records, infos} =
  emitQueryLog conn cypher params runResp (V.length records) infos

-- | Fire the query error logger callback if configured. Synchronous exceptions
-- from the callback are swallowed (async exceptions still propagate).
fireErrorLogger :: Connection -> T.Text -> H.HashMap T.Text Ps -> SomeException -> Word64 -> IO ()
fireErrorLogger Connection{queryErrorLogger} = fireErrorLoggerTo queryErrorLogger

-- | Fire the query logger and notification handler for a streaming query.
fireStreamLogger
  :: Connection
  -> T.Text
  -> H.HashMap T.Text Ps
  -> SuccessRun
  -> Int
  -> QueryMeta
  -> Word64
  -> IO ()
fireStreamLogger conn cypher params runResp rowCount infos clientNs = do
  emitQueryLog conn cypher params runResp rowCount infos clientNs
  fireNotificationsMeta conn infos

-- | Fire the notification handler for each parsed notification, if configured.
fireNotifications :: Connection -> SuccessPull -> IO ()
fireNotifications conn SuccessPull{infos} = fireNotificationsMeta conn infos

fireNotificationsMeta :: Connection -> QueryMeta -> IO ()
fireNotificationsMeta Connection{notificationHandler} QueryMeta{parsedNotifications} =
  forM_ notificationHandler $ \handler -> V.mapM_ handler parsedNotifications


-- | Run an action inside an explicit transaction opened with the given
-- 'AccessMode'. Automatically commits on success and attempts a rollback
-- on failure.
withTxMode :: HasCallStack => AccessMode -> Connection -> (Connection -> IO a) -> IO a
withTxMode mode conn action =
  mask $ \restore -> do
    P.beginTx conn (Begin V.empty Nothing H.empty mode Nothing Nothing)
    result <- restore (action conn) `onException` P.tryRollback conn
    _ <- P.commitTx conn `onException` P.tryRollback conn
    pure result
