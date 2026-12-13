-- | Internal module. Not part of the public API.
module Database.Bolty.Connection
  ( queryIO
  , queryPIO
  , queryIO'
  , queryPIO'
  , queryPWithFieldsIO
  , queryPMetaIO
  , requestRunStreamWithModeIO
  , requestRunStreamWithModeDbIO
  , requestPullBatchIO
  , requestDiscardIO
  , fireStreamLogger
  , withErrorLogger
  , fireErrorLogger
  , fireErrorLoggerTo
  , withTxMode
  , withTxConfig
  , withTxOutcome
  ) where

import           Prelude

import           Control.Exception              (SomeException, bracket_, mask, onException,
                                                 throwIO)
import           Control.Monad                  (unless, void, when)
import           Data.Foldable                  (forM_)
import qualified Data.HashMap.Strict            as HM
import           Data.Int                       (Int64)
import           Data.IORef                     (IORef, newIORef, readIORef, writeIORef)
import           Data.Kind                      (Type)
import           Data.PackStream.Ps             (Ps, fromPs)
import           Data.Text                      (Text)
import qualified Data.Text                      as T
import qualified Data.Vector                    as V
import qualified Data.Vector.Mutable            as MV
import           Data.Word                      (Word64)
import           Debug.Trace                    (traceEventIO)
import           GHC.Clock                      (getMonotonicTimeNSec)
import           GHC.Stack                      (HasCallStack)

import           Database.Bolty.AccessMode      (AccessMode(..))
import qualified Database.Bolty.Connection.Pipe as P
import           Database.Bolty.Connection.Pipe (fireErrorLoggerTo, withErrorLogger)
import           Database.Bolty.Connection.Type
import           Database.Bolty.Logging
import           Database.Bolty.Internal.Wire
import           Database.Bolty.Record


-- ---------------------------------------------------------------------------
-- Growable vector (O(n) amortized appends via mutable IOVector + doubling)
-- ---------------------------------------------------------------------------

type GrowVec :: Type -> Type
type role GrowVec representational
data GrowVec a = GrowVec
  { gvBuf :: !(IORef (Maybe (MV.IOVector a)))
  , gvLen :: !(IORef Int)
  }

newGrowVec :: IO (GrowVec a)
newGrowVec = GrowVec <$> newIORef Nothing <*> newIORef 0

pushGrowVec :: GrowVec a -> a -> IO ()
pushGrowVec GrowVec{gvBuf, gvLen} x = do
  i <- readIORef gvLen
  mBuf <- readIORef gvBuf
  buf' <- case mBuf of
    Nothing -> do
      b <- MV.new 16
      writeIORef gvBuf (Just b)
      pure b
    Just buf
      | i >= MV.length buf -> do
          b <- MV.unsafeGrow buf (MV.length buf)
          writeIORef gvBuf (Just b)
          pure b
      | otherwise -> pure buf
  MV.write buf' i x
  writeIORef gvLen (i + 1)

freezeGrowVec :: GrowVec a -> IO (V.Vector a)
freezeGrowVec GrowVec{gvBuf, gvLen} = do
  n <- readIORef gvLen
  if n == 0
    then pure V.empty
    else do
      mBuf <- readIORef gvBuf
      case mBuf of
        Nothing  -> pure V.empty
        Just buf ->
          let cap   = MV.length buf
              slice = MV.take n buf
          in if cap - n > max 32 (cap `div` 4)
               then V.freeze slice
               else V.unsafeFreeze slice


-- | Run a query, return only records.
queryIO :: HasCallStack => Connection -> Text -> IO (V.Vector Record)
queryIO conn cypher = records <$> queryPIO' conn cypher HM.empty

-- | Run a parameterized query, return only records.
queryPIO :: HasCallStack => Connection -> Text -> HM.HashMap Text Ps -> IO (V.Vector Record)
queryPIO conn cypher params = records <$> queryPIO' conn cypher params

-- | Run a query, return full response.
queryIO' :: HasCallStack => Connection -> Text -> IO SuccessPull
queryIO' conn cypher = queryPIO' conn cypher HM.empty

-- | Run a parameterized query, return full response.
queryPIO' :: HasCallStack => Connection -> Text -> HM.HashMap Text Ps -> IO SuccessPull
queryPIO' conn cypher params = do
  (runResp, pullResp, clientNs) <- timedQuery conn cypher params
  fireLogger conn cypher params runResp pullResp clientNs
  fireNotifications conn pullResp
  pure pullResp


-- | Send @RUN@ for a streaming query with an explicit 'AccessMode' (used for
-- auto-commit queries; inside an explicit transaction, the transaction's own
-- @BEGIN@ mode applies).
requestRunStreamWithModeIO
  :: HasCallStack
  => Connection -> AccessMode -> Text -> HM.HashMap Text Ps -> IO (SuccessRun, Bool)
requestRunStreamWithModeIO conn accessMode =
  requestRunStreamWithModeDbIO conn accessMode Nothing

-- | Send @RUN@ for a streaming query with an explicit 'AccessMode' and
-- optional target database (used for auto-commit queries; inside an explicit
-- transaction, the transaction's own @BEGIN@ mode and database apply).
requestRunStreamWithModeDbIO
  :: HasCallStack
  => Connection -> AccessMode -> Maybe Text -> Text -> HM.HashMap Text Ps -> IO (SuccessRun, Bool)
requestRunStreamWithModeDbIO conn accessMode mDb cypher params =
  mask $ \restore -> do
    st <- P.getState conn
    P.requireStateIO conn [Ready, TXready] "RUN"
    let isExplicit = st == TXready
        request = if isExplicit
          then RRunExplicitTransaction $ RunExplicitTransaction cypher params defaultRunExtra
          else RRunAutoCommitTransaction $ mkRunAutoCommitWithModeDb accessMode mDb cypher params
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
queryPWithFieldsIO :: HasCallStack => Connection -> T.Text -> HM.HashMap T.Text Ps -> IO (V.Vector T.Text, V.Vector Record)
queryPWithFieldsIO conn cypher params = do
  (runResp, pullResp, clientNs) <- timedQuery conn cypher params
  fireLogger conn cypher params runResp pullResp clientNs
  fireNotifications conn pullResp
  pure (successFields runResp, records pullResp)

-- | Run a parameterized query, returning field names, records, and metadata.
queryPMetaIO :: HasCallStack => Connection -> T.Text -> HM.HashMap T.Text Ps -> IO (V.Vector T.Text, V.Vector Record, QueryMeta)
queryPMetaIO conn cypher params = do
  (runResp, pullResp, clientNs) <- timedQuery conn cypher params
  fireLogger conn cypher params runResp pullResp clientNs
  fireNotifications conn pullResp
  pure (successFields runResp, records pullResp, infos pullResp)


-- ---------------------------------------------------------------------------
-- Internal: pipelined RUN + PULL, timing & logging
-- ---------------------------------------------------------------------------

hasMoreMeta :: HM.HashMap T.Text Ps -> Bool
hasMoreMeta meta = case HM.lookup "has_more" meta of
  Just hm -> fromPs hm == Right True
  Nothing -> False

handleFailedOrIgnored
  :: (forall x. IO x -> IO x)
  -> Connection
  -> Bool
  -> Error
  -> IO a
handleFailedOrIgnored restore conn isExplicit err = do
  P.setState conn Failed
  unless isExplicit $ restore (P.safeReset conn)
  throwIO err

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

-- | Run a query with monotonic clock timing, using Bolt pipelining (@RUN@ + @PULL@).
timedQuery :: HasCallStack => Connection -> T.Text -> HM.HashMap T.Text Ps -> IO (SuccessRun, SuccessPull, Word64)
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
              ( P.sendRequestsIO conn.rawConnection conn.timeout_milliseconds [runRequest, RPull pull]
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
  -> HM.HashMap T.Text Ps
  -> SuccessRun
  -> Int
  -> QueryMeta
  -> Word64
  -> IO ()
emitQueryLog Connection{queryLogger} cypher params runResp rowCount infos clientNs =
  forM_ queryLogger $ \logger ->
    void $ P.trySync $ logger QueryLog
      { qlCypher      = cypher
      , qlParameters  = params
      , qlRowCount    = rowCount
      , qlServerFirst = successTFirst runResp
      , qlServerLast  = t_last infos
      , qlClientTime  = fromIntegral clientNs / 1_000_000
      } infos

fireLogger :: Connection -> T.Text -> HM.HashMap T.Text Ps -> SuccessRun -> SuccessPull -> Word64 -> IO ()
fireLogger conn cypher params runResp SuccessPull{records, infos} =
  emitQueryLog conn cypher params runResp (V.length records) infos

-- | Fire the connection's optional 'queryErrorLogger' callback for a failed query.
fireErrorLogger :: Connection -> T.Text -> HM.HashMap T.Text Ps -> SomeException -> Word64 -> IO ()
fireErrorLogger Connection{queryErrorLogger} = fireErrorLoggerTo queryErrorLogger

-- | Fire the connection's optional 'queryLogger' and 'notificationHandler'
-- callbacks after a streamed query finishes.
fireStreamLogger
  :: Connection
  -> T.Text
  -> HM.HashMap T.Text Ps
  -> SuccessRun
  -> Int
  -> QueryMeta
  -> Word64
  -> IO ()
fireStreamLogger conn cypher params runResp rowCount infos clientNs = do
  emitQueryLog conn cypher params runResp rowCount infos clientNs
  fireNotificationsMeta conn infos

fireNotifications :: Connection -> SuccessPull -> IO ()
fireNotifications conn SuccessPull{infos} = fireNotificationsMeta conn infos

fireNotificationsMeta :: Connection -> QueryMeta -> IO ()
fireNotificationsMeta Connection{notificationHandler} QueryMeta{parsedNotifications} =
  forM_ notificationHandler $ \handler ->
    V.mapM_ (\n -> void $ P.trySync (handler n)) parsedNotifications


-- | Run an action inside an explicit transaction configured by 'TxConfig'.
-- Commits on normal return and rolls back on exception.
withTxConfig :: HasCallStack => TxConfig -> Connection -> (Connection -> IO a) -> IO a
withTxConfig txCfg conn action =
  mask $ \restore -> do
    P.beginTx conn (txConfigToBegin txCfg)
    result <- restore (action conn) `onException` P.tryRollback conn
    _ <- P.commitTx conn `onException` P.tryRollback conn
    pure result

-- | Run an action inside an explicit transaction opened with the given
-- 'AccessMode'. Commits on success and attempts rollback on failure.
withTxMode :: HasCallStack => AccessMode -> Connection -> (Connection -> IO a) -> IO a
withTxMode mode = withTxConfig defaultTxConfig { txMode = mode }

-- | Run an action inside an explicit transaction configured by 'TxConfig',
-- letting the action return 'CommitTx' or 'RollbackTx'. Explicit server
-- rejections ('ResponseErrorFailure') and pre-send state errors
-- ('InvalidState') propagate as exceptions (preserving a healthy 'Ready'
-- connection); genuinely ambiguous wire\/timeout @COMMIT@ failures mark the
-- connection 'Defunct' and return 'TxCommitUnconfirmed'.
withTxOutcome
  :: HasCallStack
  => TxConfig
  -> Connection
  -> (Connection -> IO (a, TxDecision))
  -> IO (TxOutcome a)
withTxOutcome txCfg conn action =
  mask $ \restore -> do
    P.beginTx conn (txConfigToBegin txCfg)
    (val, decision) <- restore (action conn) `onException` P.tryRollback conn
    P.finishTxOutcome conn restore (\_ -> pure ()) val decision
