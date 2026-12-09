-- | Internal module. Not part of the public API.
module Database.Bolty.Connection
  ( queryIO
  , queryPIO
  , queryIO'
  , queryPIO'
  , queryWithFieldsIO
  , queryPWithFieldsIO
  , queryPMetaIO
  , requestResponseRunIO
  , requestResponsePullIO
  , requestRunStreamIO
  , requestRunStreamWithModeIO
  , requestPullBatchIO
  , requestDiscardIO
  , fireStreamLogger
  , withTxMode
  ) where

import Prelude

import           Database.Bolty.AccessMode        (AccessMode(..))
import qualified Database.Bolty.Connection.Pipe as P
import           Database.Bolty.Connection.Type
import           Database.Bolty.Logging
import           Database.Bolty.Record

import           Control.Exception             (SomeException, bracket_, onException, throwIO, try)
import           Data.Int                      (Int64)
import           Data.IORef                    (IORef, newIORef, readIORef, writeIORef)
import           Data.Kind                     (Type)
import           Data.Text                     (Text)
import           Data.Word                     (Word64)
import           Debug.Trace                   (traceEventIO)
import           GHC.Clock                     (getMonotonicTimeNSec)
import           GHC.Stack                     (HasCallStack)

import           Database.Bolty.Message.Response
import           Database.Bolty.Message.Request
import qualified Data.HashMap.Lazy as H
import qualified Data.Text as T
import qualified Data.Vector as V
import qualified Data.Vector.Mutable as MV
import           Data.PackStream.Ps (Ps, fromPs)
import           Data.PackStream.Result (Result(..))


-- ---------------------------------------------------------------------------
-- Growable vector (O(n) amortized appends via mutable IOVector + doubling)
-- ---------------------------------------------------------------------------

type GrowVec :: Type -> Type
type role GrowVec representational
data GrowVec a = GrowVec
  { gvBuf  :: !(IORef (MV.IOVector a))
  , gvLen  :: !(IORef Int)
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

-- | Send RUN and receive the run response.
requestResponseRunIO :: HasCallStack => Connection -> Text -> H.HashMap Text Ps -> IO SuccessRun
requestResponseRunIO conn cypher params = do
  st <- P.getState conn
  P.requireStateIO conn [Ready, TXready] "RUN"
  let request = case st of
        TXready -> RRunExplicitTransaction $ RunExplicitTransaction cypher params defaultRunExtra
        _       -> RRunAutoCommitTransaction $ mkRunAutoCommit cypher params
  P.flushIO conn request
  response <- P.fetchIO conn
  case response of
    RSuccess meta -> do
      P.setState conn $ case st of
        TXready -> TXstreaming
        _       -> Streaming
      case makeResponseRunAutoCommitTransaction meta of
        Left err -> throwIO $ WrongMessageFormat err
        Right v  -> pure v
    RIgnored -> do
      P.safeReset conn
      throwIO ResponseErrorIgnored
    RFailure Failure{code, message} -> do
      P.setState conn Failed
      -- Auto-commit queries recover to Ready immediately; explicit transactions
      -- stay in Failed so subsequent queries in the same failed transaction
      -- cannot silently auto-commit (tryRollback resets on unwind).
      case st of
        TXready -> pure ()
        _       -> P.safeReset conn
      throwIO $ ResponseErrorFailure code message
    RRecord _ -> do
      P.safeReset conn
      throwIO ResponseErrorRecords

-- | Pull all records from an in-progress query.
requestResponsePullIO :: HasCallStack => Connection -> IO SuccessPull
requestResponsePullIO conn = do
  P.requireStateIO conn [Streaming, TXstreaming] "PULL"
  let pull = Pull { n = conn.fetchSize, qid = Nothing }
  P.flushIO conn $ RPull pull
  gv <- newGrowVec
  go gv
  where
    go gv = do
      response <- P.fetchIO conn
      case response of
        RSuccess meta -> do
          let has_more = case H.lookup "has_more" meta of
                           Just hm -> case fromPs hm of
                             Success True -> True
                             _            -> False
                           Nothing -> False
          if has_more then do
            let pull = Pull { n = conn.fetchSize, qid = Nothing }
            P.flushIO conn $ RPull pull
            go gv
          else do
            recs <- freezeGrowVec gv
            st <- P.getState conn
            P.setState conn $ case st of
              TXstreaming -> TXready
              _           -> Ready
            case makeSuccessPull recs meta of
              Left err -> throwIO $ WrongMessageFormat err
              Right v  -> pure v
        RIgnored -> do
          P.safeReset conn
          throwIO ResponseErrorIgnored
        RFailure Failure{code, message} -> do
          st <- P.getState conn
          P.setState conn Failed
          case st of
            TXstreaming -> pure ()
            _           -> P.safeReset conn
          throwIO $ ResponseErrorFailure code message
        RRecord record -> do
          pushGrowVec gv record
          go gv

-- | Send RUN for a streaming query and receive the RUN response (defaulting to
-- 'WriteAccess' for auto-commit queries).
requestRunStreamIO :: HasCallStack => Connection -> Text -> H.HashMap Text Ps -> IO (SuccessRun, Bool)
requestRunStreamIO conn = requestRunStreamWithModeIO conn WriteAccess

-- | Send RUN for a streaming query with an explicit 'AccessMode' (used for
-- auto-commit queries; inside an explicit transaction, the transaction's own
-- @BEGIN@ mode applies).
--
-- Unlike 'requestResponseRunIO', inside an explicit transaction (@TXready@)
-- the connection stays in @TXready@ once RUN completes because the wire is
-- idle and Bolt 4+ allows interleaving statements via @qid@. For auto-commit
-- queries (@Ready@), the connection transitions to @Streaming@.
-- Returns @(runResponse, isExplicitTransaction)@.
requestRunStreamWithModeIO
  :: HasCallStack
  => Connection -> AccessMode -> Text -> H.HashMap Text Ps -> IO (SuccessRun, Bool)
requestRunStreamWithModeIO conn accessMode cypher params = do
  st <- P.getState conn
  P.requireStateIO conn [Ready, TXready] "RUN"
  let isExplicit = st == TXready
      request = if isExplicit
        then RRunExplicitTransaction $ RunExplicitTransaction cypher params defaultRunExtra
        else RRunAutoCommitTransaction $ mkRunAutoCommitWithMode accessMode cypher params
  P.flushIO conn request
  response <- P.fetchIO conn
  case response of
    RSuccess meta -> do
      P.setState conn $ if isExplicit then TXready else Streaming
      case makeResponseRunAutoCommitTransaction meta of
        Left err -> throwIO $ WrongMessageFormat err
        Right v  -> pure (v, isExplicit)
    RIgnored -> do
      P.safeReset conn
      throwIO ResponseErrorIgnored
    RFailure Failure{code, message} -> do
      P.setState conn Failed
      if isExplicit
        then pure ()
        else P.safeReset conn
      throwIO $ ResponseErrorFailure code message
    RRecord _ -> do
      P.safeReset conn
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
  if batchSize == 0 || batchSize < -1
    then throwIO $ WrongMessageFormat "PULL fetchSize must be > 0 or -1"
    else pure ()
  if isExplicit
    then do
      P.requireStateIO conn [TXready] "PULL"
      P.setState conn TXstreaming
    else P.requireStateIO conn [Streaming] "PULL"
  P.flushIO conn $ RPull Pull { n = batchSize, qid = mQid }
  gv <- newGrowVec
  go gv
  where
    go gv = do
      response <- P.fetchIO conn
      case response of
        RRecord record -> do
          pushGrowVec gv record
          go gv
        RSuccess meta -> do
          let hasMore = case H.lookup "has_more" meta of
                          Just hm -> case fromPs hm of
                            Success True -> True
                            _            -> False
                          Nothing -> False
          recs <- freezeGrowVec gv
          if isExplicit
            then P.setState conn TXready
            else if hasMore
              then pure ()
              else P.setState conn Ready
          if hasMore
            then pure (recs, True, Nothing)
            else case makeSuccessPull V.empty meta of
              Left err                 -> throwIO $ WrongMessageFormat err
              Right SuccessPull{infos} -> pure (recs, False, Just infos)
        RIgnored -> do
          P.safeReset conn
          throwIO ResponseErrorIgnored
        RFailure Failure{code, message} -> do
          P.setState conn Failed
          if isExplicit
            then pure ()
            else P.safeReset conn
          throwIO $ ResponseErrorFailure code message

-- | Discard all remaining records for an open stream cursor via Bolt @DISCARD@.
-- Requires a clean wire boundary: @TXready@ for explicit transactions (since
-- 'requestPullBatchIO' always returns to @TXready@ once a batch finishes) or
-- @Streaming@ for auto-commit queries.
-- Returns the final 'QueryMeta' and leaves the connection in @Ready@
-- (auto-commit) or @TXready@ (explicit transaction).
requestDiscardIO :: HasCallStack => Connection -> Maybe Int64 -> Bool -> IO QueryMeta
requestDiscardIO conn mQid isExplicit = do
  if isExplicit
    then P.requireStateIO conn [TXready] "DISCARD"
    else P.requireStateIO conn [Streaming] "DISCARD"
  go
  where
    go = do
      P.flushIO conn $ RDiscard Discard { n = -1, qid = mQid }
      response <- P.fetchIO conn
      case response of
        RSuccess meta -> do
          let hasMore = case H.lookup "has_more" meta of
                          Just hm -> case fromPs hm of
                            Success True -> True
                            _            -> False
                          Nothing -> False
          if hasMore
            then go
            else do
              P.setState conn $ if isExplicit then TXready else Ready
              case makeSuccessPull V.empty meta of
                Left err                 -> throwIO $ WrongMessageFormat err
                Right SuccessPull{infos} -> pure infos
        RIgnored -> do
          P.safeReset conn
          throwIO ResponseErrorIgnored
        RFailure Failure{code, message} -> do
          P.setState conn Failed
          if isExplicit
            then pure ()
            else P.safeReset conn
          throwIO $ ResponseErrorFailure code message
        RRecord _ -> do
          P.safeReset conn
          throwIO ResponseErrorRecords

-- | Run a parameterized query, returning column names alongside records.
queryPWithFieldsIO :: HasCallStack => Connection -> T.Text -> H.HashMap T.Text Ps -> IO (V.Vector T.Text, V.Vector Record)
queryPWithFieldsIO conn cypher params = do
  (runResp, pullResp, clientNs) <- timedQuery conn cypher params
  fireLogger conn cypher params runResp pullResp clientNs
  fireNotifications conn pullResp
  pure (successFields runResp, records pullResp)

-- | Run a query, returning column names alongside records.
queryWithFieldsIO :: HasCallStack => Connection -> T.Text -> IO (V.Vector T.Text, V.Vector Record)
queryWithFieldsIO conn cypher = queryPWithFieldsIO conn cypher H.empty


-- | Run a parameterized query, returning field names, records, and metadata.
queryPMetaIO :: HasCallStack => Connection -> T.Text -> H.HashMap T.Text Ps -> IO (V.Vector T.Text, V.Vector Record, QueryMeta)
queryPMetaIO conn cypher params = do
  (runResp, pullResp, clientNs) <- timedQuery conn cypher params
  fireLogger conn cypher params runResp pullResp clientNs
  fireNotifications conn pullResp
  pure (successFields runResp, records pullResp, infos pullResp)


-- ---------------------------------------------------------------------------
-- Internal: timing + logging
-- ---------------------------------------------------------------------------

-- | Run a query with monotonic clock timing, returning the responses and elapsed nanoseconds.
-- Uses Bolt pipelining: sends RUN + PULL before reading either response,
-- saving one network round-trip compared to the sequential approach.
timedQuery :: HasCallStack => Connection -> T.Text -> H.HashMap T.Text Ps -> IO (SuccessRun, SuccessPull, Word64)
timedQuery conn cypher params =
  bracket_ (traceEventIO "START boltWireIO") (traceEventIO "STOP boltWireIO") $ do
    t0 <- getMonotonicTimeNSec

    -- Build RUN request
    st <- P.getState conn
    P.requireStateIO conn [Ready, TXready] "RUN"
    let runRequest = case st of
          TXready -> RRunExplicitTransaction $ RunExplicitTransaction cypher params defaultRunExtra
          _       -> RRunAutoCommitTransaction $ mkRunAutoCommit cypher params

    -- Pipeline: send RUN + PULL before receiving either response
    let pull = Pull { n = conn.fetchSize, qid = Nothing }
    P.flushIO conn runRequest
    P.flushIO conn (RPull pull)

    -- Receive RUN response
    runResponse <- P.fetchIO conn `onException` P.setState conn Defunct
    runResp <- case runResponse of
      RSuccess meta -> do
        P.setState conn $ case st of
          TXready -> TXstreaming
          _       -> Streaming
        case makeResponseRunAutoCommitTransaction meta of
          Left err -> do
            -- Server accepted RUN and is now streaming PULL responses; mark
            -- Defunct rather than leaving unread records on the wire.
            P.setState conn Defunct
            throwIO $ WrongMessageFormat err
          Right v -> pure v
      RFailure Failure{code, message} -> do
        P.setState conn Failed
        -- RUN failed: consume the IGNORED response for the pipelined PULL.
        -- For auto-commit queries, RESET back to Ready immediately. For explicit
        -- transactions, stay in Failed so subsequent queries inside the same
        -- transaction block cannot silently auto-commit if the caller catches
        -- this exception (withTxMode's tryRollback resets to Ready on unwind).
        cleanupRes <- try @SomeException $ do
          _ <- P.fetchIO conn
          case st of
            TXready -> pure ()
            _       -> P.reset conn
        case cleanupRes of
          Right () -> pure ()
          Left _   -> P.setState conn Defunct
        throwIO $ ResponseErrorFailure code message
      RIgnored -> do
        cleanupRes <- try @SomeException $ do
          _ <- P.fetchIO conn
          P.reset conn
        case cleanupRes of
          Right () -> pure ()
          Left _   -> P.setState conn Defunct
        throwIO ResponseErrorIgnored
      RRecord _ -> do
        P.setState conn Defunct
        throwIO ResponseErrorRecords

    -- Receive PULL responses
    gv <- newGrowVec
    pullResp <- pullRecords conn (successQid runResp) gv
    t1 <- getMonotonicTimeNSec
    pure (runResp, pullResp, t1 - t0)

-- | Pull all records from an in-progress pipelined query.
-- The initial PULL has already been sent; this receives responses and handles has_more pagination.
pullRecords :: HasCallStack => Connection -> Maybe Int64 -> GrowVec Record -> IO SuccessPull
pullRecords conn mQid gv = do
  response <- P.fetchIO conn
  case response of
    RSuccess meta -> do
      let has_more = case H.lookup "has_more" meta of
                       Just hm -> case fromPs hm of
                         Success True -> True
                         _            -> False
                       Nothing -> False
      if has_more then do
        let pull = Pull { n = conn.fetchSize, qid = mQid }
        P.flushIO conn $ RPull pull
        pullRecords conn mQid gv
      else do
        recs <- freezeGrowVec gv
        st <- P.getState conn
        P.setState conn $ case st of
          TXstreaming -> TXready
          _           -> Ready
        case makeSuccessPull recs meta of
          Left err -> throwIO $ WrongMessageFormat err
          Right v  -> pure v
    RIgnored -> do
      P.safeReset conn
      throwIO ResponseErrorIgnored
    RFailure Failure{code, message} -> do
      st <- P.getState conn
      P.setState conn Failed
      case st of
        TXstreaming -> pure ()
        _           -> P.safeReset conn
      throwIO $ ResponseErrorFailure code message
    RRecord record -> do
      pushGrowVec gv record
      pullRecords conn mQid gv

-- | Fire the query logger callback if configured.
fireLogger :: Connection -> T.Text -> H.HashMap T.Text Ps -> SuccessRun -> SuccessPull -> Word64 -> IO ()
fireLogger Connection{queryLogger} cypher params runResp SuccessPull{records, infos} clientNs =
  case queryLogger of
    Nothing -> pure ()
    Just logger -> logger QueryLog
      { qlCypher      = cypher
      , qlParameters  = params
      , qlRowCount    = V.length records
      , qlServerFirst = successTFirst runResp
      , qlServerLast  = t_last infos
      , qlClientTime  = fromIntegral clientNs / 1_000_000
      } infos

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
fireStreamLogger conn@Connection{queryLogger} cypher params runResp rowCount infos clientNs = do
  case queryLogger of
    Nothing -> pure ()
    Just logger -> logger QueryLog
      { qlCypher      = cypher
      , qlParameters  = params
      , qlRowCount    = rowCount
      , qlServerFirst = successTFirst runResp
      , qlServerLast  = t_last infos
      , qlClientTime  = fromIntegral clientNs / 1_000_000
      } infos
  fireNotificationsMeta conn infos

-- | Fire the notification handler for each parsed notification, if configured.
fireNotifications :: Connection -> SuccessPull -> IO ()
fireNotifications conn SuccessPull{infos} = fireNotificationsMeta conn infos

fireNotificationsMeta :: Connection -> QueryMeta -> IO ()
fireNotificationsMeta Connection{notificationHandler} QueryMeta{parsedNotifications} =
  case notificationHandler of
    Nothing      -> pure ()
    Just handler -> V.mapM_ handler parsedNotifications


-- | Run an action inside an explicit transaction opened with the given
-- 'AccessMode'. Automatically commits on success and attempts a rollback
-- on failure.
--
-- The mode controls cluster routing: 'ReadAccess' routes to a follower
-- and engages the server's read-only enforcement; 'WriteAccess' routes
-- to the leader. Higher-level helpers in "Database.Bolty"
-- ('Database.Bolty.withTransaction' / 'Database.Bolty.withReadTransaction')
-- are thin wrappers over this primitive.
withTxMode :: HasCallStack => AccessMode -> Connection -> (Connection -> IO a) -> IO a
withTxMode mode conn action = do
  P.beginTx conn (Begin V.empty Nothing H.empty mode Nothing Nothing)
  result <- action conn `onException` P.tryRollback conn
  _ <- P.commitTx conn `onException` P.tryRollback conn
  pure result
