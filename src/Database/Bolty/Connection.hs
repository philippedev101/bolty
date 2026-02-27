{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}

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
  ) where

import Prelude

import qualified Database.Bolty.Connection.Pipe as P
import           Database.Bolty.Connection.Type
import           Database.Bolty.Logging
import           Database.Bolty.Record

import           Control.Exception             (throwIO)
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
import           Data.PackStream.Ps (Ps, fromPs)
import           Data.PackStream.Result (Result(..))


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
        _       -> RRunAutoCommitTransaction $ (defaultRunAutoCommitTransaction {query = cypher, parameters = params} :: RunAutoCommitTransaction)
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
      P.reset conn
      throwIO ResponseErrorIgnored
    RFailure Failure{code, message} -> do
      P.setState conn Failed
      P.reset conn
      throwIO $ ResponseErrorFailure code message
    RRecord _ -> do
      P.reset conn
      throwIO ResponseErrorRecords

-- | Pull all records from an in-progress query.
requestResponsePullIO :: HasCallStack => Connection -> IO SuccessPull
requestResponsePullIO conn = do
  P.requireStateIO conn [Streaming, TXstreaming] "PULL"
  P.flushIO conn $ RPull defaultPull
  go V.empty
  where
    go records = do
      response <- P.fetchIO conn
      case response of
        RSuccess meta -> do
          let has_more = case H.lookup "has_more" meta of
                           Just hm -> case fromPs hm of
                             Success True -> True
                             _            -> False
                           Nothing -> False
          if has_more then do
            P.flushIO conn $ RPull defaultPull
            go records
          else do
            st <- P.getState conn
            P.setState conn $ case st of
              TXstreaming -> TXready
              _           -> Ready
            case makeSuccessPull records meta of
              Left err -> throwIO $ WrongMessageFormat err
              Right v  -> pure v
        RIgnored -> do
          P.reset conn
          throwIO ResponseErrorIgnored
        RFailure Failure{code, message} -> do
          P.setState conn Failed
          P.reset conn
          throwIO $ ResponseErrorFailure code message
        RRecord record -> go $ V.snoc records record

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
timedQuery :: HasCallStack => Connection -> T.Text -> H.HashMap T.Text Ps -> IO (SuccessRun, SuccessPull, Word64)
timedQuery conn cypher params = do
  traceEventIO "START boltWireIO"
  t0 <- getMonotonicTimeNSec
  runResp <- requestResponseRunIO conn cypher params
  pullResp <- requestResponsePullIO conn
  t1 <- getMonotonicTimeNSec
  traceEventIO "STOP boltWireIO"
  pure (runResp, pullResp, t1 - t0)

-- | Fire the query logger callback if configured.
fireLogger :: Connection -> T.Text -> H.HashMap T.Text Ps -> SuccessRun -> SuccessPull -> Word64 -> IO ()
fireLogger Connection{queryLogger} cypher params runResp SuccessPull{records, infos = QueryMeta{t_last}} clientNs =
  case queryLogger of
    Nothing -> pure ()
    Just logger -> logger QueryLog
      { qlCypher      = cypher
      , qlParameters  = params
      , qlRowCount    = V.length records
      , qlServerFirst = successTFirst runResp
      , qlServerLast  = t_last
      , qlClientTime  = fromIntegral clientNs / 1_000_000
      }

-- | Fire the notification handler for each parsed notification, if configured.
fireNotifications :: Connection -> SuccessPull -> IO ()
fireNotifications Connection{notificationHandler} SuccessPull{infos = QueryMeta{parsedNotifications}} =
  case notificationHandler of
    Nothing      -> pure ()
    Just handler -> V.mapM_ handler parsedNotifications
