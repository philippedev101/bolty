{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

-- | Haskell driver for Neo4j over the BOLT protocol (4.4+).
--
-- This is the main entry point for using bolty. It re-exports everything
-- needed to connect, run queries, manage transactions, and decode results.
--
-- @
-- import qualified Database.Bolty as Bolt
-- import           Data.Default   (def)
--
-- main :: IO ()
-- main = do
--   cfg  <- Bolt.'validateConfig' def{ Bolt.'scheme' = Bolt.'Basic' \"neo4j\" \"password\" }
--   conn <- Bolt.'connect' cfg
--   rows <- Bolt.'queryAs' (Bolt.'field' \"n\" Bolt.'node') conn \"MATCH (n) RETURN n LIMIT 10\"
--   print rows
--   Bolt.'close' conn
-- @
module Database.Bolty
  ( -- * Configuration
    Config(..)
  , ValidatedConfig
  , validateConfig
  , Scheme(..)
  , Routing(..)
  , UserAgent(..)
  , Version(..)
    -- * Connection
  , Connection
  , connect
  , close
  , reset
  , ping
  , logon
  , logoff
  , connectionVersion
  , connectionAgent
  , connectionId
  , connectionTelemetryEnabled
  , connectionServerIdleTimeout
    -- * Telemetry
  , TelemetryApi(..)
  , sendTelemetry
    -- * Queries
    -- * Transactions
  , withTransaction
  , withRetryTransaction
  , withTransaction'
    -- * Retry configuration
  , RetryConfig(..)
  , defaultRetryConfig
    -- * Error helpers
  , isTransient
  , isRoutingError
    -- * Types
  , Bolt(..)
  , Record
  , Error(..)
    -- * Bolt value extractors
  , asNull, asBool, asInt, asFloat, asBytes, asText
  , asList, asDict, asNode, asRelationship, asPath
    -- * Query metadata
  , PullInfos(..)
    -- * Connection pooling
  , BoltPool
  , PoolConfig(..)
  , defaultPoolConfig
  , ValidationStrategy(..)
  , createPool
  , destroyPool
  , withConnection
    -- * Routing
  , AccessMode(..)
  , RoutingTable(..)
  , RoutingPool
  , RoutingPoolConfig(..)
  , defaultRoutingPoolConfig
  , createRoutingPool
  , destroyRoutingPool
  , withRoutingConnection
  , withRoutingTransaction
  , invalidateRoutingTable
  , getRoutingTable
    -- * Sessions
  , Session
  , SessionConfig(..)
  , defaultSessionConfig
  , BookmarkManager
  , createSession
  , createRoutingSession
  , readTransaction
  , writeTransaction
  , getLastBookmarks
    -- * Query logging
  , QueryLog(..)
    -- * Notifications
  , Notification(..)
  , Severity(..)
  , Position(..)
    -- * Query statistics
  , QueryStats(..)
    -- * Record decoding
  , DecodeError(..)
  , Decode(..)
  , RowDecoder(..)
  , Database.Bolty.Decode.bool
  , Database.Bolty.Decode.int
  , int64
  , Database.Bolty.Decode.float
  , Database.Bolty.Decode.text
  , Database.Bolty.Decode.bytes
  , nullable, list, dict
  , Database.Bolty.Decode.uuid
  , utcTime, day, timeOfDay
  , aesonValue
  , nodeProperty, nodePropertyOptional, Database.Bolty.Decode.nodeLabels, Database.Bolty.Decode.nodeProperties
  , psDecode
  , Database.Bolty.Decode.node
  , Database.Bolty.Decode.relationship
  , Database.Bolty.Decode.path
  , column, field
  , decodeRow, decodeRows
  , queryAs, queryPAs
  , queryDecode, queryPDecode
    -- * Result sets
  , ResultSet(..)
  , QueryResult(..)
  , queryResult
  , queryPResult
  , queryMeta
  , queryPMeta
  , decodeResultSet
  , groupByField
    -- * PackStream re-exports
  , Ps(..)
  ) where

import           Database.Bolty.Connection          (queryWithFieldsIO, queryPWithFieldsIO,
                                                    queryPMetaIO)
import           Database.Bolty.Logging            (QueryLog(..))
import           Database.Bolty.Notification      (Notification(..), Severity(..), Position(..))
import           Database.Bolty.Stats             (QueryStats(..))
import           Database.Bolty.Decode
import           Database.Bolty.Connection.Config   (validateConfig)
import qualified Database.Bolty.Connection.Pipe     as P
import           Database.Bolty.Connection.Pipe     (connectionVersion, connectionAgent,
                                                    connectionId, connectionTelemetryEnabled,
                                                    connectionServerIdleTimeout)
import           Database.Bolty.Connection.Type
import           Database.Bolty.Message.Request     (Begin(Begin), TelemetryApi(..))
import           Database.Bolty.Message.Response
import           Database.Bolty.Pool
import           Database.Bolty.Record
import           Database.Bolty.ResultSet
import           Database.Bolty.Routing (AccessMode(..), RoutingPool, RoutingPoolConfig(..),
                                        defaultRoutingPoolConfig, createRoutingPool,
                                        destroyRoutingPool, withRoutingConnection,
                                        withRoutingTransaction, invalidateRoutingTable,
                                        getRoutingTable)
import           Database.Bolty.Session (Session, SessionConfig(..), defaultSessionConfig,
                                        BookmarkManager, createSession, createRoutingSession,
                                        readTransaction, writeTransaction, getLastBookmarks)
import           Database.Bolty.Value.Type          (Bolt(..), asNull, asBool, asInt, asFloat
                                                    , asBytes, asText, asList, asDict
                                                    , asNode, asRelationship, asPath)
import           Database.Bolty.Connection.Version  (Version(..))

import           Control.Concurrent                  (threadDelay)
import           Control.Exception                  (SomeException, fromException, onException,
                                                     throwIO, try)
import           Control.Monad.Trans                (MonadIO(..))
import           Data.Text                          (Text)
import           GHC.Stack                          (HasCallStack)
import qualified Data.HashMap.Lazy                  as H
import qualified Data.Vector                        as V
import           Data.PackStream.Ps                 (Ps(..))


-- | Connect to a Neo4j server using a validated configuration.
connect :: (MonadIO m, HasCallStack) => ValidatedConfig -> m Connection
connect = P.connect


-- | Close a connection to a Neo4j server.
close :: (MonadIO m, HasCallStack) => Connection -> m ()
close = P.close


-- | Reset the connection state after an error.
reset :: (MonadIO m, HasCallStack) => Connection -> m ()
reset = P.reset


-- | Check if a connection is alive by sending RESET.
-- Returns True if healthy, False otherwise.
ping :: MonadIO m => Connection -> m Bool
ping = P.ping


-- | Send LOGON with credentials (Bolt 5.1+).
-- Transitions from Authentication to Ready state.
logon :: (MonadIO m, HasCallStack) => Connection -> Scheme -> m ()
logon = P.logon


-- | Send LOGOFF (Bolt 5.1+).
-- Transitions from Ready to Authentication state.
logoff :: (MonadIO m, HasCallStack) => Connection -> m ()
logoff = P.logoff


-- | Send a TELEMETRY message if the server supports it (Bolt 5.4+).
-- No-op if the server does not support telemetry.
sendTelemetry :: (MonadIO m, HasCallStack) => Connection -> TelemetryApi -> m ()
sendTelemetry = P.sendTelemetry


-- | Run a Cypher query and return a 'ResultSet' (field names + records).
-- Use 'decodeResultSet' or 'groupByField' for multi-pass decoding.
queryResult :: HasCallStack => Connection -> Text -> IO ResultSet
queryResult conn cypher = do
  (fs, rs) <- queryWithFieldsIO conn cypher
  pure $ ResultSet fs rs


-- | Run a parameterized Cypher query and return a 'ResultSet'.
queryPResult :: HasCallStack => Connection -> Text -> H.HashMap Text Ps -> IO ResultSet
queryPResult conn cypher params = do
  (fs, rs) <- queryPWithFieldsIO conn cypher params
  pure $ ResultSet fs rs


-- | Run a Cypher query and return a 'QueryResult' (field names, records, and metadata).
queryMeta :: HasCallStack => Connection -> Text -> IO QueryResult
queryMeta conn cypher = queryPMeta conn cypher H.empty


-- | Run a parameterized Cypher query and return a 'QueryResult'.
queryPMeta :: HasCallStack => Connection -> Text -> H.HashMap Text Ps -> IO QueryResult
queryPMeta conn cypher params = do
  (fs, rs, pi) <- queryPMetaIO conn cypher params
  pure $ QueryResult (ResultSet fs rs) pi


-- | Run an action inside an explicit transaction. Automatically commits on success
-- and rolls back on failure.
withTransaction :: HasCallStack => Connection -> (Connection -> IO a) -> IO a
withTransaction conn action = do
  P.beginTx conn defaultBegin
  result <- action conn `onException` P.tryRollback conn
  _ <- P.commitTx conn
  pure result
  where
    defaultBegin = Begin V.empty Nothing H.empty 'w' Nothing Nothing


-- | Run a transaction with automatic retry on transient failures.
-- Uses exponential backoff between retries.
withRetryTransaction :: HasCallStack
                     => RetryConfig -> Connection -> (Connection -> IO a) -> IO a
withRetryTransaction RetryConfig{maxRetries, initialDelay, maxDelay} conn action =
    go maxRetries initialDelay
  where
    go 0 _     = withTransaction conn action
    go n delay = do
      result <- try $ withTransaction conn action
      case result of
        Right x -> pure x
        Left (e :: SomeException) -> case fromException e :: Maybe Error of
          Just err | isTransient err -> do
            threadDelay delay
            go (n - 1) (min maxDelay (delay * 2))
          _ -> throwIO e


-- | Convenience: acquire a pooled connection, run a retrying transaction, and release.
withTransaction' :: HasCallStack => BoltPool -> (Connection -> IO a) -> IO a
withTransaction' pool@BoltPool{bpRetryConfig} action =
  withConnection pool $ \conn ->
    withRetryTransaction bpRetryConfig conn action


-- | Run a Cypher query and decode each record using a 'RowDecoder'.
-- Throws 'DecodeError' on decode failure.
queryAs :: HasCallStack => RowDecoder a -> Connection -> Text -> IO (V.Vector a)
queryAs decoder conn cypher = do
  (cols, recs) <- queryWithFieldsIO conn cypher
  case decodeRows decoder cols recs of
    Right v  -> pure v
    Left err -> throwIO err


-- | Run a parameterized Cypher query and decode each record using a 'RowDecoder'.
-- Throws 'DecodeError' on decode failure.
queryPAs :: HasCallStack => RowDecoder a -> Connection -> Text -> H.HashMap Text Ps -> IO (V.Vector a)
queryPAs decoder conn cypher params = do
  (cols, recs) <- queryPWithFieldsIO conn cypher params
  case decodeRows decoder cols recs of
    Right v  -> pure v
    Left err -> throwIO err


-- | Run a Cypher query and decode, returning 'Either' for local error handling.
queryDecode :: HasCallStack => RowDecoder a -> Connection -> Text -> IO (Either DecodeError (V.Vector a))
queryDecode decoder conn cypher = do
  (cols, recs) <- queryWithFieldsIO conn cypher
  pure $ decodeRows decoder cols recs


-- | Run a parameterized Cypher query and decode, returning 'Either' for local error handling.
queryPDecode :: HasCallStack => RowDecoder a -> Connection -> Text -> H.HashMap Text Ps -> IO (Either DecodeError (V.Vector a))
queryPDecode decoder conn cypher params = do
  (cols, recs) <- queryPWithFieldsIO conn cypher params
  pure $ decodeRows decoder cols recs
