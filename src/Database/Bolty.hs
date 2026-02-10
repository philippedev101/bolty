{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}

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
  , Pipe
  , connect
  , close
  , reset
  , ping
  , logon
  , logoff
    -- * Telemetry
  , TelemetryApi(..)
  , sendTelemetry
    -- * Running actions
  , BoltActionT
  , run
  , runE
    -- * Queries
  , query
  , queryP
  , query'
  , queryP'
    -- * Transactions
  , begin
  , commit
  , rollback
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
  , lookupField
  , Error(..)
    -- * Bolt value extractors
  , asNull, asBool, asInt, asFloat, asBytes, asText
  , asList, asDict, asNode, asRelationship, asPath
    -- * Response types
  , SuccessPull(..)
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
    -- * PackStream re-exports
  , Ps(..)
  ) where

import           Database.Bolty.Connection          (querySL)
import           Database.Bolty.Connection.Config   (validateConfig)
import qualified Database.Bolty.Connection.Pipe     as P
import           Database.Bolty.Connection.Type
import           Database.Bolty.Message.Request     (Request(..)
                                                   , Begin(Begin)
                                                   , TelemetryApi(..))
import           Database.Bolty.Message.Response
import           Database.Bolty.Pool
import           Database.Bolty.Record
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
import           Control.Exception                  (throwIO)
import           Control.Monad                      (when)
import           Control.Monad.Except               (MonadError(..), runExceptT)
import           Control.Monad.Reader               (MonadReader(..), runReaderT)
import           Control.Monad.Trans                (MonadIO(..))
import           Data.Text                          (Text)
import           GHC.Stack                          (HasCallStack)
import qualified Data.HashMap.Lazy                  as H
import qualified Data.Vector                        as V
import           Data.PackStream.Ps                 (Ps(..))


-- | Connect to a Neo4j server using a validated configuration.
connect :: (MonadIO m, HasCallStack) => ValidatedConfig -> m Pipe
connect = P.connect


-- | Close a connection to a Neo4j server.
close :: (MonadIO m, HasCallStack) => Pipe -> m ()
close = P.close


-- | Reset the connection state after an error.
reset :: (MonadIO m, HasCallStack) => Pipe -> m ()
reset = P.reset


-- | Check if a connection is alive by sending RESET.
-- Returns True if healthy, False otherwise.
ping :: MonadIO m => Pipe -> m Bool
ping = P.ping


-- | Send LOGON with credentials (Bolt 5.1+).
-- Transitions from Authentication to Ready state.
logon :: (MonadIO m, HasCallStack) => Pipe -> Scheme -> m ()
logon = P.logon


-- | Send LOGOFF (Bolt 5.1+).
-- Transitions from Ready to Authentication state.
logoff :: (MonadIO m, HasCallStack) => Pipe -> m ()
logoff = P.logoff


-- | Send a TELEMETRY message if the server supports it (Bolt 5.4+).
-- No-op if the server does not support telemetry.
sendTelemetry :: (MonadIO m, HasCallStack) => Pipe -> TelemetryApi -> m ()
sendTelemetry = P.sendTelemetry


-- | Run a 'BoltActionT' action, returning either an 'Error' or the result.
runE :: MonadIO m => HasCallStack => Pipe -> BoltActionT m a -> m (Either Error a)
runE pipe action = runExceptT (runReaderT (runBoltActionT action) pipe)


-- | Run a 'BoltActionT' action, throwing on error.
run :: MonadIO m => HasCallStack => Pipe -> BoltActionT m a -> m a
run pipe action = do
  result <- runE pipe action
  case result of
    Right x -> pure x
    Left e  -> liftIO $ throwIO e


-- | Run a Cypher query and return the result records.
query :: (MonadIO m, HasCallStack) => Text -> BoltActionT m (V.Vector Record)
query cypher = fmap records $ querySL cypher H.empty


-- | Run a Cypher query with parameters and return the result records.
queryP :: (MonadIO m, HasCallStack) => Text -> H.HashMap Text Ps -> BoltActionT m (V.Vector Record)
queryP cypher params = fmap records $ querySL cypher params


-- | Run a Cypher query and return the full response (records + metadata).
query' :: (MonadIO m, HasCallStack) => Text -> BoltActionT m SuccessPull
query' cypher = querySL cypher H.empty


-- | Run a Cypher query with parameters and return the full response (records + metadata).
queryP' :: (MonadIO m, HasCallStack) => Text -> H.HashMap Text Ps -> BoltActionT m SuccessPull
queryP' cypher params = querySL cypher params


-- | Begin an explicit transaction.
begin :: (MonadIO m, HasCallStack) => BoltActionT m ()
begin = do
  pipe <- ask
  liftE $ P.requireState pipe [Ready] "BEGIN"
  liftE $ P.flush pipe $ RBegin defaultBegin
  response <- P.fetch pipe
  case response of
    RSuccess _ -> liftE $ P.setState pipe TXready
    RFailure (Failure{code, message}) -> do
      liftE $ P.setState pipe Failed
      P.reset pipe
      throwError $ ResponseErrorFailure code message
    _ -> do
      P.reset pipe
      throwError $ WrongMessageFormat "Unexpected response to BEGIN"
  where
    defaultBegin = Begin V.empty Nothing H.empty 'w' Nothing Nothing


-- | Commit the current explicit transaction.
commit :: (MonadIO m, HasCallStack) => BoltActionT m ()
commit = do
  pipe <- ask
  liftE $ P.requireState pipe [TXready] "COMMIT"
  liftE $ P.flush pipe RCommit
  response <- P.fetch pipe
  case response of
    RSuccess _ -> liftE $ P.setState pipe Ready
    RFailure (Failure{code, message}) -> do
      liftE $ P.setState pipe Failed
      P.reset pipe
      throwError $ ResponseErrorFailure code message
    _ -> do
      P.reset pipe
      throwError $ WrongMessageFormat "Unexpected response to COMMIT"


-- | Rollback the current explicit transaction.
rollback :: (MonadIO m, HasCallStack) => BoltActionT m ()
rollback = do
  pipe <- ask
  liftE $ P.requireState pipe [TXready] "ROLLBACK"
  liftE $ P.flush pipe RRollback
  response <- P.fetch pipe
  case response of
    RSuccess _ -> liftE $ P.setState pipe Ready
    RFailure (Failure{code, message}) -> do
      liftE $ P.setState pipe Failed
      P.reset pipe
      throwError $ ResponseErrorFailure code message
    _ -> do
      P.reset pipe
      throwError $ WrongMessageFormat "Unexpected response to ROLLBACK"


-- | Run an action inside an explicit transaction. Automatically commits on success
-- and rolls back on failure.
withTransaction :: (MonadIO m, HasCallStack) => BoltActionT m a -> BoltActionT m a
withTransaction action = do
  begin
  result <- action `catchError` \e -> do
    -- If still in a transaction state, try to rollback gracefully
    pipe <- ask
    st <- liftE $ P.getState pipe
    when (st == TXready || st == TXstreaming) $
      catchError rollback (\_ -> pure ())
    throwError e
  commit
  pure result


-- | Run a transaction with automatic retry on transient failures.
-- Uses exponential backoff between retries.
withRetryTransaction :: (MonadIO m, HasCallStack)
                     => RetryConfig -> BoltActionT m a -> BoltActionT m a
withRetryTransaction RetryConfig{maxRetries, initialDelay, maxDelay} action =
    go maxRetries initialDelay
  where
    go 0 _     = withTransaction action
    go n delay = withTransaction action `catchError` \e ->
      if isTransient e then do
        liftIO $ threadDelay delay
        go (n - 1) (min maxDelay (delay * 2))
      else throwError e


-- | Convenience: acquire a pooled connection, run a retrying transaction, and release.
withTransaction' :: HasCallStack => BoltPool -> BoltActionT IO a -> IO a
withTransaction' pool@BoltPool{bpRetryConfig} action =
  withConnection pool $ \pipe ->
    run pipe $ withRetryTransaction bpRetryConfig action
