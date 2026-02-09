{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE LambdaCase #-}

module Database.Bolty.Connection
  ( querySL
  , requestResponseRun
  , requestResponsePull
  ) where

import Prelude

import           Database.Bolty.Connection.Pipe
import           Database.Bolty.Connection.Type
import           Database.Bolty.Record

import           Control.Monad.Except          (MonadError(..))
import           Control.Monad.Reader          (MonadReader(..))
import           Control.Monad.Trans           (MonadIO)
import           Data.Text                     (Text)
import           GHC.Stack                     (HasCallStack)

import           Database.Bolty.Message.Response
import           Database.Bolty.Message.Request
import qualified Data.HashMap.Lazy as H
import qualified Data.Vector as V
import           Data.PackStream.Ps (Ps, fromPs)
import           Data.PackStream.Result (Result(..))


querySL :: MonadIO m => HasCallStack => Text -> H.HashMap Text Ps -> BoltActionT m SuccessPull
querySL cypher params = do
  run_response <- requestResponseRun cypher params
  requestResponsePull


requestResponseRun :: MonadIO m => HasCallStack => Text -> H.HashMap Text Ps -> BoltActionT m SuccessRun
requestResponseRun cypher params = do
  pipe <- ask
  st <- liftE $ getState pipe
  liftE $ requireState pipe [Ready, TXready] "RUN"
  let request = case st of
        TXready -> RRunExplicitTransaction $ RunExplicitTransaction cypher params defaultRunExtra
        _       -> RRunAutoCommitTransaction $ (defaultRunAutoCommitTransaction {query = cypher, parameters = params} :: RunAutoCommitTransaction)
  liftE $ flush pipe request
  response <- fetch pipe
  case response of
    (RSuccess map) -> do
      liftE $ setState pipe $ case st of
        TXready -> TXstreaming
        _       -> Streaming
      case makeResponseRunAutoCommitTransaction map of
        Left err -> throwError $ WrongMessageFormat err
        Right v  -> pure v
    RIgnored     -> do
      reset pipe
      throwError ResponseErrorIgnored
    RFailure (Failure{code, message}) -> do
      liftE $ setState pipe Failed
      reset pipe
      throwError $ ResponseErrorFailure code message
    (RRecord _)  -> do
      reset pipe
      throwError ResponseErrorRecords


requestResponsePull :: MonadIO m => HasCallStack => BoltActionT m SuccessPull
requestResponsePull = do
  pipe <- ask
  liftE $ requireState pipe [Streaming, TXstreaming] "PULL"
  liftE $ flush pipe $ RPull defaultPull
  collectRecords pipe V.empty
  where
    collectRecords :: MonadIO m => Pipe -> V.Vector Record -> BoltActionT m SuccessPull
    collectRecords pipe records = do
      response <- fetch pipe
      case response of
        (RSuccess map) -> do
          let has_more = case H.lookup "has_more" map of
                           Just hm -> case fromPs hm of
                             Success True -> True
                             _            -> False
                           Nothing -> False
          if has_more then do
            -- Send another PULL for the next batch
            liftE $ flush pipe $ RPull defaultPull
            collectRecords pipe records
          else do
            st <- liftE $ getState pipe
            liftE $ setState pipe $ case st of
              TXstreaming -> TXready
              _           -> Ready
            case makeSuccessPull records map of
              Left err -> throwError $ WrongMessageFormat err
              Right v  -> pure v
        RIgnored     -> do
          reset pipe
          throwError ResponseErrorIgnored
        RFailure (Failure{code, message}) -> do
          liftE $ setState pipe Failed
          reset pipe
          throwError $ ResponseErrorFailure code message
        (RRecord record)  -> collectRecords pipe $ V.snoc records record
