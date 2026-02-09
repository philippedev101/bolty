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
  liftE $ requireState pipe [Ready] "RUN"
  let f :: RunAutoCommitTransaction -> RunAutoCommitTransaction
      f x = x {query = cypher, parameters = params}
  let request = f defaultRunAutoCommitTransaction
  liftE $ flush pipe $ RRunAutoCommitTransaction request
  response <- fetch pipe
  case response of
    (RSuccess map) -> do
      liftE $ setState pipe Streaming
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
requestResponsePull = f V.empty
  where f :: MonadIO m => V.Vector Record -> BoltActionT m SuccessPull
        f records = do
          pipe <- ask
          liftE $ requireState pipe [Streaming, TXstreaming] "PULL"
          liftE $ flush pipe $ RPull defaultPull
          response <- fetch pipe
          case response of
            (RSuccess map) -> case H.lookup "has_more" map of
                                Nothing -> throwError $ WrongMessageFormat "Could not find \"has_more\" in Pull response"
                                Just hm -> case fromPs hm of
                                  Error err -> throwError $ WrongMessageFormat err
                                  Success has_more ->
                                    if has_more then
                                      f records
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
            (RRecord record)  -> f $ V.snoc records record
