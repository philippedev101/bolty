{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE LambdaCase #-}



module Database.Bolty.Connection where
  -- ( BoltActionT
  -- , Error (..)
  -- , UnpackError (..)
  -- , at
  -- , run, runE
  -- , queryP, query
  -- , queryP', query'
  -- , queryP_, query_
  -- ) where

import Prelude

import           Database.Bolty.Connection.Pipe
-- import           Database.Bolty.Connection.Instances
import           Database.Bolty.Connection.Type
import           Database.Bolty.Value.Helpers
import           Database.Bolty.Value.Type
import           Database.Bolty.Record

import           Control.Exception             (throwIO)
import           Control.Monad                 (void)
import           Control.Monad.Except          (MonadError (..), runExceptT)
import           Control.Monad.Reader          (MonadReader (..), runReaderT)
import           Control.Monad.Trans           (MonadIO (..))
import           Data.Map.Strict               (Map, empty, fromList)
import           Data.Text                     (Text)
import           GHC.Stack                     (HasCallStack)

import           System.IO.Unsafe              (unsafeInterleaveIO)
import Database.Bolty.Message.Response
import qualified Data.Text as T
import Database.Bolty.Message.Request
import qualified Data.HashMap.Lazy as H
import qualified Data.Vector as V
import Data.PackStream

import Debug.Trace

-- traceMsg :: Show a => String -> a -> a
-- traceMsg msg a = trace (msg <> ": " <> (show a)) a

{-

-- |Runs BOLT action on selected pipe
runE :: MonadIO m => HasCallStack => Pipe -> BoltActionT m a -> m (Either Error a)
runE pipe action = runExceptT (runReaderT (runBoltActionT action) pipe)

-- |Runs BOLT action on selected pipe (with errors throw)
run :: MonadIO m => HasCallStack => Pipe -> BoltActionT m a -> m a
run pipe action = do traceM "run 1"
                     result <- runE pipe action
                     traceM "run 2"
                     case result of
                       Right x -> do
                         traceM $ "run Right .. "
                         pure x
                       Left r  -> do
                         traceM $ "run Left" <> (show r)
                         liftIO $ throwIO r

-- |Runs Cypher query with parameters and returns list of obtained 'Record's. Lazy version
queryP :: MonadIO m => HasCallStack => Text -> Map Text Bolt -> BoltActionT m [Record]
queryP = querySL False

-- |Runs Cypher query and returns list of obtained 'Record's. Lazy version
query :: MonadIO m => HasCallStack => Text -> BoltActionT m [Record]
query cypher = do
  traceM "query 1"
  pipe <- ask
  traceM "query 2"
  liftIO $ putStrLn $ show pipe
  traceM "query 3"
  queryP cypher empty

-- |Runs Cypher query with parameters and returns list of obtained 'Record's. Strict version
queryP' :: MonadIO m => HasCallStack => Text -> Map Text Bolt -> BoltActionT m [Record]
queryP' = querySL True

-- |Runs Cypher query and returns list of obtained 'Record's. Strict version
query' :: MonadIO m => HasCallStack => Text -> BoltActionT m [Record]
query' cypher = do
  traceM "query' 1"
  pipe <- ask
  traceM "query' 2"
  liftIO $ putStrLn $ show pipe
  traceM "query' 3"
  queryP' cypher empty

-- |Runs Cypher query with parameters and ignores response
queryP_ :: MonadIO m => HasCallStack => Text -> Map Text Bolt -> BoltActionT m ()
queryP_ cypher params = do void $ sendRequest cypher params empty
                           ask >>= liftE . discardAll

-- |Runs Cypher query and ignores response
query_ :: MonadIO m => HasCallStack => Text -> BoltActionT m ()
query_ cypher = queryP_ cypher empty

-}

-- Helper functions


querySL :: MonadIO m => HasCallStack => Text -> H.HashMap Text Ps -> BoltActionT m SuccessPull
querySL cypher params = do
  run_response <- requestResponseRun cypher params
  let fields = successFields run_response
  success <- requestResponsePull
  pure success

-- querySL :: MonadIO m => HasCallStack => Bool -> Text -> Map Text Bolt -> BoltActionT m [Record]
-- querySL strict cypher params = do traceM "querySL 1"
--                                   keys <- pullKeys cypher params empty
--                                   traceM "querySL 2"
--                                   pullRecords strict keys

-- pullKeys :: MonadIO m => HasCallStack => Text -> Map Text Bolt -> Map Text Bolt -> BoltActionT m [Text]
-- pullKeys cypher params ext = do traceM "pullKeys 1"
--                                 pipe <- ask
--                                 traceM "pullKeys 2"
--                                 status <- sendRequest cypher params ext
--                                 traceM "pullKeys 3"
--                                 liftE $ flush pipe RequestPullAll
--                                 traceM "pullKeys 4"
--                                 mkKeys status
--   where
--     mkKeys :: MonadIO m => Response -> BoltActionT m [Text]
--     mkKeys (RSuccess response) = response `at` "fields" `catchError` \(RecordHasNoKey _) -> pure []
--     mkKeys x                   = throwError $ ResponseError (mkFailure x)

-- pullRecords :: MonadIO m => HasCallStack => Bool -> [Text] -> BoltActionT m [Record]
-- pullRecords strict keys = do traceM "pullRecords 1"
--                              pipe <- ask
--                             --  traceM "pullRecords 2"
--                              resp <- liftE $ fetch pipe
--                             --  traceM "pullRecords 3"
--                              cases resp
--   where
--     cases :: MonadIO m => Response -> BoltActionT m [Record]
--     cases resp | isSuccess resp = pure []
--                | isFailure resp = do ask >>= processError
--                                      throwError $ ResponseError (mkFailure resp)
--                | otherwise      = parseRecord resp

--     parseRecord :: MonadIO m => Response -> BoltActionT m [Record]
--     parseRecord resp = do
--         pipe <- ask
--         let record = fromList . zip keys $ recsList resp
--         let pull = run pipe (pullRecords strict keys)
--         rest <- liftIO $ if strict then pull
--                                    else unsafeInterleaveIO pull
--         pure (record:rest)



requestResponseRun :: MonadIO m => HasCallStack => T.Text -> H.HashMap Text Ps -> BoltActionT m SuccessRun
requestResponseRun cypher params = do
  -- let extra = case maybe_extra of
  --               Nothing -> defaultRunExtra
  --               Just e  -> e
  pipe <- ask
  let f :: RunAutoCommitTransaction -> RunAutoCommitTransaction
      f x = x {query = cypher, parameters = params}
  let request = f defaultRunAutoCommitTransaction
  liftE $ flush pipe $ RRunAutoCommitTransaction request
  response <- fetch pipe
  case response of
    (RSuccess map) -> case makeResponseRunAutoCommitTransaction map of
      Left err -> throwError $ WrongMessageFormat err
      Right v  -> pure v
    RIgnored     -> do
      reset pipe
      throwError $ ResponseErrorIgnored
    RFailure (Failure{code, message}) -> do
      reset pipe
      throwError $ ResponseErrorFailure code message
    (RRecord _)  -> do
      reset pipe
      throwError ResponseErrorRecords

requestResponsePull :: MonadIO m => HasCallStack => BoltActionT m SuccessPull
requestResponsePull = f V.empty
  where f :: MonadIO m => V.Vector Record -> BoltActionT m SuccessPull
        f records = do
          -- let extra = case maybe_extra of
          --               Nothing -> defaultRunExtra
          --               Just e  -> e
          pipe <- ask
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
                                    else
                                      case makeSuccessPull records map of
                                        Left err -> throwError $ WrongMessageFormat err
                                        Right v  -> pure v
            RIgnored     -> do
              reset pipe
              throwError $ ResponseErrorIgnored
            RFailure (Failure{code, message}) -> do
              reset pipe
              throwError $ ResponseErrorFailure code message
            (RRecord record)  -> f $ V.snoc records record


