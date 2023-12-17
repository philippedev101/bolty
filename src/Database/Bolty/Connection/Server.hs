{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings    #-}

module Database.Bolty.Connection.Server where

-- Related reading
-- https://wickstrom.tech/finite-state-machines/2017/11/10/finite-state-machines-part-1-modeling-with-haskell.html
-- https://wickstrom.tech/finite-state-machines/2017/11/19/finite-state-machines-part-2.html
-- https://www.lambdadays.org/static/upload/media/1519637389130819oskarwickstromfinitestatemachines_.pdf
-- https://www.poberezkin.com/posts/2020-06-29-modeling-state-machine-dependent-types-haskell-1.html
-- https://stackoverflow.com/a/28696299/1833322
-- https://stackoverflow.com/a/47662741/1833322
-- https://stackoverflow.com/q/16587190/1833322
-- http://www.timphilipwilliams.com/posts/2014-06-05-map-comprehensions.html

import Control.Monad.Indexed
import Data.Int (Int64)
import Data.PackStream
import Data.PackStream.Integer
import Data.PackStream.Ps
import qualified Data.Text as T
import qualified Data.Vector as V
import Data.HashMap.Lazy (HashMap)
import qualified Data.HashMap.Lazy as H
import Database.Bolty.Message.Request
import Data.Int (Int64)
import Database.Bolty.Util
import Database.Bolty.Connection.Type





{-


-- ConnectSuccess :: Server Disconnected k a -> Server Connected k a
-- ConnectDefunct :: Server Disconnected k a -> Server Defunct k a

-- connect itself is not a message type
connect :: Config -> Server -> m Server
connect = undefined



-- RunStreaming :: Server Ready k a -> Server Streaming k a
-- RunFailed :: Server Ready k a -> Server Failed k a
-- RunStreamingTXready :: SuccessQID -> Server TXready k a -> Server TXstreaming k a
-- RunFailedTXready :: Failure -> Server TXready k a -> Server Failed k a
-- RunStreamingTXstreaming :: SuccessQID -> Server TXstreaming k a -> Server TXstreaming k a
-- RunFailedTXstreaming :: Failure -> Server TXstreaming k a -> Server Failed k a
runToPs :: Request -> Ps
runToPs (RRun Run{query, parameters, extra}) = structFromDict 0x10 $ H.fromList [("query", toPs query), ("parameters", toPs parameters), ("extra", toPs extra)]

runFromPs :: Ps -> Result Request
runFromPs = withDictionary "Request:Run" f
  where f map = do
          query :: T.Text <- lookupWithError "query" map "\"query\" not found in run request"
          ps_params :: H.HashMap T.Text Ps <- lookupWithError "parameters" map "\"parameters\" not found in run request"
          extra :: RunExtra <- lookupWithError "extra" map "\"extra\" not found in run request"
          
          parameters <- traverse fromPs ps_params
          pure $ RRun $ Run {query, parameters, extra}


          

-- HelloReady :: Server Connected k a -> Server Ready k a
-- HelloDefunct :: Server Connected k a -> Server Defunct k a








-- DisconnectConnected :: Server Connected k a -> Server Defunct k a
-- DisconnectReady :: Server Ready k a -> Server Defunct k a
-- DisconnectStreaming :: Server Streaming k a -> Server Defunct k a
-- DisconnectTXready :: Server TXready k a -> Server Defunct k a
-- DisconnectTXstreaming :: Server TXstreaming k a -> Server Defunct k a
-- DisconnectFailed :: Server Failed k a -> Server Defunct k a

-- disconnect itself is not a message type
disconnect :: Server -> Server
disconnect = undefined

-- DiscardReadyNoMoreStreaming :: SuccessHasNoMore -> Server Streaming k a -> Server Ready k a
-- DiscardReadyEmptyStreaming :: SuccessEmpty -> Server Streaming k a -> Server Ready k a
-- DiscardFailedStreaming :: Failure -> Server Streaming k a -> Server Failed k a
-- DiscardStreamingStreaming :: SuccessHasMore -> Server Streaming k a -> Server Streaming k a
-- DiscardReadyNoMoreTXstreaming :: SuccessHasNoMore -> Server TXstreaming k a -> Server Ready k a
-- DiscardReadyEmptyTXstreaming :: SuccessEmpty -> Server TXstreaming k a -> Server Ready k a
-- DiscardFailedTXstreaming :: Failure -> Server TXstreaming k a -> Server Failed k a
-- DiscardStreamingTXstreaming :: SuccessHasMore -> Server TXstreaming k a -> Server Streaming k a

discardToPs :: Request -> Ps
discardToPs (RDiscard Discard{n, qid}) = structFromDict 0x2F $ H.singleton "extra" $ PsDictionary $ H.fromList [("n", toPs n), ("qid", toPs qid)]

discardFromPs :: Ps -> Result Request
discardFromPs = withDictionary "Request:Discard" f
  where f map = do
          PsDictionary extra_map <- lookupWithError "extra" map "\"extra\" not found in discard request"

          n :: Int64 <- lookupWithError "n" extra_map "\"n\" not found in discard request under extra"
          qid :: Int64 <- lookupWithError "qid" extra_map "\"qid\" not found in discard request under extra"

          pure $ RDiscard $ Discard {n, qid}



-- PullReadyNoMoreTXstreaming :: SuccessHasNoMore -> Server TXstreaming k a -> Server Ready k a
-- PullReadyEmptyTXstreaming :: SuccessEmpty -> Server TXstreaming k a -> Server Ready k a
-- PullFailedTXstreaming :: Failure -> Server TXstreaming k a -> Server Failed k a
-- PullStreamingTXstreaming :: SuccessHasMore -> Server TXstreaming k a -> Server Streaming k a
-- PullReadyNoMoreStreaming :: SuccessHasNoMore -> Server Streaming k a -> Server Ready k a
-- PullReadyEmptyStreaming :: SuccessEmpty -> Server Streaming k a -> Server Ready k a
-- PullFailedStreaming :: Failure -> Server Streaming k a -> Server Failed k a
-- PullStreamingStreaming :: SuccessHasMore -> Server Streaming k a -> Server Streaming k a

pullToPs :: Request -> Ps
pullToPs (RPull Pull{n, qid}) = structFromDict 0x3F $ H.singleton "extra" $ PsDictionary $ H.fromList [("n", toPs n), ("qid", toPs qid)]

pullFromPs :: Ps -> Result Request
pullFromPs = withDictionary "Request:Pull" f
  where f map = do
          PsDictionary extra_map <- lookupWithError "extra" map "\"extra\" not found in pull request"

          n :: Int64 <- lookupWithError "n" extra_map "\"n\" not found in pull request under extra"
          qid :: Int64 <- lookupWithError "qid" extra_map "\"qid\" not found in pull request under extra"

          pure $ RDiscard $ Discard{n, qid}



-- BeginTXready :: Server Ready k a -> Server TXready k a
-- BeginFailed :: Server Ready k a -> Server Failed k a

beginToPs :: Request -> Ps
beginToPs (RBegin Begin{bookmarks, tx_timeout, tx_metadata, mode, db, imp_user}) = structFromDict 0x3F $ H.fromList
  [ ("bookmarks", toPs bookmarks)
  , ("tx_timeout", toPs tx_timeout)
  , ("tx_metadata", toPs tx_metadata)
  , ("mode", toPs mode)
  , ("db", toPs db)
  , ("imp_user", toPs imp_user)
  ]

beginFromPs :: Ps -> Result Request
beginFromPs = withDictionary "Request:Begin" f
    where f map = do
            bookmarks_ps :: V.Vector Ps <- lookupWithError "bookmarks" map "\"bookmarks\" not found in pull begin"
            tx_timeout :: Int64 <- lookupWithError "tx_timeout" map "\"tx_timeout\" not found in pull begin"
            tx_metadata_ps :: H.HashMap T.Text Ps <- lookupWithError "tx_metadata" map "\"tx_metadata\" not found in pull begin"
            mode :: T.Text <- lookupWithError "mode" map "\"mode\" not found in pull begin"
            db :: T.Text <- lookupWithError "db" map "\"db\" not found in pull begin"
            imp_user :: T.Text <- lookupWithError "imp_user" map "\"imp_user\" not found in pull begin"

            bookmarks <- traverse fromPs bookmarks_ps
            tx_metadata <- traverse fromPs tx_metadata_ps

            pure $ RBegin $ Begin{bookmarks, tx_timeout, tx_metadata, mode, db, imp_user}


-- CommitReady :: Server TXready k a -> Server Ready k a
-- CommitFailed :: Server TXready k a -> Server Failed k a
commitToPs :: Request -> Ps
commitToPs _ = PsStructure 0x12 V.empty

commitFromPs :: Ps -> Result Request
commitFromPs _ = pure RCommit



-- RollbackReady :: Server TXready k a -> Server Ready k a
-- RollbackFailed :: Server TXready k a -> Server Failed k a
rollbackToPs :: Request -> Ps
rollbackToPs _ = PsStructure 0x13 V.empty

rollbackFromPs :: Ps -> Result Request
rollbackFromPs _ = pure RRollback


routeToPs :: Request -> Ps
routeToPs (RRoute Route{routing, bookmarks, extra}) = structFromDict 0x66 $ H.fromList
  [ ("routing", toPs routing)
  , ("bookmarks", toPs bookmarks)
  , ("extra", toPs extra)
  ]

routeFromPs :: Ps -> Result Request
routeFromPs = withDictionary "Request:Begin" f
    where f map = do
            routing_ps :: H.HashMap T.Text Ps <- lookupWithError "routing" map "\"routing\" not found in pull route"
            bookmarks :: V.Vector T.Text <- lookupWithError "bookmarks" map "\"bookmarks\" not found in pull route"
            extra :: RouteExtra <- lookupWithError "extra" map "\"extra\" not found in pull route"

            routing <- traverse fromPs routing_ps

            pure $ RRoute $ Route{routing, bookmarks, extra}

-}