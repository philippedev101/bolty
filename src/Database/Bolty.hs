module Database.Bolty
  ( Config
  , validateConfig
  , connect
  ) where
    -- ( BoltActionT
    -- , BoltError (..), UnpackError (..)
    -- , connect, close, reset
    -- , run, runE, queryP, query, queryP_, query_
    -- , transact
    -- , (=:), props
    -- , Pipe
    -- , BoltCfg (..)
    -- , Value (..), IsValue (..), Structure (..), Record, RecordValue (..), exact, exactMaybe, at
    -- , maybeAt, Node (..), Relationship (..), URelationship (..), Path (..)
    -- ) where

import           Database.Bolty.Connection hiding (query, queryP)
import           Database.Bolty.Connection.Pipe
import           Database.Bolty.Connection.Type
import Database.Bolty.Connection.Config
import           Database.Bolty.Record
-- import           Database.Bolty.Transaction
-- import           Database.Bolty.Value.Instances ()
import           Database.Bolty.Value.Type

import           Data.Text                     (Text)
import           Data.Map.Strict               (Map)
import           Control.Monad.Trans           (MonadIO)
import           GHC.Stack                     (HasCallStack)
import Debug.Trace
import Prelude
import qualified Data.HashMap.Lazy as H
import qualified Data.Vector as V
import Data.PackStream
import Database.Bolty.Message.Response


-- |Runs Cypher query and returns list of obtained 'Record's.
query :: MonadIO m => HasCallStack => Text -> BoltActionT m (V.Vector Record)
query cypher = do
  traceM "query"
  fmap records $ querySL cypher H.empty

-- |Runs Cypher query with parameters and returns list of obtained 'Record's.
queryP :: MonadIO m => HasCallStack => Text -> H.HashMap Text Ps -> BoltActionT m (V.Vector Record)
queryP cypher params = fmap records $ querySL cypher params


-- |Runs Cypher query and returns records and all of the query information.
query' :: MonadIO m => HasCallStack => Text -> BoltActionT m SuccessPull
query' cypher = do
  traceM "query"
  querySL cypher H.empty

-- |Runs Cypher query with parameters and returns records and all of the query information.
queryP' :: MonadIO m => HasCallStack => Text -> H.HashMap Text Ps -> BoltActionT m SuccessPull
queryP' cypher params = querySL cypher params
