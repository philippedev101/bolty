{-# LANGUAGE OverloadedStrings    #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE ApplicativeDo #-}

module Database.Bolty.Message.Response where

import qualified Data.PackStream as PS
import qualified Data.PackStream.Integer as PS
import Data.PackStream.Ps as PS
import qualified Data.Vector as V
import Data.HashMap.Lazy (HashMap)
import qualified Data.HashMap.Lazy as H
import qualified Data.Text as T
import Data.Map (Map)
import qualified Data.Map as Map
import Data.Int (Int64)
import Database.Bolty.Util
import qualified Data.ByteString as BS
import Database.Bolty.Value.Type
import           Control.Monad.Trans           (MonadIO)
import           GHC.Stack                     (HasCallStack)
import Database.Bolty.Connection.Type
import Database.Bolty.Record

-- the server always responds with one summary message if the connection is still open
-- the server always responds with zero or more detail messages before sending a summary message
data Response
  = RSuccess !(H.HashMap T.Text Ps)
  -- ^ https://neo4j.com/docs/bolt/current/bolt/message/#messages-success
  | RIgnored
  -- ^ https://neo4j.com/docs/bolt/current/bolt/message/#messages-ignored
  | RFailure Failure
  -- ^ https://neo4j.com/docs/bolt/current/bolt/message/#messages-failure
  | RRecord !Record
  -- ^ https://neo4j.com/docs/bolt/current/bolt/message/#messages-record
instance PS.PackStream Response where
  toPs (RSuccess success) = structureSingleton 0x70 $ toPs success
  toPs (RIgnored) = PsStructure 0x7E V.empty
  toPs (RFailure failure) = structureSingleton 0x7F $ toPs failure
  toPs (RRecord records) = structureSingleton 0x71 $ toPs records
  fromPs (PsStructure 0x70 fields) = PS.fromOneField fields RSuccess "expected exactly one field for Success"
  fromPs (PsStructure 0x7E fields) = if V.null fields then PS.Success RIgnored else PS.Error "additional data on Ignored request is not allowed"
  fromPs (PsStructure 0x7F fields) = PS.fromOneField fields RFailure "expected exactly one field for Failure"
  fromPs (PsStructure 0x71 fields) = PS.fromOneField fields RRecord "expected exactly one field for Record"
  fromPs _                         = PS.Error "Could not decode Response"



makeResponseRunAutoCommitTransaction :: H.HashMap T.Text Ps -> Either T.Text SuccessRun
makeResponseRunAutoCommitTransaction map = do
  fields <- PS.lookupMaybeError "fields" map
  t_first <- PS.lookupMaybeError "t_first" map
  pure $ AutoCommitTransaction $ SuccessRunAutoCommitTransaction fields t_first



makeSuccessPull :: V.Vector Record -> H.HashMap T.Text Ps -> Either T.Text SuccessPull
makeSuccessPull records map = do
  bookmark <- PS.lookupMaybeError "bookmark" map
  t_last <- PS.lookupMaybeError "t_last" map
  type_ <- PS.lookupMaybeError "type" map
  stats <- PS.lookupMaybeError "stats" map
  plan <- PS.lookupMaybeError "plan" map
  profile <- PS.lookupMaybeError "profile" map
  notifications <- PS.lookupMaybeError "notifications" map
  db <- PS.lookupMaybeError "db" map
  let infos = PullInfos{bookmark, t_last, type_, stats, plan, profile, notifications, db}
  pure $ SuccessPull{records, infos}





-- data GenericSuccess = GenericSuccess
--   { metadata ::
--   }
-- instance PS.PackStream GenericSuccess where
--   toPs (Success map) = PsDictionary map
--   fromPs (PsDictionary map) =
--     if H.member "metadata" map then
--       PS.Success $ Success map
--     else
--       PS.Error "expected \"metadata\" in Success response"


data Failure = Failure
  { code :: !T.Text
  , message :: !T.Text
  }
instance PS.PackStream Failure where
  toPs (Failure code message) = PsDictionary $ H.fromList [("code", toPs code), ("message", toPs message)]
  fromPs (PsDictionary map) = do
    code <- PS.lookupWithError "code" map "expected \"code\" in Failure response"
    message <- PS.lookupWithError "message" map "expected \"message\" in Failure response"
    PS.Success $ Failure code message




data SuccessHello = SuccessHello
  { server :: !T.Text
  -- ^ server agent string, example "Neo4j/4.1.0"
  , connection_id :: !T.Text
  -- ^ unique identifier of the bolt connection used on the server side, example: "bolt-61"
  , hints :: !(H.HashMap T.Text Ps)
  -- ^ set of optional configuration hints to be considered by the driver
  }

-- data SuccessReset = SuccessReset

data SuccessRun
  = AutoCommitTransaction SuccessRunAutoCommitTransaction
  | ExplicitTransaction SuccessRunExplicitTransaction

successFields :: SuccessRun -> V.Vector T.Text
successFields (AutoCommitTransaction (SuccessRunAutoCommitTransaction fields _)) = fields
successFields (ExplicitTransaction (SuccessRunExplicitTransaction fields _ _)) = fields

data SuccessRunAutoCommitTransaction = SuccessRunAutoCommitTransaction
  { fields :: !(V.Vector T.Text)
  -- ^ the fields of the return result. e.g. [“name”, “age”, …]
  , t_first :: !Int64
  -- ^ the time, specified in ms, which the first record in the result stream is available after
  }

data SuccessRunExplicitTransaction = SuccessRunExplicitTransaction
  { fields :: !(V.Vector T.Text)
  -- ^ the fields of the return result. e.g. [“name”, “age”, …]
  , t_first :: !Int64
  -- ^ the time, specified in ms, which the first record in the result stream is available after
  , qid :: !Int64
  -- ^ specifies the server assigned statement ID to reference the server side result-set with commencing BEGIN+RUN+PULL and BEGIN+RUN+DISCARD messages.
  }

data SuccessDiscard
  = DiscardMore
  | DiscardLast SuccessDiscardLast

data SuccessDiscardLast = SuccessDiscardLast
  { bookmark :: !T.Text
  -- ^ the bookmark after committing this transaction (Auto-commit Transaction only)
  , db :: !T.Text
  -- ^ the database name where the query is executed.
  }

mapToSuccessPull :: V.Vector Record -> H.HashMap T.Text Ps -> PS.Result SuccessPull
mapToSuccessPull records map = do
  bookmark :: T.Text                              <- PS.lookupWithError "bookmark" map "could not find\"bookmark\" in Pull response"
  t_last :: Int64                                 <- PS.lookupWithError "t_last" map "could not find\"t_last\" in Pull response"
  type_ :: T.Text                                 <- PS.lookupWithError "type" map "could not find\"type\" in Pull response"
  stats :: H.HashMap T.Text Ps                    <- PS.lookupWithError "stats" map "could not find\"stats\" in Pull response"
  plan :: H.HashMap T.Text Ps                     <- PS.lookupWithError "plan" map "could not find\"plan\" in Pull response"
  profile :: H.HashMap T.Text Ps                  <- PS.lookupWithError "profile" map "could not find\"profile\" in Pull response"
  notifications :: V.Vector (H.HashMap T.Text Ps) <- PS.lookupWithError "notifications" map "could not find\"notifications\" in Pull response"
  db :: T.Text                                    <- PS.lookupWithError "db" map "could not find\"db\" in Pull response"
  let infos = PullInfos{bookmark, t_last, type_, stats, plan, profile, notifications, db}
  pure $ SuccessPull{records, infos}




data SuccessPull = SuccessPull
  { records :: !(V.Vector Record)
  , infos   :: !PullInfos
  }

data PullInfos = PullInfos
  { bookmark :: !T.Text
  -- ^ the bookmark after committing this transaction (Autocommit Transaction only).
  , t_last :: !Int64
  -- ^ the time, specified in ms, which the last record in the result stream is consumed after.
  , type_ :: !T.Text
  -- ^ the type of the statement, e.g. "r" for read-only statement, "w" for write-only statement, "rw" for read-and-write, and "s" for schema only.
  , stats :: !(H.HashMap T.Text Ps)
  -- ^ counter information, such as db-hits etc.
  , plan :: !(H.HashMap T.Text Ps)
  -- ^ plan result.
  , profile :: !(H.HashMap T.Text Ps)
  -- ^ profile result.
  , notifications :: !(V.Vector (H.HashMap T.Text Ps))
  -- ^ a list of all notifications generated during execution of this statement. May be omitted if no notifications exist. In v3, this field is notifications::Dictionary.
  , db :: !T.Text
  -- ^ the database name where the query was executed (v4.0+).
  }

-- data SuccessBegin = SuccessBegin

data SuccessCommit = SuccessCommit
  { bookmark :: !T.Text
  -- ^ the bookmark after committing this transaction.
  }


-- data SuccessRollback = SuccessRollback

data SuccessRoute = SuccessRoute
  { ttl :: !Int64
  -- ^ specifies for how many seconds this routing table should be considered valid.
  , db :: !T.Text
  -- ^ specifies for how many seconds this routing table should be considered valid.
  , servers :: !(V.Vector Server)
  -- ^ specifies for how many seconds this routing table should be considered valid.
  }

data Server = Server
  { routeAddresses :: !(V.Vector T.Text)
  -- ^ addresses for role "ROUTE"
  , readAddresses :: !(V.Vector T.Text)
  -- ^ addresses for role "READ"
  , writeAddresses :: !(V.Vector T.Text)
  -- ^ addresses for role "WRITE"
  }
