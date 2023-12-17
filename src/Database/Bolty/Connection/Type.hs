{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE DeriveFunctor #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE ApplicativeDo #-}

module Database.Bolty.Connection.Type where

import           Database.Bolty.Value.Type hiding (unpack)

import           Control.DeepSeq                 (NFData(..), rwhnf)
import           Control.Exception               (Exception (..), SomeException, handle)
import           Control.Monad.Trans             (MonadTrans (..), MonadIO (..))
import           Control.Monad.Reader            (MonadReader (..), ReaderT)
import           Control.Monad.Except            (MonadError (..), ExceptT (..))

import           Data.Default                    (Default (..))
import           Data.Map.Strict                 (Map)
import           Data.Monoid                     ()
import           Data.Text                       (Text, unpack)
import           Data.Word                       (Word16, Word32)
import           GHC.Stack                       (HasCallStack, callStack, prettyCallStack)
import           Network.Connection              (Connection)
import qualified Data.Aeson as J
import qualified Data.Aeson.Key as J
import qualified Data.Text.Lazy.Encoding as TB
import qualified Validation as V
import qualified Data.Text as T
import Database.Bolty.Connection.Version
import TextShow
import qualified Data.HashMap.Lazy as H
import Data.PackStream.Ps
import Data.PackStream.Result
import Control.Monad
-- import Database.Bolty.Util
import GHC.Generics (Generic)
import Data.PackStream.Generic


-- |Monad Transformer to do all BOLT actions in
newtype BoltActionT m a = BoltActionT { runBoltActionT :: ReaderT Pipe (ExceptT Error m) a }
  deriving (Functor, Applicative, Monad, MonadError Error, MonadReader Pipe)

instance MonadTrans BoltActionT where
  lift = BoltActionT . lift . lift

instance MonadIO m => MonadIO (BoltActionT m) where
  liftIO = BoltActionT . lift . ExceptT . liftIO . handle (pure . Left . NonboltyError) . fmap Right

liftE :: Monad m => ExceptT Error m a -> BoltActionT m a
liftE = BoltActionT . lift


data ConnectionWithTimeout
  = ConnectionWithTimeout
      { connection           :: !Connection
      , timeout_milliseconds :: !Int
      }


data Config = Config
  { host :: T.Text
  -- ^ host can be either a numeric network address (dotted quad for IPv4, colon-separated hex for IPv6) or a [hostname](https://en.wikipedia.org/wiki/Hostname)
  , port :: Word16
  , scheme :: Scheme
  , use_tls :: Bool
  , versions :: [Version]
  , timeout :: Int
  -- ^ in milliseconds (ms)
  , routing :: Routing
  , user_agent :: UserAgent
  }
  deriving (Eq)

instance Default Config where
  def = Config { host = "127.0.0.1"
               , port = 7687
               , scheme = None
               , use_tls = True
               , versions = [Version{major = 5, minor = 0}, Version{major = 4, minor = 4}, Version{major = 4, minor = 3}, Version{major = 4, minor = 2}, Version{major = 4, minor = 1}]
               , timeout = 10_000
               , routing = NoRouting
               , user_agent = UserAgent{name = "bolty", version = "2.0" }
               }

data ValidatedConfig = ValidatedConfig
  { host :: T.Text
  , port :: Word16
  , scheme :: Scheme
  , use_tls :: Bool
  , versions :: [Word32]
  , timeout :: Int
  , routing :: Routing
  , user_agent :: UserAgent
  }
  deriving (Eq)





-- https://neo4j.com/docs/bolt/current/bolt/server-state/#server-states
data ServerState
  = Disconnected -- No socket connection has yet been established. This is the initial state and exists only in a logical sense prior to the socket being opened.
  | Connected
  | Defunct
  | Ready
  | Streaming
  | TXready
  | TXstreaming
  | Failed
  | Interrupted


data Pipe = Pipe
  { connection   :: ConnectionWithTimeout
  , version      :: Word32
  , server_state :: ServerState
  }


instance Exception Error


data Error
  = TimeOut T.Text
  | AuthentificationFailed
  | UnsupportedServerVersion Word32
  | ResetFailed
  | CannotReadResponse T.Text
  | NonboltyError SomeException
  | ResponseErrorRecords
  | WrongMessageFormat T.Text
  | ResponseErrorIgnored
  | ResponseErrorFailure T.Text T.Text
  deriving (Show)


-- -- |Error that can appear during 'BoltActionT' manipulations
-- data BoltError = UnsupportedServerVersion
--                | AuthentificationFailed
--                | ResetFailed
--                | CannotReadChunk
--                | WrongMessageFormat String --UnpackError
--                | NoStructureInResponse
--                | ResponseError ResponseError
--                | RecordHasNoKey Text
--                | NonboltyError SomeException
--                | HasCallStack => TimeOut



type Principal = T.Text -- username
type Credentials = T.Text -- password
data Scheme
  = None
  | Basic !Principal !Credentials
  | Kerberos
  | Bearer !Credentials
  deriving (Eq, Generic)



data Routing
  = NoRouting
  | Routing
  | RoutingSpec { address        :: !T.Text
                , urlQueryParams :: !(H.HashMap T.Text T.Text)
                }
  deriving (Eq)



data UserAgent
  = UserAgent { name    :: !T.Text
              , version :: !T.Text
              }
  deriving (Eq)
