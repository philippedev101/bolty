{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}

module Database.Bolty.Connection.Type
  ( BoltActionT(..)
  , liftE
  , ConnectionWithTimeout(..)
  , Config(..)
  , ValidatedConfig(..)
  , ServerState(..)
  , Pipe(..)
  , Error(..)
  , Scheme(..)
  , Principal
  , Credentials
  , Routing(..)
  , UserAgent(..)
  , isTransient
  , isRoutingError
  ) where

import           Control.Exception               (Exception, SomeException, handle)
import           Control.Monad.Except            (MonadError(..), ExceptT(..))
import           Control.Monad.Reader            (MonadReader(..), ReaderT)
import           Control.Monad.Trans             (MonadTrans(..), MonadIO(..))
import           Data.Default                    (Default(..))
import           Data.IORef                      (IORef)
import           Data.Text                       (Text)
import           Data.Word                       (Word16, Word32, Word64)
import           GHC.Generics                    (Generic)
import           Network.Connection              (Connection)
import qualified Data.HashMap.Lazy               as H
import qualified Data.Text                       as T

import           Database.Bolty.Connection.Version (Version(..))


-- | Monad Transformer to do all BOLT actions in
newtype BoltActionT m a = BoltActionT { runBoltActionT :: ReaderT Pipe (ExceptT Error m) a }
  deriving (Functor, Applicative, Monad, MonadError Error, MonadReader Pipe)

instance MonadTrans BoltActionT where
  lift = BoltActionT . lift . lift

instance MonadIO m => MonadIO (BoltActionT m) where
  liftIO = BoltActionT . lift . ExceptT . liftIO . handle (pure . Left . NonboltyError) . fmap Right

liftE :: Monad m => ExceptT Error m a -> BoltActionT m a
liftE = BoltActionT . lift


data ConnectionWithTimeout = ConnectionWithTimeout
  { connection           :: !Connection
  , timeout_milliseconds :: !Int
  }


data Config = Config
  { host       :: T.Text
  , port       :: Word16
  , scheme     :: Scheme
  , use_tls    :: Bool
  , versions   :: [Version]
  , timeout    :: Int
  -- ^ in milliseconds (ms)
  , routing    :: Routing
  , user_agent :: UserAgent
  }
  deriving (Eq)

instance Default Config where
  def = Config
    { host       = "127.0.0.1"
    , port       = 7687
    , scheme     = None
    , use_tls    = True
    , versions   = [ Version{major = 5, minor = 4}
                   , Version{major = 5, minor = 3}
                   , Version{major = 5, minor = 2}
                   , Version{major = 5, minor = 1}
                   , Version{major = 5, minor = 0}
                   , Version{major = 4, minor = 4}
                   ]
    , timeout    = 10_000
    , routing    = NoRouting
    , user_agent = UserAgent{name = "bolty", version = "2.0"}
    }

data ValidatedConfig = ValidatedConfig
  { host       :: T.Text
  , port       :: Word16
  , scheme     :: Scheme
  , use_tls    :: Bool
  , versions   :: [Word32]
  , timeout    :: Int
  , routing    :: Routing
  , user_agent :: UserAgent
  }
  deriving (Eq)


-- | https://neo4j.com/docs/bolt/current/bolt/server-state/#server-states
data ServerState
  = Disconnected
  | Connected
  | Defunct
  | Authentication
  | Ready
  | Streaming
  | TXready
  | TXstreaming
  | Failed
  | Interrupted
  deriving (Show, Eq)


data Pipe = Pipe
  { connection          :: ConnectionWithTimeout
  , version             :: Word32
  , server_state        :: IORef ServerState
  , server_agent        :: Text
  , connection_id       :: Text
  , lastActivity        :: IORef Word64
  -- ^ Monotonic nanosecond timestamp of last successful operation.
  -- Used by 'PingIfIdle' validation strategy to skip health checks
  -- on recently-used connections.
  , telemetry_enabled   :: Bool
  -- ^ Whether the server supports telemetry (from HELLO SUCCESS hints).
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
  | InvalidState ServerState T.Text
  | RoutingTableError T.Text
  deriving (Show)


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
  | RoutingSpec
      { address        :: !T.Text
      , urlQueryParams :: !(H.HashMap T.Text T.Text)
      }
  deriving (Eq)


data UserAgent = UserAgent
  { name    :: !T.Text
  , version :: !T.Text
  }
  deriving (Eq)


-- | Check if an error is a transient Neo4j failure that can be retried.
isTransient :: Error -> Bool
isTransient (ResponseErrorFailure code _) = "Neo.TransientError." `T.isPrefixOf` code
isTransient (RoutingTableError _) = True
isTransient _ = False

-- | Check if an error indicates stale routing information.
-- These errors mean the driver sent a request to the wrong server
-- (e.g. a write to a read replica). The routing table should be
-- invalidated and the operation retried on a fresh leader.
isRoutingError :: Error -> Bool
isRoutingError (ResponseErrorFailure code _) =
     "Neo.ClientError.Cluster.NotALeader" `T.isPrefixOf` code
  || "Neo.ClientError.General.ForbiddenOnReadOnlyDatabase" `T.isPrefixOf` code
isRoutingError _ = False
