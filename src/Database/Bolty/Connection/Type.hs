{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}

module Database.Bolty.Connection.Type
  ( Config(..)
  , ValidatedConfig(..)
  , ServerState(..)
  , Connection(..)
  , Error(..)
  , Scheme(..)
  , Principal
  , Credentials
  , Routing(..)
  , UserAgent(..)
  , isTransient
  , isRoutingError
  ) where

import           Control.Exception               (Exception, SomeException)
import           Data.Default                    (Default(..))
import           Data.IORef                      (IORef)
import           Data.Text                       (Text)
import           Data.Word                       (Word16, Word32, Word64)
import           GHC.Generics                    (Generic)
import qualified Network.Connection              as NC
import qualified Data.HashMap.Lazy               as H
import qualified Data.Text                       as T

import           Database.Bolty.Connection.Version (Version(..))
import           Database.Bolty.Logging          (QueryLog(..))
import           Database.Bolty.Notification     (Notification)


data Config = Config
  { host         :: T.Text
  , port         :: Word16
  , scheme       :: Scheme
  , use_tls      :: Bool
  , versions     :: [Version]
  , timeout      :: Int
  -- ^ in milliseconds (ms)
  , routing      :: Routing
  , user_agent   :: UserAgent
  , queryLogger          :: Maybe (QueryLog -> IO ())
  -- ^ Optional callback fired after each query completes.
  , notificationHandler  :: Maybe (Notification -> IO ())
  -- ^ Optional callback fired for each server notification (warnings, hints, deprecations).
  }

instance Default Config where
  def = Config
    { host        = "127.0.0.1"
    , port        = 7687
    , scheme      = None
    , use_tls     = True
    , versions    = [ Version{major = 5, minor = 4}
                    , Version{major = 5, minor = 3}
                    , Version{major = 5, minor = 2}
                    , Version{major = 5, minor = 1}
                    , Version{major = 5, minor = 0}
                    , Version{major = 4, minor = 4}
                    ]
    , timeout     = 10_000
    , routing     = NoRouting
    , user_agent  = UserAgent{name = "bolty", version = "2.0"}
    , queryLogger         = Nothing
    , notificationHandler = Nothing
    }

data ValidatedConfig = ValidatedConfig
  { host                 :: T.Text
  , port                 :: Word16
  , scheme               :: Scheme
  , use_tls              :: Bool
  , versions             :: [Word32]
  , timeout              :: Int
  , routing              :: Routing
  , user_agent           :: UserAgent
  , queryLogger          :: Maybe (QueryLog -> IO ())
  , notificationHandler  :: Maybe (Notification -> IO ())
  }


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


data Connection = Connection
  { rawConnection        :: !NC.Connection
  , timeout_milliseconds :: !Int
  , version              :: Word32
  , server_state         :: IORef ServerState
  , server_agent         :: Text
  , connection_id        :: Text
  , lastActivity         :: IORef Word64
  -- ^ Monotonic nanosecond timestamp of last successful operation.
  -- Used by 'PingIfIdle' validation strategy to skip health checks
  -- on recently-used connections.
  , telemetry_enabled    :: Bool
  -- ^ Whether the server supports telemetry (from HELLO SUCCESS hints).
  , serverIdleTimeout    :: Maybe Int
  -- ^ Server-advertised idle timeout in seconds (from @connection.recv_timeout_seconds@ hint).
  -- 'Nothing' if the server didn't send this hint (Bolt < 5.x or hint not present).
  , queryLogger          :: Maybe (QueryLog -> IO ())
  -- ^ Optional callback fired after each query completes.
  , notificationHandler  :: Maybe (Notification -> IO ())
  -- ^ Optional callback fired for each server notification.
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
