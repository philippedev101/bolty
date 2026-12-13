-- | Internal connection state records ('ValidatedConfig', 'Connection').
-- Public core types are defined in "Database.Bolty.Types" and re-exported here
-- for convenience inside internal modules.
module Database.Bolty.Connection.Type
  ( ValidatedConfig(..)
  , Connection(..)
  , module Database.Bolty.Types
  ) where

import           Data.Int                    (Int64)
import           Data.IORef                  (IORef)
import           Data.Kind                   (Type)
import           Data.Text                   (Text)
import           Data.Word                   (Word32, Word64)
import qualified Network.Connection          as NC

import           Database.Bolty.Logging      (QueryErrorLog, QueryLog)
import           Database.Bolty.Notification (Notification)
import           Database.Bolty.Types


-- | A validated configuration ready for 'Database.Bolty.connect'. Created via
-- 'Database.Bolty.validateConfig'.
type ValidatedConfig :: Type
data ValidatedConfig = ValidatedConfig
  { vcConfig    :: !Config
  -- ^ Underlying validated 'Config'.
  , vcVersions  :: ![Word32]
  -- ^ Encoded BOLT version words.
  , vcFetchSize :: {-# UNPACK #-} !Int64
  -- ^ Maximum number of records per @PULL@ batch. Default: @1000@.
  }


-- | An open connection to a Neo4j server. Obtain via 'Database.Bolty.connect'.
--
-- __Thread safety:__ A single 'Connection' multiplexes Bolt frames sequentially
-- over one socket and is /not/ safe for concurrent use from multiple threads.
-- Share a t'Database.Bolty.Pool.BoltPool' or t'Database.Bolty.Routing.RoutingPool'
-- across concurrent worker threads instead.
type Connection :: Type
data Connection = Connection
  { rawConnection        :: !NC.Connection
  , timeout_milliseconds :: {-# UNPACK #-} !Int
  , version              :: !Version
  -- ^ Negotiated BOLT protocol version.
  , server_state         :: !(IORef ServerState)
  , server_agent         :: !Text
  -- ^ Server agent string from @HELLO@ response.
  , connection_id        :: !Text
  -- ^ Server-assigned connection ID.
  , lastActivity         :: !(IORef Word64)
  -- ^ Monotonic nanosecond timestamp of last successful operation.
  -- Used by 'Database.Bolty.Pool.PingIfIdle' validation strategy to skip health checks
  -- on recently-used connections.
  , telemetry_enabled    :: !Bool
  -- ^ Whether the server supports telemetry (from @HELLO@ @SUCCESS@ hints).
  , serverIdleTimeout    :: !(Maybe Int)
  -- ^ Server-advertised idle timeout in seconds (from @connection.recv_timeout_seconds@ hint).
  -- 'Nothing' if the server did not send this hint (introduced in Bolt 4.3).
  , queryLogger          :: !(Maybe (QueryLog -> QueryMeta -> IO ()))
  -- ^ Optional callback fired after each query completes (synchronous callback
  -- exceptions are swallowed).
  , queryErrorLogger     :: !(Maybe (QueryErrorLog -> IO ()))
  -- ^ Optional callback fired when a query fails, before the exception
  -- propagates (synchronous callback exceptions are swallowed).
  , notificationHandler  :: !(Maybe (Notification -> IO ()))
  -- ^ Optional callback fired for each server notification (synchronous
  -- callback exceptions are swallowed).
  , fetchSize            :: {-# UNPACK #-} !Int64
  -- ^ Maximum number of records per @PULL@ batch.
  , createdAt            :: {-# UNPACK #-} !Word64
  -- ^ Monotonic nanosecond timestamp when this connection was created.
  -- Used by the pool to enforce 'Database.Bolty.Pool.maxLifetime'.
  }
