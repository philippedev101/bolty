-- | Internal wire module. Public types ('Config', 'ValidatedConfig',
-- 'Connection', 'Error', 'Scheme', 'Routing', 'UserAgent') and helpers
-- ('isTransient', 'isRoutingError') are re-exported from "Database.Bolty".
module Database.Bolty.Connection.Type
  ( Config(..)
  , ValidatedConfig(..)
  , ServerState(..)
  , Connection(..)
  , Error(..)
  , Scheme(..)
  , encodeSchemeFields
  , decodeSchemeFields
  , Principal
  , Credentials
  , Routing(..)
  , routingContextMap
  , UserAgent(..)
  , isTransient
  , isRoutingError
  ) where

import           Data.Kind                       (Type)
import           Control.Exception               (Exception)
import           Data.Default                    (Default(..))
import           Data.Int                        (Int64)
import           Data.IORef                      (IORef)
import           Data.Text                       (Text)
import           Data.Version                    (showVersion)
import           Data.Word                       (Word16, Word32, Word64)
import           GHC.Generics                    (Generic)
import qualified Network.Connection              as NC
import qualified Data.HashMap.Lazy               as H
import qualified Data.Text                       as T
import qualified Paths_bolty

import           Data.PackStream.Ps              (PackStream(..), Ps(..), withDictionary, withString)
import           Data.PackStream.Put             (putString)
import           Data.PackStream.Result          (Result(..))
import           Database.Bolty.Connection.Version (Version(..))
import           Database.Bolty.Logging          (QueryLog(..), QueryErrorLog(..))
import           Database.Bolty.Message.Response  (QueryMeta)
import           Database.Bolty.Notification     (Notification)


-- | Connection configuration. Use 'Data.Default.def' for sensible defaults and
-- override the fields you need. Must be validated with 'Database.Bolty.validateConfig' before use.
type Config :: Type
data Config = Config
  { host         :: T.Text
  -- ^ Server hostname or IP address. Default: @\"127.0.0.1\"@.
  , port         :: Word16
  -- ^ Server port. Default: @7687@.
  , scheme       :: Scheme
  -- ^ Authentication scheme. Default: 'None'.
  , use_tls      :: Bool
  -- ^ Whether to use TLS. Default: @True@.
  , versions     :: [Version]
  -- ^ BOLT protocol versions to negotiate (deduplicated and negotiated highest-first).
  , timeout      :: Int
  -- ^ Connection timeout in milliseconds. Default: @10000@.
  , routing      :: Routing
  -- ^ Routing configuration. Default: 'NoRouting'.
  , user_agent   :: UserAgent
  -- ^ User-agent string sent in HELLO.
  , queryLogger          :: Maybe (QueryLog -> QueryMeta -> IO ())
  -- ^ Optional callback fired after each query completes.
  , queryErrorLogger     :: Maybe (QueryErrorLog -> IO ())
  -- ^ Optional callback fired when a query raises an exception, right before
  -- the exception propagates. Default: 'Nothing'.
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
    , user_agent  = UserAgent{name = "bolty", version = T.pack (showVersion Paths_bolty.version)}
    , queryLogger         = Nothing
    , queryErrorLogger    = Nothing
    , notificationHandler = Nothing
    }

-- | A validated configuration ready for 'Database.Bolty.connect'. Created via 'Database.Bolty.validateConfig'.
type ValidatedConfig :: Type
data ValidatedConfig = ValidatedConfig
  { vcConfig    :: !Config
  -- ^ Underlying validated 'Config'.
  , vcVersions  :: ![Word32]
  -- ^ Encoded BOLT version words.
  , vcFetchSize :: !Int64
  -- ^ Maximum number of records per PULL batch. Default: 1000.
  }


-- | https://neo4j.com/docs/bolt/current/bolt/server-state/#server-states
type ServerState :: Type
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
  deriving stock (Show, Eq)


-- | An open connection to a Neo4j server. Obtain via 'Database.Bolty.connect'.
type Connection :: Type
data Connection = Connection
  { rawConnection        :: !NC.Connection
  , timeout_milliseconds :: !Int
  , version              :: Word32
  -- ^ Negotiated BOLT protocol version.
  , server_state         :: IORef ServerState
  , server_agent         :: Text
  -- ^ Server agent string from HELLO response.
  , connection_id        :: Text
  -- ^ Server-assigned connection ID.
  , lastActivity         :: IORef Word64
  -- ^ Monotonic nanosecond timestamp of last successful operation.
  -- Used by 'Database.Bolty.Pool.PingIfIdle' validation strategy to skip health checks
  -- on recently-used connections.
  , telemetry_enabled    :: Bool
  -- ^ Whether the server supports telemetry (from HELLO SUCCESS hints).
  , serverIdleTimeout    :: Maybe Int
  -- ^ Server-advertised idle timeout in seconds (from @connection.recv_timeout_seconds@ hint).
  -- 'Nothing' if the server didn't send this hint (introduced in Bolt 4.3).
  , queryLogger          :: Maybe (QueryLog -> QueryMeta -> IO ())
  -- ^ Optional callback fired after each query completes.
  , queryErrorLogger     :: Maybe (QueryErrorLog -> IO ())
  -- ^ Optional callback fired when a query fails, before the exception propagates.
  , notificationHandler  :: Maybe (Notification -> IO ())
  -- ^ Optional callback fired for each server notification.
  , fetchSize            :: Int64
  -- ^ Maximum number of records per PULL batch.
  , createdAt            :: Word64
  -- ^ Monotonic nanosecond timestamp when this connection was created.
  -- Used by the pool to enforce 'Database.Bolty.Pool.maxLifetime'.
  }


instance Exception Error

-- | Errors that can occur during BOLT communication.
type Error :: Type
data Error
  = TimeOut T.Text
  -- ^ A network operation timed out.
  | AuthentificationFailed
  -- ^ The server rejected the authentication credentials.
  | UnsupportedServerVersion Word32
  -- ^ No mutually supported BOLT version could be negotiated.
  | ResetFailed
  -- ^ A RESET message failed (connection is likely defunct).
  | CannotReadResponse T.Text
  -- ^ Failed to parse a response from the server.
  | ResponseErrorRecords
  -- ^ Received records when a non-record response was expected.
  | WrongMessageFormat T.Text
  -- ^ The server sent an unexpected message type.
  | ResponseErrorIgnored
  -- ^ The server sent an IGNORED response.
  | ResponseErrorFailure T.Text T.Text
  -- ^ A FAILURE response with Neo4j error code and message.
  | InvalidState ServerState T.Text
  -- ^ Attempted an operation in an invalid server state.
  | RoutingTableError T.Text
  -- ^ Failed to fetch or parse a routing table.
  deriving stock (Show)


-- | Username for authentication.
type Principal :: Type
type Principal = T.Text
-- | Password or token for authentication.
type Credentials :: Type
type Credentials = T.Text

-- | Authentication scheme for the HELLO handshake.
type Scheme :: Type
data Scheme
  = None
  -- ^ No authentication.
  | Basic !Principal !Credentials
  -- ^ Basic username\/password authentication.
  | Kerberos !Credentials
  -- ^ Kerberos authentication with a base64-encoded service ticket.
  | Bearer !Credentials
  -- ^ Bearer token authentication (e.g. SSO).
  deriving stock (Eq, Generic)


-- | Routing mode for cluster-aware connections.
type Routing :: Type
data Routing
  = NoRouting
  -- ^ Direct connection (no routing).
  | Routing
  -- ^ Use server-side routing with default settings.
  | RoutingSpec !T.Text !(H.HashMap T.Text T.Text)
  -- ^ Use server-side routing with explicit address and parameters.
  -- Arguments: advertised address (e.g. @\"core1:7687\"@), additional routing context parameters.
  deriving stock (Eq)

-- | Build the Bolt routing context dictionary for @HELLO@ and @ROUTE@ messages.
-- For 'RoutingSpec', the explicit @address@ argument always takes precedence
-- over any @\"address\"@ entry in the query-parameters map.
routingContextMap :: Routing -> H.HashMap T.Text Ps
routingContextMap NoRouting = H.empty
routingContextMap Routing   = H.empty
routingContextMap (RoutingSpec address params) =
  H.insert "address" (PsString address) (H.map PsString params)


-- | User-agent identifier sent to the server in the HELLO message.
type UserAgent :: Type
data UserAgent = UserAgent
  { name    :: !T.Text
  -- ^ Application name.
  , version :: !T.Text
  -- ^ Application version.
  }
  deriving stock (Eq)


-- | Check if an error is a transient Neo4j failure that can be retried.
-- Per the Neo4j driver specification, @Neo.TransientError.Transaction.Terminated@
-- and @Neo.TransientError.Transaction.LockClientStopped@ represent explicit
-- transaction termination or server-side timeout and are not retried.
isTransient :: Error -> Bool
isTransient (ResponseErrorFailure code _) =
  "Neo.TransientError." `T.isPrefixOf` code
  && code /= "Neo.TransientError.Transaction.Terminated"
  && code /= "Neo.TransientError.Transaction.LockClientStopped"
isTransient (RoutingTableError _) = True
isTransient _ = False

-- | Check if an error indicates stale routing information.
-- These errors mean the driver sent a request to the wrong or unavailable
-- server (e.g. a write to a read replica or a server stopping a database).
-- The routing table should be invalidated and the operation retried against
-- a fresh routing table.
isRoutingError :: Error -> Bool
isRoutingError (ResponseErrorFailure code _) =
     "Neo.ClientError.Cluster.NotALeader" `T.isPrefixOf` code
  || "Neo.ClientError.General.ForbiddenOnReadOnlyDatabase" `T.isPrefixOf` code
  || "Neo.TransientError.General.DatabaseUnavailable" `T.isPrefixOf` code
isRoutingError _ = False


-- | Encode authentication scheme fields as Bolt dictionary key\/value pairs
-- (shared by @HELLO@, @LOGON@, and the 'PackStream' instance for 'Scheme').
encodeSchemeFields :: Scheme -> [(T.Text, Ps)]
encodeSchemeFields None =
  [("scheme", PsString "none")]
encodeSchemeFields (Basic principal credentials) =
  [ ("scheme",      PsString "basic")
  , ("principal",   toPs principal)
  , ("credentials", toPs credentials)
  ]
encodeSchemeFields (Kerberos credentials) =
  [ ("scheme",      PsString "kerberos")
  , ("principal",   PsString "")
  , ("credentials", toPs credentials)
  ]
encodeSchemeFields (Bearer credentials) =
  [ ("scheme",      PsString "bearer")
  , ("credentials", toPs credentials)
  ]

-- | Decode authentication scheme fields from a Bolt dictionary
-- (shared by @HELLO@, @LOGON@, and the 'PackStream' instance for 'Scheme').
decodeSchemeFields :: T.Text -> H.HashMap T.Text Ps -> Result Scheme
decodeSchemeFields ctx m = do
  schemeTxt :: T.Text <- case H.lookup "scheme" m of
    Just s  -> fromPs s
    Nothing -> Error ("\"scheme\" not found in " <> ctx)
  case schemeTxt of
    "none"     -> pure None
    "kerberos" -> case H.lookup "credentials" m of
      Just c  -> Kerberos <$> fromPs c
      Nothing -> Error "\"credentials\" required for scheme \"kerberos\""
    "basic"    -> case (H.lookup "principal" m, H.lookup "credentials" m) of
      (Just p, Just c) -> Basic <$> fromPs p <*> fromPs c
      _                -> Error "\"principal\" and \"credentials\" required for scheme \"basic\""
    "bearer"   -> case H.lookup "credentials" m of
      Just c  -> Bearer <$> fromPs c
      Nothing -> Error "\"credentials\" required for scheme \"bearer\""
    _          -> Error $ "unknown scheme: " <> schemeTxt

instance PackStream Scheme where
  toPs = PsDictionary . H.fromList . encodeSchemeFields
  toBinary = toBinary . toPs
  fromPs = withDictionary "Scheme" (decodeSchemeFields "Scheme")

instance PackStream Routing where
  toPs NoRouting                          = PsDictionary H.empty
  toPs Routing                            = PsDictionary $ H.singleton "routing" $ PsDictionary H.empty
  toPs (RoutingSpec address query_params) =
    PsDictionary $ H.singleton "routing" $ PsDictionary $ routingContextMap (RoutingSpec address query_params)
  toBinary r = toBinary $ toPs r
  fromPs = withDictionary "Routing" f
    where
      f :: H.HashMap T.Text Ps -> Result Routing
      f m = case H.lookup "routing" m of
        Nothing
          | H.null m  -> pure NoRouting
          | otherwise -> Error "unexpected keys in Routing dictionary (missing \"routing\")"
        Just (PsDictionary r)
          | H.null r  -> pure Routing
          | otherwise ->
              case H.lookup "address" r of
                Nothing      -> Error "\"address\" not found in routing part"
                Just address -> do
                  address2 <- fromPs address
                  remainder <- traverse fromPs $ H.delete "address" r
                  pure $ RoutingSpec address2 remainder
        Just _ -> Error "\"routing\" field should be a dictionary"

instance PackStream UserAgent where
  toPs (UserAgent uaName uaVer) = toPs $ uaName <> "/" <> uaVer
  toBinary (UserAgent uaName uaVer) = putString $ uaName <> "/" <> uaVer
  fromPs = withString "UserAgent" f
    where
      f txt = case T.breakOn "/" txt of
        (uaName, rest)
          | Just uaVer <- T.stripPrefix "/" rest, not (T.null uaName), not (T.null uaVer) ->
              pure $ UserAgent uaName uaVer
        _ -> Error $ "Expected UserAgent in format \"name/version\", got: " <> txt
