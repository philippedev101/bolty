-- | Core public types for configuring connections, handling BOLT errors,
-- negotiating protocol versions, controlling explicit transactions, and
-- inspecting query metadata and routing tables.
--
-- All public types here are re-exported from "Database.Bolty".
module Database.Bolty.Types
  ( -- * Protocol version
    Version(..)
  , formatVersion
  , decodeVersion
  , encodeVersion
    -- * Connection configuration & authentication
  , Config(..)
  , Scheme(..)
  , Principal
  , Credentials
  , Routing(..)
  , UserAgent(..)
  , encodeSchemeFields
  , decodeSchemeFields
  , routingContextMap
    -- * Connection state & errors
  , ServerState(..)
  , Error(..)
  , renderError
  , isTransient
  , isRoutingError
    -- * Explicit transactions
  , TxConfig(..)
  , defaultTxConfig
  , TxDecision(..)
  , TxOutcome(..)
    -- * Telemetry, query metadata & routing tables
  , TelemetryApi(..)
  , QueryMeta(..)
  , RoutingTable(..)
  ) where

import           Control.Exception           (Exception(..), SomeException)
import           Data.Default                (Default(..))
import qualified Data.HashMap.Strict         as HM
import           Data.Int                    (Int64)
import           Data.Kind                   (Type)
import           Data.PackStream             (PackStream(..), PackStreamError(..), Ps(..),
                                              renderPackStreamError, withDictionary, withString)
import qualified Data.Text                   as T
import qualified Data.Vector                 as V
import           Data.Version                (showVersion)
import           Data.Word                   (Word16, Word32)
import           GHC.Generics                (Generic)
import qualified Paths_bolty

import           Database.Bolty.AccessMode   (AccessMode(..))
import           Database.Bolty.Logging      (QueryErrorLog, QueryLog)
import           Database.Bolty.Notification (Notification)
import           Database.Bolty.Plan         (PlanNode, ProfileNode)
import           Database.Bolty.Stats        (QueryStats)
import           Database.Bolty.Util         (showHexWord32)
import           Database.Bolty.Version      (Version(..), decodeVersion, encodeVersion,
                                              formatVersion)


-- ---------------------------------------------------------------------------
-- Query metadata & routing tables
-- ---------------------------------------------------------------------------

-- | Server metadata from a @PULL@ @SUCCESS@ response.
type QueryMeta :: Type
data QueryMeta = QueryMeta
  { bookmark            :: !(Maybe T.Text)
  -- ^ Bookmark after committing an auto-commit transaction (absent in explicit transactions).
  , t_last              :: {-# UNPACK #-} !Int64
  -- ^ Milliseconds until the last record was consumed on the server.
  , type_               :: !T.Text
  -- ^ Statement type: @\"r\"@ (read), @\"w\"@ (write), @\"rw\"@ (read-write), or @\"s\"@ (schema).
  , stats               :: !(Maybe Ps)
  -- ^ Raw server counter map, if present.
  , parsedStats         :: !(Maybe QueryStats)
  -- ^ Parsed statistics from 'stats'.
  , plan                :: !(Maybe Ps)
  -- ^ Raw @EXPLAIN@ plan map, if present.
  , profile             :: !(Maybe Ps)
  -- ^ Raw @PROFILE@ map, if present.
  , notifications       :: !(Maybe Ps)
  -- ^ Raw notification list, if present.
  , parsedNotifications :: !(V.Vector Notification)
  -- ^ Parsed notifications from 'notifications'.
  , parsedPlan          :: !(Maybe PlanNode)
  -- ^ Parsed plan tree from 'plan'.
  , parsedProfile       :: !(Maybe ProfileNode)
  -- ^ Parsed profile tree from 'profile'.
  , db                  :: !T.Text
  -- ^ Database name where the query executed (Bolt 4.0+).
  }
  deriving stock (Show)

-- | A parsed routing table returned by the @ROUTE@ message.
type RoutingTable :: Type
data RoutingTable = RoutingTable
  { ttl     :: {-# UNPACK #-} !Int64
  -- ^ Seconds to cache this routing table.
  , db      :: !T.Text
  -- ^ Database name this routing table is for.
  , routers :: !(V.Vector T.Text)
  -- ^ @\"host:port\"@ addresses for @ROUTE@ role.
  , readers :: !(V.Vector T.Text)
  -- ^ @\"host:port\"@ addresses for @READ@ role.
  , writers :: !(V.Vector T.Text)
  -- ^ @\"host:port\"@ addresses for @WRITE@ role.
  }
  deriving stock (Show, Eq)

-- | Telemetry API type indicators (Bolt 5.4+).
type TelemetryApi :: Type
data TelemetryApi
  = ManagedTransactions
  | ExplicitTransactions
  | ImplicitTransactions
  | ExecuteQuery
  deriving stock (Show, Eq)


-- ---------------------------------------------------------------------------
-- Configuration & authentication
-- ---------------------------------------------------------------------------

-- | Connection configuration. Use 'Data.Default.def' for sensible defaults and
-- override the fields you need. Must be validated with 'Database.Bolty.validateConfig'
-- before use.
type Config :: Type
data Config = Config
  { host                :: !T.Text
  -- ^ Server hostname or IP address. Default: @\"127.0.0.1\"@.
  , port                :: {-# UNPACK #-} !Word16
  -- ^ Server port. Default: @7687@.
  , scheme              :: !Scheme
  -- ^ Authentication scheme. Default: 'None'.
  , use_tls             :: !Bool
  -- ^ Whether to use TLS. Default: @True@.
  , versions            :: ![Version]
  -- ^ BOLT protocol versions to negotiate (deduplicated and negotiated highest-first).
  , timeout             :: {-# UNPACK #-} !Int
  -- ^ Connection timeout in milliseconds. Default: @10000@.
  , routing             :: !Routing
  -- ^ Routing configuration. Default: 'NoRouting'.
  , user_agent          :: !UserAgent
  -- ^ User-agent string sent in @HELLO@.
  , queryLogger         :: !(Maybe (QueryLog -> QueryMeta -> IO ()))
  -- ^ Optional callback fired after each query completes. Synchronous callback
  -- exceptions are swallowed; asynchronous exceptions propagate.
  , queryErrorLogger    :: !(Maybe (QueryErrorLog -> IO ()))
  -- ^ Optional callback fired when a query raises an exception, right before
  -- the exception propagates. Synchronous callback exceptions are swallowed;
  -- asynchronous exceptions propagate. Default: 'Nothing'.
  , notificationHandler :: !(Maybe (Notification -> IO ()))
  -- ^ Optional callback fired for each server notification (warnings, hints,
  -- deprecations). Synchronous callback exceptions are swallowed; asynchronous
  -- exceptions propagate.
  }

instance Default Config where
  def = Config
    { host        = "127.0.0.1"
    , port        = 7687
    , scheme      = None
    , use_tls     = True
    , versions    = [ Version { major = 5, minor = 4 }
                    , Version { major = 5, minor = 3 }
                    , Version { major = 5, minor = 2 }
                    , Version { major = 5, minor = 1 }
                    , Version { major = 5, minor = 0 }
                    , Version { major = 4, minor = 4 }
                    ]
    , timeout     = 10_000
    , routing     = NoRouting
    , user_agent  = UserAgent { name = "bolty", version = T.pack (showVersion Paths_bolty.version) }
    , queryLogger         = Nothing
    , queryErrorLogger    = Nothing
    , notificationHandler = Nothing
    }


-- | Bolt connection state machine states
-- (<https://neo4j.com/docs/bolt/current/bolt/server-state/#server-states>).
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


-- | Errors that can occur during BOLT communication.
type Error :: Type
data Error
  = TimeOut !T.Text
  -- ^ A network operation timed out.
  | AuthentificationFailed
  -- ^ The server rejected the authentication credentials.
  | UnsupportedServerVersion {-# UNPACK #-} !Word32
  -- ^ No mutually supported BOLT version could be negotiated (raw server word).
  | ResetFailed
  -- ^ A @RESET@ message failed (connection is defunct).
  | CannotReadResponse !PackStreamError
  -- ^ Failed to decode a PackStream response frame from the server.
  | ResponseErrorRecords
  -- ^ Received records when a non-record response was expected.
  | WrongMessageFormat !T.Text
  -- ^ The server sent an unexpected message type or invalid metadata, or an
  -- invalid client parameter was supplied.
  | ResponseErrorIgnored
  -- ^ The server sent an @IGNORED@ response.
  | ResponseErrorFailure !T.Text !T.Text
  -- ^ A @FAILURE@ response with Neo4j error code and message.
  | InvalidState !ServerState !T.Text
  -- ^ Attempted an operation in an invalid server state.
  | RoutingTableError !T.Text
  -- ^ Failed to fetch or parse a routing table.
  deriving stock (Show, Eq)

instance Exception Error where
  displayException = T.unpack . renderError

-- | Render an 'Error' as concise human-readable t'Data.Text.Text'.
renderError :: Error -> T.Text
renderError = \case
  TimeOut what                  -> "Bolt timeout while " <> what
  AuthentificationFailed        -> "Bolt authentication failed"
  UnsupportedServerVersion word -> "Unsupported Bolt server version: " <> showHexWord32 word
  ResetFailed                   -> "Bolt RESET failed (connection defunct)"
  CannotReadResponse psErr      -> "Cannot read Bolt response: " <> renderPackStreamError psErr
  ResponseErrorRecords          -> "Unexpected Bolt RECORD response"
  WrongMessageFormat msg        -> "Bolt message format error: " <> msg
  ResponseErrorIgnored          -> "Bolt server responded with IGNORED"
  ResponseErrorFailure code msg -> code <> ": " <> msg
  InvalidState st op            -> "Invalid Bolt state " <> T.pack (show st) <> " for " <> op
  RoutingTableError msg         -> "Bolt routing table error: " <> msg


-- | Explicit transaction options passed to Bolt @BEGIN@ (Bolt 4.4-5.4).
type TxConfig :: Type
data TxConfig = TxConfig
  { txMode      :: !AccessMode
  -- ^ Read or write access mode. Default: 'WriteAccess'.
  , txTimeout   :: !(Maybe Int64)
  -- ^ Optional server-side transaction timeout in milliseconds.
  , txMetadata  :: !(HM.HashMap T.Text Ps)
  -- ^ Optional transaction metadata map visible in Neo4j query\/transaction monitoring.
  , txBookmarks :: !(V.Vector T.Text)
  -- ^ Causal consistency bookmarks to wait for before starting the transaction.
  , txDatabase  :: !(Maybe T.Text)
  -- ^ Optional target database name ('Nothing' = server default).
  , txImpUser   :: !(Maybe T.Text)
  -- ^ Optional impersonated user (Bolt 4.4+).
  }
  deriving stock (Show, Eq)

-- | Default 'TxConfig': 'WriteAccess', no timeout, empty metadata and
-- bookmarks, server default database, no impersonation.
defaultTxConfig :: TxConfig
defaultTxConfig = TxConfig
  { txMode      = WriteAccess
  , txTimeout   = Nothing
  , txMetadata  = HM.empty
  , txBookmarks = V.empty
  , txDatabase  = Nothing
  , txImpUser   = Nothing
  }

-- | Caller decision returned from an explicit-decision transaction callback.
type TxDecision :: Type
data TxDecision
  = CommitTx
  -- ^ Commit the open transaction.
  | RollbackTx
  -- ^ Roll back the open transaction cleanly so the connection returns to
  -- 'Ready' state.
  deriving stock (Show, Eq, Ord, Enum, Bounded)

-- | Outcome of an explicit-decision transaction ('Database.Bolty.withTxOutcome',
-- 'Database.Bolty.withPoolTxOutcome', 'Database.Bolty.withRoutingTxOutcome',
-- 'Database.Bolty.withSessionTxOutcome', 'Database.Bolty.withBoltTxOutcome',
-- 'Database.Bolty.Mtl.withTxOutcomeMtl').
--
-- Distinguishes a clean commit, a deliberate rollback, and a genuinely
-- ambiguous @COMMIT@ failure where the transaction body succeeded and produced
-- @a@, @COMMIT@ was sent on the wire and failed without a definitive server
-- @SUCCESS@ or @FAILURE@ (for example 'TimeOut', t'Control.Exception.IOException',
-- or 'CannotReadResponse'), and the connection has been marked defunct so
-- callers never blindly retry non-idempotent writes.
--
-- Explicit server rejections ('ResponseErrorFailure', 'ResponseErrorIgnored')
-- and pre-send state mismatches ('InvalidState') propagate as exceptions
-- instead of 'TxCommitUnconfirmed', because the server definitely did not
-- commit and the connection can recover cleanly to 'Ready'.
type TxOutcome :: Type -> Type
type role TxOutcome representational
data TxOutcome a
  = TxCommitted !a !(Maybe T.Text)
  -- ^ Transaction committed cleanly; carries the action result and any
  -- server-returned bookmark.
  | TxRolledBack !a
  -- ^ Action chose 'RollbackTx' and the transaction was rolled back cleanly.
  | TxCommitUnconfirmed !a !SomeException
  -- ^ Action chose 'CommitTx' and produced @a@, but @COMMIT@ failed on the wire
  -- without a definitive @SUCCESS@ or @FAILURE@ response. The connection was
  -- marked defunct (and discarded if pooled) because the server may or may not
  -- have committed.
  deriving stock (Show)


-- | Username for authentication.
type Principal :: Type
type Principal = T.Text

-- | Password or token for authentication.
type Credentials :: Type
type Credentials = T.Text

-- | Authentication scheme for the @HELLO@\/@LOGON@ handshake.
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
  | RoutingSpec !T.Text !(HM.HashMap T.Text T.Text)
  -- ^ Use server-side routing with explicit address and parameters.
  -- Arguments: advertised address (e.g. @\"core1:7687\"@), additional routing context parameters.
  deriving stock (Eq)

-- | Build the Bolt routing context dictionary for @HELLO@ and @ROUTE@ messages.
-- For 'RoutingSpec', the explicit @address@ argument always takes precedence
-- over any @\"address\"@ entry in the query-parameters map.
routingContextMap :: Routing -> HM.HashMap T.Text Ps
routingContextMap NoRouting = HM.empty
routingContextMap Routing   = HM.empty
routingContextMap (RoutingSpec address params) =
  HM.insert "address" (PsString address) (HM.map PsString params)


-- | User-agent identifier sent to the server in the @HELLO@ message.
type UserAgent :: Type
data UserAgent = UserAgent
  { name    :: !T.Text
  -- ^ Application name.
  , version :: !T.Text
  -- ^ Application version.
  }
  deriving stock (Eq, Show)


-- | Check if an 'Error' is a transient Neo4j failure that can be retried.
-- Per the Neo4j driver specification, @Neo.TransientError.Transaction.Terminated@
-- and @Neo.TransientError.Transaction.LockClientStopped@ represent explicit
-- transaction termination or server-side timeout and are not retried.
isTransient :: Error -> Bool
isTransient (ResponseErrorFailure code _) =
  "Neo.TransientError." `T.isPrefixOf` code
  && code /= "Neo.TransientError.Transaction.Terminated"
  && code /= "Neo.TransientError.Transaction.LockClientStopped"
isTransient (RoutingTableError _) = True
isTransient _                     = False

-- | Check if an 'Error' indicates stale routing information.
-- These errors mean the driver sent a request to the wrong or unavailable
-- server (e.g. a write to a read replica or a server stopping a database).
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
decodeSchemeFields :: T.Text -> HM.HashMap T.Text Ps -> Either PackStreamError Scheme
decodeSchemeFields ctx m = do
  schemeTxt :: T.Text <- case HM.lookup "scheme" m of
    Just s  -> fromPs s
    Nothing -> Left $ MissingKey ("scheme (" <> ctx <> ")")
  case schemeTxt of
    "none"     -> Right None
    "kerberos" -> case HM.lookup "credentials" m of
      Just c  -> Kerberos <$> fromPs c
      Nothing -> Left $ DecodeFailure "\"credentials\" required for scheme \"kerberos\""
    "basic"    -> case (HM.lookup "principal" m, HM.lookup "credentials" m) of
      (Just p, Just c) -> Basic <$> fromPs p <*> fromPs c
      _                -> Left $ DecodeFailure "\"principal\" and \"credentials\" required for scheme \"basic\""
    "bearer"   -> case HM.lookup "credentials" m of
      Just c  -> Bearer <$> fromPs c
      Nothing -> Left $ DecodeFailure "\"credentials\" required for scheme \"bearer\""
    _          -> Left $ DecodeFailure ("unknown scheme: " <> schemeTxt)

instance PackStream Scheme where
  toPs   = PsDictionary . HM.fromList . encodeSchemeFields
  fromPs = withDictionary "Scheme" (decodeSchemeFields "Scheme")

instance PackStream Routing where
  toPs NoRouting                          = PsDictionary HM.empty
  toPs Routing                            = PsDictionary $ HM.singleton "routing" $ PsDictionary HM.empty
  toPs (RoutingSpec address query_params) =
    PsDictionary $ HM.singleton "routing" $ PsDictionary $ routingContextMap (RoutingSpec address query_params)
  fromPs = withDictionary "Routing" f
    where
      f :: HM.HashMap T.Text Ps -> Either PackStreamError Routing
      f m = case HM.lookup "routing" m of
        Nothing
          | HM.null m -> Right NoRouting
          | otherwise -> Left $ DecodeFailure "unexpected keys in Routing dictionary (missing \"routing\")"
        Just _
          | HM.size m /= 1 -> Left $ DecodeFailure "unexpected extra keys alongside \"routing\" in Routing dictionary"
        Just (PsDictionary r)
          | HM.null r -> Right Routing
          | otherwise ->
              case HM.lookup "address" r of
                Nothing      -> Left $ MissingKey "address"
                Just address -> do
                  address2  <- fromPs address
                  remainder <- traverse fromPs $ HM.delete "address" r
                  Right $ RoutingSpec address2 remainder
        Just _ -> Left $ DecodeFailure "\"routing\" field should be a dictionary"

instance PackStream UserAgent where
  toPs (UserAgent uaName uaVer)      = toPs (uaName <> "/" <> uaVer)
  toBuilder (UserAgent uaName uaVer) = toBuilder (uaName <> "/" <> uaVer)
  fromPs = withString "UserAgent" $ \txt ->
    case T.breakOn "/" txt of
      (uaName, rest)
        | Just uaVer <- T.stripPrefix "/" rest, not (T.null uaName), not (T.null uaVer) ->
            Right $ UserAgent uaName uaVer
      _ -> Left $ DecodeFailure ("Expected UserAgent in format \"name/version\", got: " <> txt)
