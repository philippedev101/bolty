-- | Haskell driver for Neo4j over the BOLT protocol (4.4+).
--
-- This is the main entry point for using bolty. It re-exports everything
-- needed to connect, run queries, manage transactions, and decode results.
--
-- @
-- import qualified Database.Bolty as Bolt
-- import           Data.Default   (def)
-- import           Validation     (Validation(..))
--
-- main :: IO ()
-- main = do
--   let cfg = def{ Bolt.'scheme' = Bolt.'Basic' \"neo4j\" \"password\" }
--   case Bolt.'validateConfig' cfg of
--     Failure errs -> print errs
--     Success vc   -> do
--       conn <- Bolt.'connect' vc
--       rows <- Bolt.'runBolt' conn $
--         Bolt.'queryWith' (Bolt.'field' \"n\" Bolt.'node') \"MATCH (n) RETURN n LIMIT 10\" mempty
--       print rows  -- Either DecodeError (Vector Node)
--       Bolt.'close' conn
-- @
module Database.Bolty
  ( -- * Configuration
    Config(..)
  , ValidatedConfig
  , validateConfig
  , Scheme(..)
  , Routing(..)
  , UserAgent(..)
  , Version(..)
    -- * Connection
  , Connection
  , connect
  , close
  , reset
  , ping
  , logon
  , logoff
  , connectionVersion
  , connectionAgent
  , connectionId
  , connectionTelemetryEnabled
  , connectionServerIdleTimeout
    -- * Telemetry
  , TelemetryApi(..)
  , sendTelemetry
    -- * Transactions
  , withTransaction
  , withTransaction'
  , withReadTransaction
  , withReadTransaction'
  , withTxMode
  , withRetryTransaction
  , withRetryTransactionMode
  , withBoltTransaction
  , withBoltReadTransaction
  , withBoltTxMode
    -- * Retry configuration
  , RetryConfig(..)
  , defaultRetryConfig
    -- * Error helpers
  , isTransient
  , isRoutingError
    -- * Types
    -- | Value types are re-exported here by type name to avoid clashing
    -- record field names (such as @id@ and @type_@) on unqualified imports.
    -- Import "Database.Bolty.Value.Type" for constructors and record fields.
  , Bolt(..)
  , Node
  , Relationship
  , UnboundRelationship
  , Path
  , Date
  , Time
  , LocalTime
  , DateTime
  , DateTimeZoneId
  , LocalDateTime
  , Duration
  , Point2D
  , Point3D
  , Record
  , lookupField
  , Error(..)
    -- * Bolt value extractors
  , asNull, asBool, asInt, asFloat, asBytes, asText
  , asList, asDict, asNode, asRelationship, asPath
    -- * Query metadata
  , QueryMeta(..)
    -- * Connection pooling
  , BoltPool
  , PoolConfig(..)
  , defaultPoolConfig
  , ValidationStrategy(..)
  , PoolCounters(..)
  , PoolEvent(..)
  , createPool
  , destroyPool
  , withConnection
  , CheckedOutConnection
  , cocConnection
  , acquireConnection
  , releaseConnection
  , releaseConnectionOnError
  , poolCounters
    -- * Routing
  , AccessMode(..)
  , RoutingTable(..)
  , RoutingPool
  , RoutingPoolConfig(..)
  , defaultRoutingPoolConfig
  , createRoutingPool
  , destroyRoutingPool
  , withRoutingConnection
  , acquireRoutingConnection
  , withRoutingTransaction
  , invalidateRoutingTable
  , routingPoolCounters
  , getRoutingTable
    -- * Sessions
  , Session
  , SessionConfig(..)
  , defaultSessionConfig
  , BookmarkManager
  , createSession
  , createRoutingSession
  , readTransaction
  , writeTransaction
  , getLastBookmarks
    -- * Plan / Profile
  , PlanNode(..)
  , ProfileNode(..)
  , queryExplain
  , queryProfile
  , renderPlan
    -- * Query logging
  , QueryLog(..)
  , QueryErrorLog(..)
    -- * Notifications
  , Notification(..)
  , Severity(..)
  , Position(..)
    -- * Query statistics
  , QueryStats(..)
  , formatStatsLine
    -- * Bolty effect & BoltM monad
  , Bolty
  , BoltM
  , runBolt
  , runBolty
  , askConnection
  , withBoltConnection
    -- * Queries
  , query
  , queryWith
  , queryOne
  , queryOneWith
  , queryMaybe
  , queryMaybeWith
  , queryResult
  , queryMeta
  , queryMetaWith
  , queryResultMeta
  , execute
    -- * Record decoding
  , DecodeError(..)
  , Decode(..)
  , RowDecoder(..)
  , FromBolt(..)
  , Database.Bolty.Decode.bool
  , Database.Bolty.Decode.int
  , int64
  , Database.Bolty.Decode.float
  , Database.Bolty.Decode.text
  , Database.Bolty.Decode.bytes
  , nullable, list, dict
  , Database.Bolty.Decode.uuid
  , utcTime, day, timeOfDay
  , aesonValue
  , nodeProperty, nodePropertyOptional, Database.Bolty.Decode.nodeLabels, Database.Bolty.Decode.nodeProperties
  , Database.Bolty.Decode.node
  , Database.Bolty.Decode.relationship
  , Database.Bolty.Decode.path
  , column, field
  , decodeRow, decodeRows
    -- * Result sets
  , ResultSet(..)
  , decodeResultSet
  , decodeHead
  , groupByField
    -- * PackStream re-exports
  , Ps(..)
    -- * Aeson interop
  , parsePs
  , psToAeson
  , propsToAeson
  , propsFromAeson
  ) where

import           Database.Bolty.AccessMode          (AccessMode(..))
import           Database.Bolty.Connection          (queryPMetaIO, queryPWithFieldsIO, withTxMode)
import           Database.Bolty.Connection.Config   (validateConfig)
import qualified Database.Bolty.Connection.Pipe     as P
import           Database.Bolty.Connection.Pipe     (connectionAgent, connectionId,
                                                     connectionServerIdleTimeout,
                                                     connectionTelemetryEnabled, connectionVersion)
import           Database.Bolty.Connection.Type
import           Database.Bolty.Connection.Version  (Version(..))
import           Database.Bolty.Decode
import           Database.Bolty.Logging             (QueryErrorLog(..), QueryLog(..))
import           Database.Bolty.Message.Request     (Begin(..), TelemetryApi(..))
import           Database.Bolty.Message.Response
import           Database.Bolty.Notification        (Notification(..), Position(..), Severity(..))
import           Database.Bolty.Plan                (PlanNode(..), ProfileNode(..), renderPlan)
import           Database.Bolty.Pool
import           Database.Bolty.Record
import           Database.Bolty.ResultSet
import           Database.Bolty.Routing             (RoutingPool, RoutingPoolConfig(..),
                                                     acquireRoutingConnection, createRoutingPool,
                                                     defaultRoutingPoolConfig, destroyRoutingPool,
                                                     getRoutingTable, invalidateRoutingTable,
                                                     routingPoolCounters, withRoutingConnection,
                                                     withRoutingTransaction)
import           Database.Bolty.Session             (BookmarkManager, Session, SessionConfig(..),
                                                     createRoutingSession, createSession,
                                                     defaultSessionConfig, getLastBookmarks,
                                                     readTransaction, writeTransaction)
import           Database.Bolty.Stats               (QueryStats(..), formatStatsLine)
import           Database.Bolty.Value.Type          (Bolt(..), Date, DateTime, DateTimeZoneId,
                                                     Duration, LocalDateTime, LocalTime, Node, Path,
                                                     Point2D, Point3D, Relationship, Time,
                                                     UnboundRelationship, asBool, asBytes, asDict,
                                                     asFloat, asInt, asList, asNode, asNull, asPath,
                                                     asRelationship, asText, parsePs,
                                                     propsFromAeson, propsToAeson, psToAeson)

import qualified Control.Exception                  as E
import           Control.Exception                  (throwIO)
import           Control.Monad                      (void)
import qualified Control.Monad.Catch                as MC
import qualified Data.HashMap.Lazy                  as H
import           Data.Kind                          (Type)
import           Data.PackStream.Ps                 (Ps(..))
import           Data.Text                          (Text)
import qualified Data.Vector                        as V
import           Effectful                          (Dispatch(Static), DispatchOf, Eff, Effect, IOE,
                                                     liftIO, runEff, (:>))
import           Effectful.Dispatch.Static          (SideEffects(WithSideEffects), StaticRep,
                                                     evalStaticRep, getStaticRep, unsafeEff_)
import           GHC.Stack                          (HasCallStack)


-- | Connect to a Neo4j server using a validated configuration.
connect :: HasCallStack => ValidatedConfig -> IO Connection
connect = P.connect


-- | Close a connection to a Neo4j server.
close :: HasCallStack => Connection -> IO ()
close = P.close


-- | Reset the connection state after an error.
reset :: HasCallStack => Connection -> IO ()
reset = P.reset


-- | Check if a connection is alive by sending RESET.
-- Returns True if healthy, False otherwise.
ping :: Connection -> IO Bool
ping = P.ping


-- | Send LOGON with credentials (Bolt 5.1+).
-- Transitions from Authentication to Ready state.
logon :: HasCallStack => Connection -> Scheme -> IO ()
logon = P.logon


-- | Send LOGOFF (Bolt 5.1+).
-- Transitions from Ready to Authentication state.
logoff :: HasCallStack => Connection -> IO ()
logoff = P.logoff


-- | Send a TELEMETRY message if the server supports it (Bolt 5.4+).
-- No-op if the server does not support telemetry.
sendTelemetry :: HasCallStack => Connection -> TelemetryApi -> IO ()
sendTelemetry = P.sendTelemetry


-- ---------------------------------------------------------------------------
-- Bolty effect & BoltM monad
-- ---------------------------------------------------------------------------

-- | Static-dispatch @effectful@ effect for running Neo4j queries and explicit
-- transactions against a 'Connection'.
--
-- Functions constrained by @'Bolty' :> es@ can execute Bolt queries and
-- transactions ('withBoltTransaction', 'withBoltReadTransaction',
-- 'withBoltTxMode') without requiring arbitrary 'IOE' in their effect list,
-- and cannot collide with a caller's own @Reader Connection@ effect.
--
-- @
-- createUser :: ('Bolty' :> es, State Int :> es) => Text -> 'Eff' es (Either 'DecodeError' Text)
-- createUser name = do
--   modify (+ 1)
--   'queryOneWith' ('field' \"name\" 'text') \"CREATE (u:User {name: $n}) RETURN u.name AS name\"
--     (H.singleton \"n\" (toPs name))
-- @
--
-- Discharge 'Bolty' inside any @'IOE' :> es@ stack with 'runBolty', or run a
-- standalone 'BoltM' action with 'runBolt'.
type Bolty :: Effect
type role Bolty phantom phantom
data Bolty :: Effect

type instance DispatchOf Bolty = 'Static 'WithSideEffects
newtype instance StaticRep Bolty = Bolty Connection

-- | Concrete convenience monad for running queries against a Neo4j connection:
-- carries 'Bolty' and 'IOE' so @liftIO@ and t'Control.Monad.Catch.MonadMask'
-- work out of the box.
--
-- Use 'runBolt' to execute a 'BoltM' action with a 'Connection', or 'runBolty'
-- to discharge just the 'Bolty' effect inside a larger 'Eff' stack.
type BoltM :: Type -> Type
type BoltM = Eff '[Bolty, IOE]

-- | Discharge the static 'Bolty' effect against a 'Connection' inside any
-- 'Eff' stack carrying 'IOE'.
runBolty :: IOE :> es => Connection -> Eff (Bolty ': es) a -> Eff es a
runBolty conn = evalStaticRep (Bolty conn)

-- | Run a standalone 'BoltM' action with a 'Connection'.
runBolt :: Connection -> BoltM a -> IO a
runBolt conn = runEff . runBolty conn

-- | Access the underlying 'Connection' inside any @'Bolty' :> es@ stack.
askConnection :: Bolty :> es => Eff es Connection
askConnection = do
  Bolty conn <- getStaticRep
  pure conn

-- | Run an arbitrary 'IO' action that needs the underlying 'Connection' inside
-- any @('Bolty' :> es, 'IOE' :> es)@ stack.
withBoltConnection :: forall a es. (Bolty :> es, IOE :> es) => (Connection -> IO a) -> Eff es a
withBoltConnection f = do
  conn <- askConnection
  liftIO (f conn)

-- | Internal helper for lifting vetted Bolt driver operations into @Bolty :> es@
-- without exposing arbitrary 'IO' to callers.
withConnIO :: Bolty :> es => (Connection -> IO a) -> Eff es a
withConnIO f = do
  Bolty conn <- getStaticRep
  unsafeEff_ (f conn)


-- ---------------------------------------------------------------------------
-- Queries (Bolty / BoltM)
-- ---------------------------------------------------------------------------

-- | Run a Cypher query, decode each record using the 'FromBolt' instance, and
-- return the decoded rows or a 'DecodeError'. Pass 'mempty' for no parameters.
query :: forall a es. (Bolty :> es, FromBolt a, HasCallStack) => Text -> H.HashMap Text Ps -> Eff es (Either DecodeError (V.Vector a))
query = queryWith rowDecoder

-- | Like 'query', but with an explicit 'RowDecoder' instead of using 'FromBolt'.
queryWith :: forall a es. (Bolty :> es, HasCallStack) => RowDecoder a -> Text -> H.HashMap Text Ps -> Eff es (Either DecodeError (V.Vector a))
queryWith decoder cypher params = do
  (cols, recs) <- withConnIO $ \conn -> queryPWithFieldsIO conn cypher params
  pure $ decodeRows decoder cols recs

-- | Run a Cypher query and decode the first row using 'FromBolt', returning
-- @Left 'EmptyResultSet'@ when the query returns zero rows. Decodes only row 0.
queryOne :: forall a es. (Bolty :> es, FromBolt a, HasCallStack) => Text -> H.HashMap Text Ps -> Eff es (Either DecodeError a)
queryOne = queryOneWith rowDecoder

-- | Like 'queryOne', but with an explicit 'RowDecoder'.
queryOneWith :: forall a es. (Bolty :> es, HasCallStack) => RowDecoder a -> Text -> H.HashMap Text Ps -> Eff es (Either DecodeError a)
queryOneWith decoder cypher params = do
  (cols, recs) <- withConnIO $ \conn -> queryPWithFieldsIO conn cypher params
  pure $ case recs V.!? 0 of
    Nothing  -> Left EmptyResultSet
    Just rec -> decodeRow decoder cols rec

-- | Run a Cypher query and decode the first row using 'FromBolt', returning
-- @Right Nothing@ when the query returns zero rows. Decodes only row 0.
queryMaybe :: forall a es. (Bolty :> es, FromBolt a, HasCallStack) => Text -> H.HashMap Text Ps -> Eff es (Either DecodeError (Maybe a))
queryMaybe = queryMaybeWith rowDecoder

-- | Like 'queryMaybe', but with an explicit 'RowDecoder'.
queryMaybeWith :: forall a es. (Bolty :> es, HasCallStack) => RowDecoder a -> Text -> H.HashMap Text Ps -> Eff es (Either DecodeError (Maybe a))
queryMaybeWith decoder cypher params = do
  (cols, recs) <- withConnIO $ \conn -> queryPWithFieldsIO conn cypher params
  pure $ case recs V.!? 0 of
    Nothing  -> Right Nothing
    Just rec -> Just <$> decodeRow decoder cols rec

-- | Run a Cypher query and return a 'ResultSet' (field names + records).
-- Use 'decodeResultSet' or 'groupByField' for multi-pass decoding.
-- Pass 'mempty' for no parameters.
queryResult :: (Bolty :> es, HasCallStack) => Text -> H.HashMap Text Ps -> Eff es ResultSet
queryResult cypher params = do
  (fs, rs) <- withConnIO $ \conn -> queryPWithFieldsIO conn cypher params
  pure $ ResultSet fs rs

-- | Run a Cypher query, decode each record using the 'FromBolt' instance, and
-- return the decoded rows paired with server metadata ('QueryMeta').
-- Pass 'mempty' for no parameters.
queryMeta :: forall a es. (Bolty :> es, FromBolt a, HasCallStack) => Text -> H.HashMap Text Ps -> Eff es (Either DecodeError (V.Vector a), QueryMeta)
queryMeta = queryMetaWith rowDecoder

-- | Like 'queryMeta', but with an explicit 'RowDecoder' instead of using 'FromBolt'.
queryMetaWith :: forall a es. (Bolty :> es, HasCallStack) => RowDecoder a -> Text -> H.HashMap Text Ps -> Eff es (Either DecodeError (V.Vector a), QueryMeta)
queryMetaWith decoder cypher params = do
  (fs, rs, qi) <- withConnIO $ \conn -> queryPMetaIO conn cypher params
  pure (decodeRows decoder fs rs, qi)

-- | Run a Cypher query and return a 'ResultSet' paired with server metadata
-- ('QueryMeta' - timing, statistics, notifications, plan\/profile).
-- Pass 'mempty' for no parameters.
queryResultMeta :: (Bolty :> es, HasCallStack) => Text -> H.HashMap Text Ps -> Eff es (ResultSet, QueryMeta)
queryResultMeta cypher params = do
  (fs, rs, qi) <- withConnIO $ \conn -> queryPMetaIO conn cypher params
  pure (ResultSet fs rs, qi)


-- | Run a Cypher query for side effects only, discarding the result.
-- Pass 'mempty' for no parameters.
execute :: (Bolty :> es, HasCallStack) => Text -> H.HashMap Text Ps -> Eff es ()
execute cypher params = void $ queryResult cypher params


-- | Run EXPLAIN on a Cypher query, returning the query plan without executing it.
queryExplain :: (Bolty :> es, HasCallStack) => Text -> H.HashMap Text Ps -> Eff es (Maybe PlanNode)
queryExplain cypher params = do
  (_, meta) <- queryResultMeta ("EXPLAIN " <> cypher) params
  pure (parsedPlan meta)


-- | Run PROFILE on a Cypher query, returning both decoded rows and the profile tree
-- with actual execution statistics (db hits, rows, timing, etc.).
queryProfile :: forall a es. (Bolty :> es, FromBolt a, HasCallStack)
             => Text -> H.HashMap Text Ps
             -> Eff es (Either DecodeError (V.Vector a), ProfileNode)
queryProfile cypher params = do
  (result, meta) <- queryMeta ("PROFILE " <> cypher) params
  case parsedProfile meta of
    Just prof -> pure (result, prof)
    Nothing   -> unsafeEff_ $ throwIO $ WrongMessageFormat "queryProfile: no profile in response"


-- | Run an 'Eff' action inside an explicit transaction opened with
-- the given 'AccessMode', staying in any @'Bolty' :> es@ stack without dropping
-- to plain 'IO' or requiring 'IOE'. Uses 'Control.Monad.Catch.generalBracket'
-- so the transaction lifecycle is async-exception safe, commits on normal
-- return, and rolls back on any exception or monadic abort (including
-- @Effectful.Error.Static.throwError@).
withBoltTxMode :: forall a es. (Bolty :> es, HasCallStack) => AccessMode -> Eff es a -> Eff es a
withBoltTxMode mode action = do
  conn <- askConnection
  fst <$> MC.generalBracket
    (unsafeEff_ $ P.beginTx conn (Begin V.empty Nothing H.empty mode Nothing Nothing))
    (\() exitCase -> unsafeEff_ $ case exitCase of
        MC.ExitCaseSuccess _   -> void (P.commitTx conn `E.onException` P.tryRollback conn)
        MC.ExitCaseException _ -> P.tryRollback conn
        MC.ExitCaseAbort       -> P.tryRollback conn)
    (\() -> action)


-- | Run an 'Eff' action inside an explicit /write/ transaction.
-- Equivalent to @'withBoltTxMode' 'WriteAccess'@.
withBoltTransaction :: forall a es. (Bolty :> es, HasCallStack) => Eff es a -> Eff es a
withBoltTransaction = withBoltTxMode WriteAccess


-- | Run an 'Eff' action inside an explicit /read/ transaction.
-- Equivalent to @'withBoltTxMode' 'ReadAccess'@.
withBoltReadTransaction :: forall a es. (Bolty :> es, HasCallStack) => Eff es a -> Eff es a
withBoltReadTransaction = withBoltTxMode ReadAccess


-- | Run an action inside an explicit /write/ transaction. Automatically
-- commits on success and rolls back on failure.
withTransaction :: HasCallStack => Connection -> (Connection -> IO a) -> IO a
withTransaction = withTxMode WriteAccess


-- | Run an action inside an explicit /read/ transaction. Automatically
-- commits on success and rolls back on failure.
--
-- The transaction is opened with 'ReadAccess': in cluster setups the
-- server routes to a follower, and any direct write attempt is rejected
-- upfront with an @AccessMode@ error (a Neo4j 5+ feature).
--
-- For an operator-tool variant that additionally inspects 'parsedStats'
-- post-hoc and reports a rollback as a typed outcome, see
-- "Database.Bolty.Guarded".
withReadTransaction :: HasCallStack => Connection -> (Connection -> IO a) -> IO a
withReadTransaction = withTxMode ReadAccess


-- | Run a transaction with automatic retry on transient failures.
-- Uses exponential backoff between retries.
withRetryTransaction :: HasCallStack
                     => RetryConfig -> Connection -> (Connection -> IO a) -> IO a
withRetryTransaction = withRetryTransactionMode WriteAccess


-- | Like 'withRetryTransaction' but parameterised on the 'AccessMode'
-- ('ReadAccess' or 'WriteAccess') for retrying explicit transactions on a
-- single 'Connection'. For pooled connections, see 'withTransaction'' and
-- 'withReadTransaction''.
withRetryTransactionMode
  :: HasCallStack
  => AccessMode -> RetryConfig -> Connection -> (Connection -> IO a) -> IO a
withRetryTransactionMode mode rc conn action =
  retryTxLoop rc Nothing (withTxMode mode conn action)


-- | Convenience: acquire a pooled connection per attempt, run a retrying write
-- transaction, and release. Re-acquires a fresh connection on retry so backoff
-- sleeps do not hold pool slots and broken connections are replaced.
withTransaction' :: HasCallStack => BoltPool -> (Connection -> IO a) -> IO a
withTransaction' pool =
  withPoolRetryTransaction WriteAccess (bpRetryConfig pool) pool


-- | Convenience: acquire a pooled connection per attempt, run a retrying read
-- transaction, and release.
withReadTransaction' :: HasCallStack => BoltPool -> (Connection -> IO a) -> IO a
withReadTransaction' pool =
  withPoolRetryTransaction ReadAccess (bpRetryConfig pool) pool

withPoolRetryTransaction
  :: HasCallStack
  => AccessMode -> RetryConfig -> BoltPool -> (Connection -> IO a) -> IO a
withPoolRetryTransaction mode rc pool action =
  retryTxLoop rc Nothing $
    withConnectionBeginTx pool
      (\conn -> P.beginTx conn (Begin V.empty Nothing H.empty mode Nothing Nothing))
      $ \restore conn -> do
          res <- restore (action conn) `E.onException` P.tryRollback conn
          _ <- P.commitTx conn `E.onException` P.tryRollback conn
          pure res
