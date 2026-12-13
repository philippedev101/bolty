-- | Haskell driver for Neo4j over the BOLT protocol (4.4-5.4).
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
--   let cfg = def { Bolt.'scheme' = Bolt.'Basic' \"neo4j\" \"password\" }
--   case Bolt.'validateConfig' cfg of
--     Failure errs -> print errs
--     Success vc   -> do
--       conn <- Bolt.'connect' vc
--       rows <- Bolt.'runBolt' conn $
--         Bolt.'queryWith' (Bolt.'field' \"n\" Bolt.'node') \"MATCH (n) RETURN n LIMIT 10\" mempty
--       print rows  -- Either DecodeError (Vector Node)
--       Bolt.'close' conn
-- @
--
-- === Explicit-decision & stat-gated transactions
--
-- Use 'withPoolTxOutcome' (or 'withTxOutcome', 'withRoutingTxOutcome',
-- 'withBoltTxOutcome') when a transaction must inspect rows or 'QueryStats'
-- before deciding to 'CommitTx' or 'RollbackTx', or when you must distinguish
-- a body failure from an ambiguous @COMMIT@ failure ('TxCommitUnconfirmed'):
--
-- @
-- outcome <- Bolt.'withPoolTxOutcome'
--   Bolt.'defaultTxConfig' { Bolt.'txMode' = Bolt.'ReadAccess' }
--   pool
--   $ \\conn -> do
--       (rs, meta) <- Bolt.'runBolt' conn $ Bolt.'queryResultMeta' cypher params
--       let decision = if maybe False Bolt.'hasAnyUpdates' (Bolt.'parsedStats' meta)
--                        then Bolt.'RollbackTx'
--                        else Bolt.'CommitTx'
--       pure ((rs, meta), decision)
-- @
module Database.Bolty
  ( -- * Configuration
    Config(..)
  , ValidatedConfig
  , validateConfig
  , Scheme(..)
  , Principal
  , Credentials
  , Routing(..)
  , UserAgent(..)
  , Version(..)
  , formatVersion
  , decodeVersion
  , encodeVersion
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
  , TxConfig(..)
  , defaultTxConfig
  , TxDecision(..)
  , TxOutcome(..)
  , withTransaction
  , withTransaction'
  , withReadTransaction
  , withReadTransaction'
  , withTxMode
  , withTxConfig
  , withTxOutcome
  , withPoolTxConfig
  , withPoolTxOutcome
  , withRetryTransaction
  , withRetryTransactionMode
  , withBoltTransaction
  , withBoltReadTransaction
  , withBoltTxMode
  , withBoltTxConfig
  , withBoltTxOutcome
    -- * Retry configuration
  , RetryConfig(..)
  , defaultRetryConfig
    -- * Error helpers
  , Error(..)
  , ServerState(..)
  , renderError
  , isTransient
  , isRoutingError
  , isRetryableException
    -- * Types
    -- | Value types are re-exported here by type name to avoid clashing
    -- record field names (such as @id@ and @type_@) on unqualified imports.
    -- Import "Database.Bolty.Value.Type" for constructors and record fields.
  , Bolt
      ( BoltNull
      , BoltBoolean
      , BoltInteger
      , BoltFloat
      , BoltBytes
      , BoltString
      , BoltList
      , BoltDictionary
      , BoltNode
      , BoltRelationship
      , BoltUnboundRelationship
      , BoltPath
      , BoltDate
      , BoltTime
      , BoltLocalTime
      , BoltDateTime
      , BoltDateTimeZoneId
      , BoltLocalDateTime
      , BoltDuration
      , BoltPoint2D
      , BoltPoint3D
      , BoltStructure
      )
  , mkBoltStructure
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
    -- * Bolt value extractors
  , asNull, asBool, asInt, asFloat, asBytes, asText
  , asList, asDict, asNode, asRelationship, asUnboundRelationship, asPath
  , asDate, asTime, asLocalTime, asDateTime, asDateTimeZoneId, asLocalDateTime
  , asDuration, asPoint2D, asPoint3D, asStructure
    -- * Query metadata
  , QueryMeta(..)
    -- * Connection pooling
  , BoltPool
  , bpRetryConfig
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
  , rpPoolConfig
  , rpRoutingDb
  , RoutingPoolConfig(..)
  , defaultRoutingPoolConfig
  , createRoutingPool
  , destroyRoutingPool
  , withRoutingConnection
  , acquireRoutingConnection
  , withRoutingTransaction
  , withRoutingTxConfig
  , withRoutingTxOutcome
  , invalidateRoutingTable
  , routingPoolCounters
  , getRoutingTable
    -- * Sessions
  , Session
  , SessionConfig(..)
  , defaultSessionConfig
  , BookmarkManager
  , newBookmarkManager
  , getBookmarks
  , updateBookmark
  , createSession
  , createRoutingSession
  , readTransaction
  , writeTransaction
  , withSessionTxConfig
  , withSessionTxOutcome
  , getLastBookmarks
    -- * Plan / Profile
  , PlanNode(..)
  , ProfileNode(..)
  , queryExplain
  , queryProfile
  , queryProfileWith
  , renderPlan
  , renderProfile
    -- * Query logging
  , QueryLog(..)
  , QueryErrorLog(..)
    -- * Notifications
  , Notification(..)
  , Severity(..)
  , Position(..)
    -- * Query statistics
  , QueryStats(..)
  , hasAnyUpdates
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
  , renderDecodeError
  , Decode(..)
  , RowDecoder(..)
  , FromBolt(..)
  , raw
  , failDecode
  , refine
  , refineRow
  , Database.Bolty.Decode.bool
  , Database.Bolty.Decode.int
  , int64
  , Database.Bolty.Decode.float
  , Database.Bolty.Decode.text
  , Database.Bolty.Decode.bytes
  , nullable, list, dict
  , Database.Bolty.Decode.uuid
  , utcTime, zonedTime, localDateTime, day, timeOfDay, offsetTime, dateTimeZoneId, duration
  , point2D, point3D
  , aesonValue
  , nodeProperty, nodePropertyOptional, Database.Bolty.Decode.nodeLabels, Database.Bolty.Decode.nodeProperties
  , Database.Bolty.Decode.node
  , Database.Bolty.Decode.relationship
  , Database.Bolty.Decode.path
  , column, field
  , decodeRow, decodeRows, decodeRowsEither
    -- * Result sets
  , ResultSet(..)
  , decodeResultSet
  , decodeResultSetEither
  , decodeHead
  , decodeHeadMaybe
    -- * PackStream re-exports
    -- | 'PackStreamError' is re-exported by type name (its constructors
    -- @TypeMismatch@ and @DecodeFailure@ share names with 'DecodeError').
    -- Import "Data.PackStream" to match on 'PackStreamError' constructors.
  , Tag
  , Ps
      ( PsNull
      , PsBoolean
      , PsInteger
      , PsFloat
      , PsBytes
      , PsString
      , PsList
      , PsDictionary
      , PsStructure
      )
  , PackStreamError
  , renderPackStreamError
    -- * Aeson interop
  , psToAeson
  , parsePs
  , propsToAeson
  , propsFromAeson
  , aesonToPsPlain
  , parsePsPlain
  , propsFromAesonPlain
  ) where

import           Database.Bolty.AccessMode         (AccessMode(..))
import           Database.Bolty.Aeson              (aesonToPsPlain, parsePs, parsePsPlain,
                                                    propsFromAeson, propsFromAesonPlain,
                                                    propsToAeson, psToAeson)
import           Database.Bolty.Connection         (queryPMetaIO, queryPWithFieldsIO, withTxConfig,
                                                    withTxMode, withTxOutcome)
import           Database.Bolty.Connection.Config  (validateConfig)
import qualified Database.Bolty.Connection.Pipe    as P
import           Database.Bolty.Connection.Pipe    (connectionAgent, connectionId,
                                                    connectionServerIdleTimeout,
                                                    connectionTelemetryEnabled, connectionVersion)
import           Database.Bolty.Connection.Type
import           Database.Bolty.Decode
import           Database.Bolty.Internal.Wire      (txConfigToBegin)
import           Database.Bolty.Logging            (QueryErrorLog(..), QueryLog(..))
import           Database.Bolty.Notification       (Notification(..), Position(..), Severity(..))
import           Database.Bolty.Plan               (PlanNode(..), ProfileNode(..), renderPlan,
                                                    renderProfile)
import           Database.Bolty.Pool
import           Database.Bolty.Record
import           Database.Bolty.ResultSet
import           Database.Bolty.Routing            (RoutingPool, RoutingPoolConfig(..),
                                                    acquireRoutingConnection, createRoutingPool,
                                                    defaultRoutingPoolConfig, destroyRoutingPool,
                                                    getRoutingTable, invalidateRoutingTable,
                                                    routingPoolCounters, rpPoolConfig, rpRoutingDb,
                                                    withRoutingConnection, withRoutingTransaction,
                                                    withRoutingTxConfig, withRoutingTxOutcome)
import           Database.Bolty.Session            (BookmarkManager, Session, SessionConfig(..),
                                                    createRoutingSession, createSession,
                                                    defaultSessionConfig, getBookmarks,
                                                    getLastBookmarks, newBookmarkManager,
                                                    readTransaction, updateBookmark,
                                                    withSessionTxConfig, withSessionTxOutcome,
                                                    writeTransaction)
import           Database.Bolty.Stats              (QueryStats(..), formatStatsLine, hasAnyUpdates)
import           Database.Bolty.Util               (ensureQueryPrefix)
import           Database.Bolty.Value.Type         (Bolt(..), Date, DateTime, DateTimeZoneId,
                                                    Duration, LocalDateTime, LocalTime, Node, Path,
                                                    Point2D, Point3D, Relationship, Time,
                                                    UnboundRelationship, asBool, asBytes, asDate,
                                                    asDateTime, asDateTimeZoneId, asDict,
                                                    asDuration, asFloat, asInt, asList,
                                                    asLocalDateTime, asLocalTime, asNode, asNull,
                                                    asPath, asPoint2D, asPoint3D, asRelationship,
                                                    asStructure, asText, asTime,
                                                    asUnboundRelationship, mkBoltStructure)

import qualified Control.Exception                 as E
import           Control.Exception                 (throwIO)
import           Control.Monad                     (void)
import qualified Control.Monad.Catch               as MC
import qualified Data.HashMap.Strict               as HM
import           Data.Kind                         (Type)
import           Data.PackStream                   (PackStreamError, Ps(..), Tag,
                                                    renderPackStreamError)
import           Data.Text                         (Text)
import qualified Data.Vector                       as V
import           Effectful                         (Dispatch(Static), DispatchOf, Eff, Effect, IOE,
                                                    liftIO, runEff, (:>))
import           Effectful.Dispatch.Static         (SideEffects(WithSideEffects), StaticRep,
                                                    evalStaticRep, getStaticRep, unsafeEff_)
import           GHC.Stack                         (HasCallStack)


-- | Connect to a Neo4j server using a validated configuration.
connect :: HasCallStack => ValidatedConfig -> IO Connection
connect = P.connect


-- | Close a connection to a Neo4j server.
close :: HasCallStack => Connection -> IO ()
close = P.close


-- | Reset the connection state after an error.
reset :: HasCallStack => Connection -> IO ()
reset = P.reset


-- | Check if a connection is alive by sending @RESET@.
-- Returns 'True' if healthy, 'False' otherwise.
ping :: Connection -> IO Bool
ping = P.ping


-- | Send @LOGON@ with credentials (Bolt 5.1+).
-- Transitions from @Authentication@ to @Ready@ state.
logon :: HasCallStack => Connection -> Scheme -> IO ()
logon = P.logon


-- | Send @LOGOFF@ (Bolt 5.1+).
-- Transitions from @Ready@ to @Authentication@ state.
logoff :: HasCallStack => Connection -> IO ()
logoff = P.logoff


-- | Send a @TELEMETRY@ message if the server supports it (Bolt 5.4+).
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
-- 'withBoltTxMode', 'withBoltTxConfig', 'withBoltTxOutcome') without requiring
-- arbitrary 'IOE' in their effect list, and cannot collide with a caller's own
-- @Reader Connection@ effect.
type Bolty :: Effect
type role Bolty phantom phantom
data Bolty :: Effect

type instance DispatchOf Bolty = 'Static 'WithSideEffects
newtype instance StaticRep Bolty = Bolty Connection

-- | Concrete convenience monad for running queries against a Neo4j connection:
-- carries 'Bolty' and 'IOE' so @liftIO@ and t'Control.Monad.Catch.MonadMask'
-- work out of the box.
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

withConnIO :: Bolty :> es => (Connection -> IO a) -> Eff es a
withConnIO f = do
  Bolty conn <- getStaticRep
  unsafeEff_ (f conn)


-- ---------------------------------------------------------------------------
-- Queries (Bolty / BoltM)
-- ---------------------------------------------------------------------------

-- | Run a Cypher query, decode each record using the 'FromBolt' instance, and
-- return the decoded rows or a 'DecodeError'. Pass 'mempty' for no parameters.
query :: forall a es. (Bolty :> es, FromBolt a, HasCallStack) => Text -> HM.HashMap Text Ps -> Eff es (Either DecodeError (V.Vector a))
query = queryWith rowDecoder

-- | Like 'query', but with an explicit 'RowDecoder'. Validates column names
-- once against the query's returned header vector (even when 0 rows match).
queryWith :: forall a es. (Bolty :> es, HasCallStack) => RowDecoder a -> Text -> HM.HashMap Text Ps -> Eff es (Either DecodeError (V.Vector a))
queryWith decoder cypher params = do
  (cols, recs) <- withConnIO $ \conn -> queryPWithFieldsIO conn cypher params
  pure $ decodeRows decoder cols recs

-- | Run a Cypher query and decode the first row using 'FromBolt', returning
-- @Left 'EmptyResultSet'@ when the query returns zero rows (after validating
-- column names). Decodes only row 0.
queryOne :: forall a es. (Bolty :> es, FromBolt a, HasCallStack) => Text -> HM.HashMap Text Ps -> Eff es (Either DecodeError a)
queryOne = queryOneWith rowDecoder

-- | Like 'queryOne', but with an explicit 'RowDecoder'.
queryOneWith :: forall a es. (Bolty :> es, HasCallStack) => RowDecoder a -> Text -> HM.HashMap Text Ps -> Eff es (Either DecodeError a)
queryOneWith decoder cypher params = do
  (cols, recs) <- withConnIO $ \conn -> queryPWithFieldsIO conn cypher params
  pure $ decodeHead decoder (ResultSet cols recs)

-- | Run a Cypher query and decode the first row using 'FromBolt', returning
-- @Right Nothing@ when the query returns zero rows (after validating column
-- names). Decodes only row 0.
queryMaybe :: forall a es. (Bolty :> es, FromBolt a, HasCallStack) => Text -> HM.HashMap Text Ps -> Eff es (Either DecodeError (Maybe a))
queryMaybe = queryMaybeWith rowDecoder

-- | Like 'queryMaybe', but with an explicit 'RowDecoder'.
queryMaybeWith :: forall a es. (Bolty :> es, HasCallStack) => RowDecoder a -> Text -> HM.HashMap Text Ps -> Eff es (Either DecodeError (Maybe a))
queryMaybeWith decoder cypher params = do
  (cols, recs) <- withConnIO $ \conn -> queryPWithFieldsIO conn cypher params
  pure $ decodeHeadMaybe decoder (ResultSet cols recs)

-- | Run a Cypher query and return a 'ResultSet' (field names + records).
queryResult :: (Bolty :> es, HasCallStack) => Text -> HM.HashMap Text Ps -> Eff es ResultSet
queryResult cypher params = do
  (fs, rs) <- withConnIO $ \conn -> queryPWithFieldsIO conn cypher params
  pure $ ResultSet fs rs

-- | Run a Cypher query, decode each record using 'FromBolt', and return the
-- decoded rows paired with server metadata ('QueryMeta').
queryMeta :: forall a es. (Bolty :> es, FromBolt a, HasCallStack) => Text -> HM.HashMap Text Ps -> Eff es (Either DecodeError (V.Vector a), QueryMeta)
queryMeta = queryMetaWith rowDecoder

-- | Like 'queryMeta', but with an explicit 'RowDecoder'.
queryMetaWith :: forall a es. (Bolty :> es, HasCallStack) => RowDecoder a -> Text -> HM.HashMap Text Ps -> Eff es (Either DecodeError (V.Vector a), QueryMeta)
queryMetaWith decoder cypher params = do
  (fs, rs, qi) <- withConnIO $ \conn -> queryPMetaIO conn cypher params
  pure (decodeRows decoder fs rs, qi)

-- | Run a Cypher query and return a 'ResultSet' paired with server metadata
-- ('QueryMeta').
queryResultMeta :: (Bolty :> es, HasCallStack) => Text -> HM.HashMap Text Ps -> Eff es (ResultSet, QueryMeta)
queryResultMeta cypher params = do
  (fs, rs, qi) <- withConnIO $ \conn -> queryPMetaIO conn cypher params
  pure (ResultSet fs rs, qi)


-- | Run a Cypher query for side effects only, discarding the result.
execute :: (Bolty :> es, HasCallStack) => Text -> HM.HashMap Text Ps -> Eff es ()
execute cypher params = void $ queryResult cypher params


-- | Run @EXPLAIN@ on a Cypher query, returning the query plan without executing it.
-- Avoids doubling the @EXPLAIN@ prefix if the query already begins with it.
queryExplain :: (Bolty :> es, HasCallStack) => Text -> HM.HashMap Text Ps -> Eff es (Maybe PlanNode)
queryExplain cypher params = do
  (_, meta) <- queryResultMeta (ensureQueryPrefix "EXPLAIN" cypher) params
  pure (parsedPlan meta)


-- | Run @PROFILE@ on a Cypher query, returning both decoded rows (via
-- 'FromBolt') and the profile tree with actual execution statistics.
-- Avoids doubling the @PROFILE@ prefix if the query already begins with it.
queryProfile :: forall a es. (Bolty :> es, FromBolt a, HasCallStack)
             => Text -> HM.HashMap Text Ps
             -> Eff es (Either DecodeError (V.Vector a), ProfileNode)
queryProfile = queryProfileWith rowDecoder


-- | Like 'queryProfile', but with an explicit 'RowDecoder'.
queryProfileWith :: forall a es. (Bolty :> es, HasCallStack)
                 => RowDecoder a -> Text -> HM.HashMap Text Ps
                 -> Eff es (Either DecodeError (V.Vector a), ProfileNode)
queryProfileWith decoder cypher params = do
  (result, meta) <- queryMetaWith decoder (ensureQueryPrefix "PROFILE" cypher) params
  case parsedProfile meta of
    Just prof -> pure (result, prof)
    Nothing   -> unsafeEff_ $ throwIO $ WrongMessageFormat "queryProfileWith: no profile in response"


-- ---------------------------------------------------------------------------
-- Transactions
-- ---------------------------------------------------------------------------

-- | Run an 'Eff' action inside an explicit transaction configured by 'TxConfig',
-- staying in any @'Bolty' :> es@ stack without requiring 'IOE'. Commits on
-- normal return and rolls back on runtime exceptions or monadic aborts.
withBoltTxConfig :: forall a es. (Bolty :> es, HasCallStack) => TxConfig -> Eff es a -> Eff es a
withBoltTxConfig txCfg action = do
  conn <- askConnection
  fst <$> MC.generalBracket
    (unsafeEff_ $ P.beginTx conn (txConfigToBegin txCfg))
    (\() exitCase -> unsafeEff_ $ case exitCase of
        MC.ExitCaseSuccess _   -> void (P.commitTx conn `E.onException` P.tryRollback conn)
        MC.ExitCaseException _ -> P.tryRollback conn
        MC.ExitCaseAbort       -> P.tryRollback conn)
    (\() -> action)


-- | Run an 'Eff' action inside an explicit-decision transaction configured by
-- 'TxConfig', returning 'TxOutcome'. Rolls back on 'RollbackTx', runtime
-- exceptions, or monadic aborts; propagates explicit server rejections
-- ('ResponseErrorFailure') and pre-send 'InvalidState' errors as exceptions;
-- surfaces genuinely ambiguous wire\/timeout @COMMIT@ failures as
-- 'TxCommitUnconfirmed' (marking the connection defunct).
withBoltTxOutcome :: forall a es. (Bolty :> es, HasCallStack) => TxConfig -> Eff es (a, TxDecision) -> Eff es (TxOutcome a)
withBoltTxOutcome txCfg action = do
  conn <- askConnection
  (_, mOutcome) <- MC.generalBracket
    (unsafeEff_ $ P.beginTx conn (txConfigToBegin txCfg))
    (\() exitCase -> unsafeEff_ $ case exitCase of
        MC.ExitCaseSuccess (val, decision) ->
          Just <$> P.finishTxOutcome conn id (\_ -> pure ()) val decision
        MC.ExitCaseException _ -> P.tryRollback conn >> pure Nothing
        MC.ExitCaseAbort       -> P.tryRollback conn >> pure Nothing)
    (\() -> action)
  case mOutcome of
    Just outcome -> pure outcome
    Nothing      -> unsafeEff_ $ throwIO $ WrongMessageFormat "withBoltTxOutcome: missing transaction outcome"


-- | Run an 'Eff' action inside an explicit transaction opened with the given
-- 'AccessMode', staying in @'Bolty' :> es@.
withBoltTxMode :: forall a es. (Bolty :> es, HasCallStack) => AccessMode -> Eff es a -> Eff es a
withBoltTxMode mode = withBoltTxConfig defaultTxConfig { txMode = mode }


-- | Run an 'Eff' action inside an explicit /write/ transaction.
withBoltTransaction :: forall a es. (Bolty :> es, HasCallStack) => Eff es a -> Eff es a
withBoltTransaction = withBoltTxMode WriteAccess


-- | Run an 'Eff' action inside an explicit /read/ transaction.
withBoltReadTransaction :: forall a es. (Bolty :> es, HasCallStack) => Eff es a -> Eff es a
withBoltReadTransaction = withBoltTxMode ReadAccess


-- | Run an action inside an explicit /write/ transaction. Commits on success
-- and rolls back on failure.
withTransaction :: HasCallStack => Connection -> (Connection -> IO a) -> IO a
withTransaction = withTxMode WriteAccess


-- | Run an action inside an explicit /read/ transaction.
--
-- The transaction is opened with 'ReadAccess': in cluster setups the server
-- routes to a follower, and direct write attempts are rejected upfront by
-- Neo4j 5+. For callers that also want post-hoc 'QueryStats' inspection and
-- deliberate rollback, use 'withTxOutcome' \/ 'withPoolTxOutcome' with
-- 'hasAnyUpdates'.
withReadTransaction :: HasCallStack => Connection -> (Connection -> IO a) -> IO a
withReadTransaction = withTxMode ReadAccess


-- | Run a transaction with automatic retry on transient failures using
-- exponential backoff.
withRetryTransaction :: HasCallStack
                     => RetryConfig -> Connection -> (Connection -> IO a) -> IO a
withRetryTransaction = withRetryTransactionMode WriteAccess


-- | Like 'withRetryTransaction' but parameterised on 'AccessMode'.
withRetryTransactionMode
  :: HasCallStack
  => AccessMode -> RetryConfig -> Connection -> (Connection -> IO a) -> IO a
withRetryTransactionMode mode rc conn action =
  retryTxLoop rc Nothing (withTxMode mode conn action)


-- | Convenience: acquire a pooled connection per attempt, run a retrying write
-- transaction, and release.
withTransaction' :: HasCallStack => BoltPool -> (Connection -> IO a) -> IO a
withTransaction' = withPoolTxConfig defaultTxConfig


-- | Convenience: acquire a pooled connection per attempt, run a retrying read
-- transaction, and release.
withReadTransaction' :: HasCallStack => BoltPool -> (Connection -> IO a) -> IO a
withReadTransaction' = withPoolTxConfig defaultTxConfig { txMode = ReadAccess }
