# bolty

Native Haskell driver for [Neo4j](https://neo4j.com/) using the BOLT protocol (versions 4.4 through 5.4).

## Features

- **Static-dispatch `effectful` API** (`Bolty :> es`, `BoltM`, `runBolty`) plus a full `Database.Bolty.Mtl` shim for `mtl` / `transformers` stacks
- **Connection pooling** with configurable idle timeout, max lifetime, health checks, validation strategies, and live counters
- **Cluster routing** - automatic server discovery, read/write splitting, and leader failover for Neo4j causal clusters
- **Sessions** with bookmark-based causal consistency across transactions
- **Transactions** with automatic retry on transient errors (exponential backoff) and guarded read-only / confirmed-write helpers (`Database.Bolty.Guarded`)
- **Type-safe record decoding** - composable `Decode` / `RowDecoder` combinators, `FromBolt`, and single-row helpers (`queryOne`, `queryMaybe`)
- **All Neo4j types** - nodes, relationships, paths, temporal (date, time, datetime, duration), spatial (point2D, point3D), and `aeson` JSON interop
- **Query metadata & observability** - server timing, query statistics, notifications, EXPLAIN/PROFILE plans, query/error/pool event hooks
- **TLS support** via `crypton-connection`
- **Multi-auth** - basic, bearer token, and Kerberos schemes, plus LOGON/LOGOFF for Bolt 5.1+

## Quick start

```haskell
import           Control.Exception (bracket)
import           Data.Default      (def)
import qualified Database.Bolty    as Bolt
import           Validation        (Validation(..))

main :: IO ()
main = do
  let cfg = def { Bolt.scheme = Bolt.Basic "neo4j" "password", Bolt.use_tls = False }
  case Bolt.validateConfig cfg of
    Failure errs -> print errs
    Success vc   -> bracket (Bolt.connect vc) Bolt.close $ \conn -> do
      result <- Bolt.runBolt conn $
        Bolt.queryOneWith (Bolt.field "greeting" Bolt.text) "RETURN 'hello' AS greeting" mempty
      print result  -- Right "hello"
```

## Configuration

Use `Data.Default.def` for sensible defaults and override what you need. The config must be validated before use:

```haskell
import Data.Default (def)

cfg = def
  { host    = "db.example.com"
  , port    = 7687
  , scheme  = Basic "neo4j" "s3cret"
  , use_tls = True
  , timeout = 5000  -- ms (shared deadline for DNS + connect, and per-operation wire timeout)
  }

case validateConfig cfg of
  Failure errs -> error (show errs)
  Success vc   -> bracket (connect vc) close $ \conn -> ...
```

Default config: `127.0.0.1:7687`, no auth, TLS on, 10s timeout, BOLT 5.4 down to 4.4. Timeouts throw a structured `TimeOut` (`Error`).

### Authentication schemes

```haskell
None                          -- no auth
Basic "user" "pass"           -- username/password
Bearer "jwt-token"            -- SSO / JWT token
Kerberos "base64-ticket"      -- Kerberos service ticket
```

## The `Bolty` effect (`effectful`) and `Database.Bolty.Mtl`

Queries run in any `effectful` stack with the static-dispatch `Bolty` effect (`Bolty :> es`). You do not need `IOE :> es` in your business logic functions, so query code stays cleanly constrained to database operations and composes with other `effectful` effects such as `State`, `Error`, or logging:

```haskell
import qualified Data.HashMap.Lazy             as H
import           Data.PackStream.Ps            (toPs)
import           Data.Text                     (Text)
import           Database.Bolty
import           Effectful                     (Eff, runEff, (:>))
import           Effectful.State.Static.Local  (State, evalState, modify)

createUsers :: (Bolty :> es, State Int :> es) => [Text] -> Eff es ()
createUsers names = withBoltTransaction $
  mapM_ (\n -> do
    execute "CREATE (:Person {name: $name})" (H.singleton "name" (toPs n))
    modify @Int (+ 1)) names

runWithConn :: Connection -> [Text] -> IO ()
runWithConn conn names =
  runEff . evalState (0 :: Int) . runBolty conn $ createUsers names
```

For standalone scripts or small services, `BoltM = Eff '[Bolty, IOE]` and `runBolt` discharge everything in one call:

```haskell
runBolty :: IOE :> es => Connection -> Eff (Bolty ': es) a -> Eff es a
runBolt  :: Connection -> BoltM a -> IO a
```

### `mtl` / `transformers` applications (`Database.Bolty.Mtl`)

If your application uses `mtl` instead of `effectful`, import `Database.Bolty.Mtl` for `BoltMtl` (`runBoltMtl`), `(MonadIO m, MonadReader Connection m)` query wrappers (`query`, `queryWith`, `queryOne`, `queryMaybe`, `execute`, etc.), and `(MonadIO m, MonadReader Connection m, MonadMask m)` transaction helpers (`withTransactionMtl`, `withReadTransactionMtl`, `withTxModeMtl`):

```haskell
import qualified Data.HashMap.Lazy   as H
import           Data.PackStream.Ps  (toPs)
import           Data.Text           (Text)
import           Database.Bolty      (Connection, DecodeError, field, text)
import qualified Database.Bolty.Mtl  as BoltMtl

createAndFetch :: Connection -> IO (Either DecodeError (Maybe Text))
createAndFetch conn = BoltMtl.runBoltMtl conn $
  BoltMtl.withTransactionMtl $ do
    BoltMtl.execute "CREATE (:Person {name: $n})" (H.singleton "n" (toPs ("Alice" :: Text)))
    BoltMtl.queryMaybeWith (field "name" text)
      "MATCH (p:Person {name: 'Alice'}) RETURN p.name AS name" mempty
```

### Running queries

```haskell
-- Auto-decode all rows via FromBolt
query          :: forall a es. (Bolty :> es, FromBolt a) => Text -> HashMap Text Ps -> Eff es (Either DecodeError (Vector a))
queryWith      :: forall a es. Bolty :> es => RowDecoder a -> Text -> HashMap Text Ps -> Eff es (Either DecodeError (Vector a))

-- Single-row helpers (O(1) decode of row 0 only; queryOne fails with EmptyResultSet on 0 rows)
queryOne       :: forall a es. (Bolty :> es, FromBolt a) => Text -> HashMap Text Ps -> Eff es (Either DecodeError a)
queryOneWith   :: forall a es. Bolty :> es => RowDecoder a -> Text -> HashMap Text Ps -> Eff es (Either DecodeError a)
queryMaybe     :: forall a es. (Bolty :> es, FromBolt a) => Text -> HashMap Text Ps -> Eff es (Either DecodeError (Maybe a))
queryMaybeWith :: forall a es. Bolty :> es => RowDecoder a -> Text -> HashMap Text Ps -> Eff es (Either DecodeError (Maybe a))

-- Raw result set (field names + records)
queryResult :: Bolty :> es => Text -> HashMap Text Ps -> Eff es ResultSet

-- Side-effects only, discard results
execute :: Bolty :> es => Text -> HashMap Text Ps -> Eff es ()

-- Explicit transactions staying in Eff es (no IOE :> es required)
withBoltTransaction     :: forall a es. Bolty :> es => Eff es a -> Eff es a
withBoltReadTransaction :: forall a es. Bolty :> es => Eff es a -> Eff es a
withBoltTxMode          :: forall a es. Bolty :> es => AccessMode -> Eff es a -> Eff es a
```

Pass `mempty` for no parameters.

### Parameters

Use `Data.PackStream.Ps.toPs` (or `Ps` constructors directly) to build parameter maps:

```haskell
import qualified Data.HashMap.Lazy  as H
import           Data.Int           (Int64)
import           Data.PackStream.Ps (toPs)
import           Data.Text          (Text)

queryWith decoder
  "MATCH (p:Person) WHERE p.age > $minAge AND p.city = $city RETURN p.name AS name"
  (H.fromList [("minAge", toPs (21 :: Int64)), ("city", toPs ("Amsterdam" :: Text))])
```

## Record decoding

bolty provides composable, type-safe decoders. A `Decode a` extracts a single value from a `Bolt` cell; a `RowDecoder a` maps column names to decoders for a full row.

### Primitive decoders

```haskell
bool   :: Decode Bool
int    :: Decode PSInteger
int64  :: Decode Int64
float  :: Decode Double
text   :: Decode Text
bytes  :: Decode ByteString
```

### Combining with RowDecoder

```haskell
data Person = Person { pName :: Text, pAge :: Int64 }

personDecoder :: RowDecoder Person
personDecoder = Person
  <$> field "name" text
  <*> field "age"  int64

result <- runBolt conn $
  queryWith personDecoder "MATCH (p:Person) RETURN p.name AS name, p.age AS age" mempty
```

### Single-row lookups

Use `queryOneWith` when a query must return a row (returning `Left EmptyResultSet` if empty), or `queryMaybeWith` for optional lookups:

```haskell
mPerson <- runBolt conn $
  queryMaybeWith personDecoder
    "MATCH (p:Person {name: $n}) RETURN p.name AS name, p.age AS age"
    (H.singleton "n" (toPs ("Alice" :: Text)))

count <- runBolt conn $
  queryOneWith (field "n" int64) "MATCH (p:Person) RETURN count(p) AS n" mempty
```

### Node property decoders

When a query returns full nodes, decode properties from within:

```haskell
data Person = Person { name :: Text, age :: Int64 }

personDecoder :: RowDecoder Person
personDecoder = field "p" $
  Person <$> nodeProperty "name" text
         <*> nodeProperty "age"  int64
```

### Other decoders

```haskell
nullable     :: Decode a -> Decode (Maybe a) -- NULL-safe
list         :: Decode a -> Decode (Vector a) -- list values
dict         :: Decode (HashMap Text Bolt)    -- raw dictionary
node         :: Decode Node                   -- graph node
relationship :: Decode Relationship           -- graph relationship
path         :: Decode Path                   -- graph path
uuid         :: Decode UUID                   -- UUID from string
utcTime      :: Decode UTCTime                -- DateTime -> UTCTime
day          :: Decode Day                    -- Date -> Day
timeOfDay    :: Decode TimeOfDay              -- LocalTime / Time -> TimeOfDay
aesonValue   :: Decode Aeson.Value            -- Bolt -> aeson Value
```

### Result sets

For multi-pass decoding (e.g. denormalized `OPTIONAL MATCH` results):

```haskell
rs <- runBolt conn $ queryResult "MATCH (p:Person) RETURN p.name AS name, p.age AS age" mempty

-- Decode all rows
people <- either throwIO pure $ decodeResultSet personDecoder rs

-- Decode just the first row
first <- either throwIO pure $ decodeHead personDecoder rs

-- Group by a key field (consecutive grouping)
groups <- either throwIO pure $ groupByField (field "dept" (nullable text)) rs
```

### Aeson JSON interop

`Database.Bolty.Value.Type` (and `Database.Bolty`) provides lossless conversions between Neo4j PackStream/Bolt values and `aeson` `Value` / `Object`, preserving temporal and spatial structures:

```haskell
import qualified Data.Aeson                as Aeson
import           Data.Aeson.Types          (Parser)
import           Data.HashMap.Lazy         (HashMap)
import           Data.Text                 (Text)
import           Database.Bolty
import           Database.Bolty.Value.Type (Node(..))

-- Convert a JSON object Value into Cypher parameters
paramsFromJson :: Aeson.Value -> Parser (HashMap Text Ps)
paramsFromJson = propsFromAeson

-- Convert a Bolt node's property map directly to JSON
nodePropsJson :: Node -> Aeson.Value
nodePropsJson Node{properties} = propsToAeson properties
```

## Transactions

### Effect-polymorphic and `IO` transactions

Inside `Eff es` (with `Bolty :> es`), use `withBoltTransaction` or `withBoltReadTransaction` to keep transaction blocks inside your effect stack without needing `IOE`. Both commit on normal return and roll back automatically on exceptions or `ExceptT`/`MaybeT` early aborts. For callback-style `IO` code, use `withTransaction` / `withReadTransaction`:

```haskell
-- Inside Eff es (Bolty :> es)
runBolt conn $ withBoltTransaction $ do
  execute "CREATE (p:Person {name: 'Alice'})" mempty
  execute "CREATE (p:Person {name: 'Bob'})" mempty

-- Or in IO on a Connection (withReadTransaction enforces read-only mode on Neo4j 5+)
withTransaction conn $ \txConn -> do
  runBolt txConn $ execute "CREATE (p:Person {name: 'Alice'})" mempty
  runBolt txConn $ execute "CREATE (p:Person {name: 'Bob'})" mempty
```

### Retry on transient errors

```haskell
withRetryTransaction defaultRetryConfig conn $ \txConn ->
  runBolt txConn $ execute "CREATE (p:Person {name: 'Alice'})" mempty
-- retries up to 5 times with exponential backoff on retryable transient Neo4j errors
-- (excluding explicitly terminated or timed-out transactions per the Neo4j driver spec)
```

`RetryConfig` controls `maxRetries` (default 5), `initialDelay` (200ms), and `maxDelay` (5s). Use `withRetryTransactionMode ReadAccess` for read-only retried transactions.

### Guarded transactions (`Database.Bolty.Guarded`)

For CLIs, migration tools, and LLM/agent query runners that need extra safety invariants on top of standard transactions, import `Database.Bolty.Guarded` explicitly (pool variants `withReadOnlyTransaction'` and `withConfirmedWriteTransaction'` are also provided):

```haskell
import Control.Exception (SomeException)
import Data.Int (Int64)
import Data.Text (Text)
import Database.Bolty
import Database.Bolty.Guarded

-- Read-only guard: opens a read transaction and rolls back if stats report any write
readCheck :: Connection -> Text -> IO (Either SomeException ReadOutcome)
readCheck conn cypher =
  withReadOnlyTransaction conn cypher mempty

-- Two-step dry-run / confirmed-write workflow:
-- 1) Dry-run with an intentionally impossible expected count (-1) -> rolls back & reports actual
-- 2) Re-run with expected = actual -> commits iff actual affected == expected, else rolls back
runMigration :: Connection -> Text -> Int64 -> IO (Either SomeException WriteOutcome)
runMigration conn cypher expected =
  withConfirmedWriteTransaction conn cypher mempty expected
```

## Connection pooling

```haskell
import Control.Exception (bracket)

-- defaultPoolConfig: 10 max connections, 60s idle timeout, 1h maxLifetime, PingIfIdle 30s
bracket (createPool validatedConfig defaultPoolConfig) destroyPool $ \pool -> do
  withConnection pool $ \conn ->
    runBolt conn $ query @Person "MATCH (p:Person) RETURN p" mempty

  -- Convenience: pool + retry transaction in one call (also withReadTransaction')
  withTransaction' pool $ \conn ->
    runBolt conn $ execute "CREATE (n:Test)" mempty
```

### Validation strategies

Control how connections are health-checked on checkout:

```haskell
AlwaysPing      -- send RESET before every use (safest)
PingIfIdle 30   -- only ping if idle > 30 seconds (default, good balance)
NeverPing       -- skip health check (fastest, use in trusted environments)
```

## Cluster routing

For Neo4j causal clusters with multiple servers:

```haskell
import Control.Exception (bracket)

let cfg = def
      { host    = "router1.example.com"
      , scheme  = Basic "neo4j" "pass"
      , routing = RoutingSpec "router1.example.com:7687" mempty
      }
    rpc = defaultRoutingPoolConfig { routingDb = Just "neo4j" }

bracket (createRoutingPool validatedConfig rpc) destroyRoutingPool $ \routingPool -> do
  -- Writes go to a writer server, reads to a reader
  withRoutingTransaction routingPool WriteAccess $ \conn ->
    runBolt conn $ execute "CREATE (n:Test)" mempty

  withRoutingTransaction routingPool ReadAccess $ \conn ->
    runBolt conn $ queryWith decoder "MATCH (n) RETURN n" mempty
```

The routing pool automatically discovers servers via the `ROUTE` message, caches routing tables with TTL, evicts removed servers, and retries on different servers when a routing error occurs.

## Sessions

Sessions track bookmarks for causal consistency across transactions:

```haskell
session <- createSession pool defaultSessionConfig

-- Each transaction's bookmark is automatically passed to the next
writeTransaction session $ \conn ->
  runBolt conn $ execute "CREATE (p:Person {name: 'Alice'})" mempty

readTransaction session $ \conn ->
  runBolt conn $ queryWith decoder "MATCH (p:Person) RETURN p" mempty
-- guaranteed to see Alice because of bookmark chaining

bookmarks <- getLastBookmarks session
```

When creating a routing session with `createRoutingSession rp cfg`, setting `database = Nothing` inherits `rp`'s `routingDb`; passing an explicit `database = Just db` must match `rp`'s `routingDb` (or `WrongMessageFormat` is thrown).

## Streaming large result sets

`bolty` buffers all rows of a query into a `Vector` in memory. For large result sets that should be consumed lazily in bounded memory using `PULL` batching and `DISCARD` on early termination, use the companion [`bolty-streamly`](https://hackage.haskell.org/package/bolty-streamly) package.

## Query metadata

```haskell
(result, meta) <- runBolt conn $ queryMetaWith decoder cypher params
-- meta :: QueryMeta contains:
--   parsedNotifications :: Vector Notification  -- warnings, deprecations
--   parsedStats :: Maybe QueryStats             -- nodes/rels created/deleted
--   parsedPlan :: Maybe PlanNode                -- EXPLAIN plan
--   parsedProfile :: Maybe ProfileNode          -- PROFILE with execution stats
--   bookmark, db, t_last, type_                 -- timing and metadata

-- EXPLAIN a query without executing it, and render the plan tree
-- (using Data.Text.IO.putStr; renderPlan includes trailing newlines)
mPlan <- runBolt conn $ queryExplain "MATCH (n) RETURN n" mempty
mapM_ (TIO.putStr . renderPlan 0) mPlan

-- PROFILE a query with actual execution statistics (requires a FromBolt instance)
(rows, profile) <- runBolt conn $ queryProfile @Person "MATCH (n:Person) RETURN n.name AS name, n.age AS age" mempty
-- formatStatsLine formats a QueryStats into a compact single-line summary
```

## Query logging & observability

```haskell
let cfg = def
      { queryLogger = Just $ \ql _meta -> do
          putStrLn $ "Query: " <> show (qlCypher ql)
          putStrLn $ "Rows:  " <> show (qlRowCount ql)
          putStrLn $ "Time:  " <> show (qlClientTime ql) <> "ms"
      , queryErrorLogger = Just $ \qel -> do
          putStrLn $ "Failed query: " <> show (qelCypher qel)
          putStrLn $ "Error:        " <> show (qelError qel)
      , notificationHandler = Just $ \n ->
          putStrLn $ "[" <> show (nSeverity n) <> "] " <> show (nTitle n)
      }

let poolCfg = defaultPoolConfig
      { poolEventLogger = Just $ \ev ->
          putStrLn $ "Pool event: " <> show ev
      }
```

Use `poolCounters` (for `BoltPool`) or `routingPoolCounters` (for `RoutingPool`) to read live active/acquisition/wait counters.

## Error handling

Driver and server errors are raised as `Error` exceptions (while record decoding failures are returned as `Either DecodeError a`):

```haskell
import Control.Exception (try)

try @Error (runBolt conn $ execute "INVALID CYPHER" mempty) >>= \case
  Right () -> pure ()
  Left (TimeOut what)                  -> putStrLn $ "Timed out while " <> show what
  Left AuthentificationFailed          -> putStrLn "Invalid credentials"
  Left err | isRoutingError err        -> putStrLn "Stale routing table"
           | isTransient err           -> putStrLn "Retryable transient failure"
  Left (ResponseErrorFailure code msg) -> putStrLn $ "Neo4j error " <> show code <> ": " <> show msg
  Left err                             -> putStrLn $ "Driver error: " <> show err
```

`isTransient :: Error -> Bool` identifies retryable transient errors (excluding `Neo.TransientError.Transaction.Terminated` and `Neo.TransientError.Transaction.LockClientStopped` per the Neo4j driver specification), and `isRoutingError :: Error -> Bool` identifies stale-routing failures (`NotALeader`, `ForbiddenOnReadOnlyDatabase`, `DatabaseUnavailable`).

## Bolt value types

Every cell in a query result is a `Bolt` value:

| Neo4j type | Bolt constructor | Haskell type inside |
|---|---|---|
| null | `BoltNull` | (unit / no payload) |
| boolean | `BoltBoolean` | `Bool` |
| integer | `BoltInteger` | `PSInteger` |
| float | `BoltFloat` | `Double` |
| bytes | `BoltBytes` | `ByteString` |
| string | `BoltString` | `Text` |
| list | `BoltList` | `Vector Bolt` |
| map | `BoltDictionary` | `HashMap Text Bolt` |
| node | `BoltNode` | `Node` (id, labels, properties, element_id) |
| relationship | `BoltRelationship` | `Relationship` (id, startNodeId, endNodeId, type_, properties, element_id, start_node_element_id, end_node_element_id) |
| unbound relationship | `BoltUnboundRelationship` | `UnboundRelationship` (id, type_, properties, element_id) |
| path | `BoltPath` | `Path` (nodes, rels, indices) |
| date | `BoltDate` | `Date` (days since epoch) |
| time | `BoltTime` | `Time` (nanos, tz offset) |
| local time | `BoltLocalTime` | `LocalTime` (nanos since midnight) |
| datetime | `BoltDateTime` | `DateTime` (seconds, nanos, tz offset) |
| datetime (zoned) | `BoltDateTimeZoneId` | `DateTimeZoneId` (seconds, nanos, tz name) |
| local datetime | `BoltLocalDateTime` | `LocalDateTime` (seconds, nanos) |
| duration | `BoltDuration` | `Duration` (months, days, seconds, nanos) |
| point (2d) | `BoltPoint2D` | `Point2D` (srid, x, y) |
| point (3d) | `BoltPoint3D` | `Point3D` (srid, x, y, z) |

## Upgrading from 0.3.x to 0.4.0

1. **Effect system (`effectful` by default, `mtl` via `Database.Bolty.Mtl`):** `BoltM` changed from a `newtype` to `type BoltM = Eff '[Bolty, IOE]` (still supporting `MonadIO` and `MonadMask`), and query functions are now polymorphic over `Bolty :> es`. Existing `runBolt conn $ ...` code continues to work; if you want `mtl` / `ReaderT Connection` stacks or a concrete `newtype` monad (`BoltMtl`), import `Database.Bolty.Mtl`.
2. **Concrete `IO` connection helpers, routing sessions, and new config fields:** Connection management functions (`connect`, `close`, `reset`, `ping`, `logon`, `logoff`, `sendTelemetry`, etc.) now return concrete `IO` (call via `liftIO` inside `MonadIO` stacks). `Config` gained `queryErrorLogger`, `PoolConfig` gained `poolEventLogger`, and `Scheme.Kerberos` now takes a `!Credentials` ticket argument (`def` and `defaultPoolConfig` still work unchanged). `createRoutingSession` now inherits `rpRoutingDb` when `database = Nothing` and rejects an explicit `database = Just db` that does not match `rpRoutingDb` with `WrongMessageFormat` (`Session` is exported abstractly from `Database.Bolty.Session`).
3. **Guarded transactions moved:** `Database.Bolty.Admin` was renamed to `Database.Bolty.Guarded` and is no longer re-exported from `Database.Bolty`. Import `Database.Bolty.Guarded` directly for `withReadOnlyTransaction`, `withConfirmedWriteTransaction`, and their pool variants.
4. **Timeouts:** Wire timeouts now throw `TimeOut` (`Database.Bolty.Connection.Type.Error`) instead of `userError` `IOException`. Catch `TimeOut` instead of matching `IOException` text.
5. **Removed dead/unused APIs:** Removed `ToBolt` (use `Data.PackStream.Ps.toPs` directly), `SessionConfig.accessMode` (pass `ReadAccess`/`WriteAccess` via `readTransaction`/`writeTransaction`), `Error.NonboltyError` (unhandled non-`Error` exceptions already propagate directly), and `psDecode`.
6. **Internal modules hidden:** `Database.Bolty.Util`, `Database.Bolty.Connection.Config`, and `Database.Bolty.Connection.Connection` are now internal (`other-modules`), and the orphan instances in `Database.Bolty.Connection.Instances` were folded directly into `Database.Bolty.Connection.Type`.

## Module structure

**Public API - import these:**

| Module | Purpose |
|---|---|
| `Database.Bolty` | Main entry point, re-exports the core API (`effectful` `Bolty` effect) |
| `Database.Bolty.Mtl` | `mtl` / `transformers` shim (`BoltMtl` and `MonadReader Connection` wrappers) |
| `Database.Bolty.AccessMode` | Read/write transaction and routing access modes |
| `Database.Bolty.Guarded` | Guarded read-only and confirmed-write transaction helpers |
| `Database.Bolty.Decode` | Record decoders (`Decode`, `RowDecoder`, `FromBolt`) |
| `Database.Bolty.Pool` | Connection pooling |
| `Database.Bolty.Routing` | Cluster routing |
| `Database.Bolty.Session` | Sessions with bookmark management |
| `Database.Bolty.ResultSet` | Multi-pass result set decoding |
| `Database.Bolty.Logging` | Query and error log types |
| `Database.Bolty.Notification` | Server notifications |
| `Database.Bolty.Plan` | EXPLAIN/PROFILE plan types |
| `Database.Bolty.Stats` | Query statistics types |
| `Database.Bolty.Record` | Record type alias and field lookup |
| `Database.Bolty.Value.Type` | Bolt value constructors, graph/temporal/spatial record fields, and Aeson interop |

`Database.Bolty.Connection`, `Database.Bolty.Connection.Type`, `Database.Bolty.Connection.Pipe`, `Database.Bolty.Connection.Version`, `Database.Bolty.Message.Request`, `Database.Bolty.Message.Response`, and `Database.Bolty.Value.Helpers` are **internal** (exposed for companion packages such as `bolty-streamly` and `bolty-otel`, not part of the stable API).

## Supported GHC & Neo4j versions

- **GHC:** 9.6.7, 9.8.4, 9.10.3, 9.12.3, 9.12.4
- **Neo4j (tested via BOLT 4.4 through 5.4):** Neo4j 4.4, Neo4j 5.26 LTS, and Neo4j 2026 CalVer (with and without authentication)

## License

Apache-2.0
