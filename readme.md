# bolty

Native Haskell driver for [Neo4j](https://neo4j.com/) using the BOLT protocol (versions 4.4 through 5.4).

## Features

- **Static-dispatch `effectful` API** (`Bolty :> es`, `BoltM`, `runBolty`) plus a full `Database.Bolty.Mtl` shim for `mtl` / `transformers` stacks
- **Connection pooling** with configurable idle timeout, max lifetime, health checks, validation strategies, live counters, and `isRetryableException`
- **Cluster routing** - automatic server discovery, read/write splitting, and leader failover for Neo4j causal clusters
- **Sessions** with bookmark-based causal consistency across transactions
- **Transactions** with automatic retry on transient errors (exponential backoff), per-transaction `TxConfig` (access mode, timeout, metadata, database, bookmarks), and explicit commit-or-rollback decisions via `TxDecision` / `TxOutcome`
- **Type-safe compiled record decoding** - `RowDecoder` compiles column lookups once per result set (failing fast on missing columns even when 0 rows return), composable `Decode` combinators, strict temporal and spatial decoders, `FromBolt`, and single-row helpers (`queryOne`, `queryMaybe`)
- **All Neo4j types** - `Int64` integers, nodes, relationships, paths, lossless unknown structures (`BoltStructure`), temporal (date, time, datetime, duration), spatial (point2D, point3D), and `Database.Bolty.Aeson` JSON interop (both typed and plain non-magic)
- **Query metadata & observability** - server timing, query statistics (`hasAnyUpdates`, `formatStatsLine`), notifications, EXPLAIN/PROFILE plans (`renderPlan`, `renderProfile`, `ToJSON`), and query/error/pool event hooks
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

Default config: `127.0.0.1:7687`, no auth, TLS on, 10s timeout, BOLT 5.4 down to 4.4. Timeouts throw a structured `TimeOut` (`Error`). Inspect the negotiated protocol version on any connection with `connectionVersion :: Connection -> Version` and `formatVersion :: Version -> Text`.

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
import qualified Data.HashMap.Strict           as H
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

If your application uses `mtl` instead of `effectful`, import `Database.Bolty.Mtl` for `BoltMtl` (`runBoltMtl`), `(MonadIO m, MonadReader Connection m)` query wrappers (`query`, `queryWith`, `queryOne`, `queryMaybe`, `execute`, etc.), and `(MonadIO m, MonadReader Connection m, MonadMask m)` transaction helpers (`withTransactionMtl`, `withReadTransactionMtl`, `withTxModeMtl`, `withTxConfigMtl`, `withTxOutcomeMtl`):

```haskell
import qualified Data.HashMap.Strict as H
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

-- Single-row helpers (validates headers up front, O(1) decode of row 0; queryOne fails with EmptyResultSet on 0 rows)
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
withBoltTxConfig        :: forall a es. Bolty :> es => TxConfig -> Eff es a -> Eff es a
withBoltTxOutcome       :: forall a es. Bolty :> es => TxConfig -> Eff es (a, TxDecision) -> Eff es (TxOutcome a)
```

Pass `mempty` for no parameters.

### Parameters

Use `Data.PackStream.Ps.toPs` (or `Ps` constructors directly) with strict `Data.HashMap.Strict.HashMap` to build parameter maps:

```haskell
import qualified Data.HashMap.Strict as H
import           Data.Int            (Int64)
import           Data.PackStream.Ps  (toPs)
import           Data.Text           (Text)

queryWith decoder
  "MATCH (p:Person) WHERE p.age > $minAge AND p.city = $city RETURN p.name AS name"
  (H.fromList [("minAge", toPs (21 :: Int64)), ("city", toPs ("Amsterdam" :: Text))])
```

## Record decoding

bolty provides composable, type-safe decoders. A `Decode a` extracts a single value from a `Bolt` cell; a `RowDecoder a` compiles column lookups once against the query's `fields` header (`O(1)` vector indexing per row) and fails fast with `MissingField` even when a query returns 0 rows.

### Primitive decoders and refinement

```haskell
raw        :: Decode Bolt
bool       :: Decode Bool
int        :: Decode Int            -- bounds-checked Int64 -> Int conversion
int64      :: Decode Int64
float      :: Decode Double
text       :: Decode Text
bytes      :: Decode ByteString
failDecode :: Text -> Decode a
refine     :: (a -> Either Text b) -> Decode a -> Decode b
refineRow  :: (a -> Either Text b) -> RowDecoder a -> RowDecoder b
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

Use `queryOneWith` when a query must return a row (returning `Left EmptyResultSet` if empty), or `queryMaybeWith` for optional lookups. Both compile column headers first so misspelled column names are caught immediately even on 0 rows:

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

### Graph, temporal, spatial, and JSON decoders

Temporal decoders are strict about timezone presence and validate nanosecond and offset bounds so timezone-less values are never silently treated as UTC and timezone offsets are never silently discarded:

```haskell
nullable       :: Decode a -> Decode (Maybe a)           -- NULL-safe
list           :: Decode a -> Decode (Vector a)          -- list values
dict           :: Decode (HashMap Text Bolt)             -- raw dictionary
node           :: Decode Node                            -- graph node
relationship   :: Decode Relationship                    -- graph relationship
path           :: Decode Path                            -- graph path
uuid           :: Decode UUID                            -- UUID from string
utcTime        :: Decode UTCTime                         -- DateTime / DateTimeZoneId / ISO-8601 (rejects LocalDateTime)
zonedTime      :: Decode ZonedTime                       -- DateTime / ISO-8601 with fixed offset
localDateTime  :: Decode LocalTime                       -- LocalDateTime / ISO-8601 local datetime
day            :: Decode Day                             -- Date / ISO-8601 date
timeOfDay      :: Decode TimeOfDay                       -- LocalTime / ISO-8601 local time (rejects BoltTime)
offsetTime     :: Decode (TimeOfDay, TimeZone)           -- BoltTime / ISO-8601 offset time
dateTimeZoneId :: Decode DateTimeZoneId                  -- raw DateTimeZoneId (with IANA zone name)
duration       :: Decode Duration                        -- Neo4j Duration
point2D        :: Decode Point2D                         -- 2D spatial point
point3D        :: Decode Point3D                         -- 3D spatial point
aesonValue     :: Decode Aeson.Value                     -- Bolt -> aeson Value
```

### Result sets

For multi-pass decoding (e.g. denormalized `OPTIONAL MATCH` results):

```haskell
rs <- runBolt conn $ queryResult "MATCH (p:Person) RETURN p.name AS name, p.age AS age" mempty

-- Decode all rows (fails on first error)
people <- either throwIO pure $ decodeResultSet personDecoder rs

-- Decode every row independently (preserves per-row errors)
perRow <- either throwIO pure $ decodeResultSetEither personDecoder rs

-- Decode just the first row (fails with EmptyResultSet on 0 rows)
first <- either throwIO pure $ decodeHead personDecoder rs

-- Decode the first row optionally (Right Nothing on 0 rows, still validates columns)
mFirst <- either throwIO pure $ decodeHeadMaybe personDecoder rs
```

### Aeson JSON interop (`Database.Bolty.Aeson`)

`Database.Bolty.Aeson` (also re-exported from `Database.Bolty`) provides both lossless Neo4j-typed JSON conversions and plain non-magic JSON conversions:

```haskell
import qualified Data.Aeson                as Aeson
import           Data.Aeson.Types          (Parser)
import           Data.HashMap.Strict       (HashMap)
import           Data.Text                 (Text)
import           Database.Bolty
import           Database.Bolty.Value.Type (Node(..))

-- Typed JSON object -> Cypher parameters (reconstructs Neo4j temporal/spatial encodings)
paramsFromJson :: Aeson.Value -> Parser (HashMap Text Ps)
paramsFromJson = propsFromAeson

-- Plain JSON object -> Cypher parameters (never rewrites user objects into Neo4j structs)
plainParamsFromJson :: Aeson.Value -> Parser (HashMap Text Ps)
plainParamsFromJson = propsFromAesonPlain

-- Convert a Bolt node's property map directly to JSON
nodePropsJson :: Node -> Aeson.Value
nodePropsJson Node{properties} = propsToAeson properties
```

Use `aesonToPsPlain` / `parsePsPlain` / `propsFromAesonPlain` for untrusted or arbitrary user JSON so maps that happen to share keys with Neo4j types (such as `{"days": 5}` or `{"x": 1, "y": 2, "srid": 4326}`) remain ordinary PackStream dictionaries.

## Transactions

### Effect-polymorphic and `IO` transactions

Inside `Eff es` (with `Bolty :> es`), use `withBoltTransaction`, `withBoltReadTransaction`, or `withBoltTxConfig` to keep transaction blocks inside your effect stack without needing `IOE`. All commit on normal return and roll back automatically on exceptions or `ExceptT`/`MaybeT` early aborts. For callback-style `IO` code, use `withTransaction`, `withReadTransaction`, or `withTxConfig`:

```haskell
-- Inside Eff es (Bolty :> es)
runBolt conn $ withBoltTransaction $ do
  execute "CREATE (p:Person {name: 'Alice'})" mempty
  execute "CREATE (p:Person {name: 'Bob'})" mempty

-- With explicit transaction metadata, timeout, and database
let txCfg = defaultTxConfig
      { txMode     = WriteAccess
      , txTimeout  = Just 5000
      , txMetadata = H.singleton "request_id" (toPs ("req-42" :: Text))
      }
withTxConfig txCfg conn $ \txConn ->
  runBolt txConn $ execute "CREATE (p:Person {name: 'Alice'})" mempty
```

### Explicit commit-or-rollback decisions (`TxDecision` / `TxOutcome`)

When a workflow needs to inspect query results or `QueryStats` before deciding whether to commit or roll back (for example dry runs, migration sanity checks, or verifying `hasAnyUpdates`), or needs to distinguish a clean commit from a genuinely ambiguous wire/timeout `COMMIT` failure (`TxCommitUnconfirmed`), use `withTxOutcome`, `withBoltTxOutcome`, `withPoolTxOutcome`, `withRoutingTxOutcome`, or `withSessionTxOutcome` instead of throwing sentinel exceptions (explicit server `RFailure` rejections on `COMMIT` propagate as `ResponseErrorFailure` while keeping the connection healthy):

```haskell
outcome <- withTxOutcome defaultTxConfig conn $ \txConn -> do
  (_, meta) <- runBolt txConn $
    queryResultMeta "MATCH (p:Person {inactive: true}) DETACH DELETE p" mempty
  let stats = parsedStats meta
      decision = case stats of
        Just st | nodesDeleted st <= 10 -> CommitTx
        _                               -> RollbackTx
  pure (stats, decision)

case outcome of
  TxCommitted stats mBookmark    -> ...
  TxRolledBack stats             -> ...
  TxCommitUnconfirmed stats err  -> ...
```

### Retry on transient errors

```haskell
withRetryTransaction defaultRetryConfig conn $ \txConn ->
  runBolt txConn $ execute "CREATE (p:Person {name: 'Alice'})" mempty
-- retries up to 5 times with exponential backoff on retryable transient Neo4j errors
-- (excluding explicitly terminated or timed-out transactions per the Neo4j driver spec)
```

`RetryConfig` controls `maxRetries` (default 5), `initialDelay` (200ms), and `maxDelay` (5s). Use `withRetryTransactionMode ReadAccess` for read-only retried transactions, or `isRetryableException :: SomeException -> Bool` when implementing custom retry loops.

## Connection pooling

```haskell
import Control.Exception (bracket)

-- defaultPoolConfig: 10 max connections, 60s idle timeout, 1h maxLifetime, PingIfIdle 30s
bracket (createPool validatedConfig defaultPoolConfig) destroyPool $ \pool -> do
  withConnection pool $ \conn ->
    runBolt conn $ query @Person "MATCH (p:Person) RETURN p" mempty

  -- Convenience: pool + retry transaction in one call (also withReadTransaction', withPoolTxConfig, withPoolTxOutcome)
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

The routing pool automatically discovers servers via the `ROUTE` message, caches routing tables with TTL, evicts removed servers, and retries on different servers when a routing error occurs. `withRoutingTxConfig` and `withRoutingTxOutcome` also validate/inherit `rpRoutingDb` and retry on routing/transient failures.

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

When creating a routing session with `createRoutingSession rp cfg`, setting `database = Nothing` inherits `rp`'s `routingDb`; passing an explicit `database = Just db` must match `rp`'s `routingDb` (or `WrongMessageFormat` is thrown). Use `withSessionTxConfig` and `withSessionTxOutcome` when session transactions need custom `TxConfig` options (timeout, metadata, impersonation) or explicit commit/rollback decisions.

## Streaming large result sets

`bolty` buffers all rows of a query into a `Vector` in memory. For large result sets that should be consumed lazily in bounded memory using `PULL` batching and `DISCARD` on early termination, use the companion [`bolty-streamly`](https://hackage.haskell.org/package/bolty-streamly) package.

## Query metadata

```haskell
(result, meta) <- runBolt conn $ queryMetaWith decoder cypher params
-- meta :: QueryMeta contains:
--   parsedNotifications :: Vector Notification  -- warnings, deprecations
--   parsedStats :: Maybe QueryStats             -- nodes/rels created/deleted (hasAnyUpdates, formatStatsLine)
--   parsedPlan :: Maybe PlanNode                -- EXPLAIN plan (renderPlan, ToJSON)
--   parsedProfile :: Maybe ProfileNode          -- PROFILE with execution stats (renderProfile, ToJSON)
--   bookmark, db, t_last, type_                 -- timing and metadata

-- EXPLAIN a query without executing it, and render the plan tree
-- (using Data.Text.IO.putStr; renderPlan and renderProfile include trailing newlines)
mPlan <- runBolt conn $ queryExplain "MATCH (n) RETURN n" mempty
mapM_ (TIO.putStr . renderPlan 0) mPlan

-- PROFILE a query with actual execution statistics (requires a FromBolt instance)
(rows, profile) <- runBolt conn $ queryProfile @Person "MATCH (n:Person) RETURN n.name AS name, n.age AS age" mempty
TIO.putStr (renderProfile 0 profile)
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

Driver and server errors are raised as `Error` exceptions (while record decoding failures are returned as `Either DecodeError a`). Both `Error` and `DecodeError` provide clean human-readable `renderError` / `renderDecodeError` formatters and `displayException` instances:

```haskell
import Control.Exception (try)

try @Error (runBolt conn $ execute "INVALID CYPHER" mempty) >>= \case
  Right () -> pure ()
  Left (TimeOut what)                  -> putStrLn $ "Timed out while " <> show what
  Left AuthentificationFailed          -> putStrLn "Invalid credentials"
  Left err | isRoutingError err        -> putStrLn "Stale routing table"
           | isTransient err           -> putStrLn "Retryable transient failure"
  Left (ResponseErrorFailure code msg) -> putStrLn $ "Neo4j error " <> show code <> ": " <> show msg
  Left err                             -> putStrLn $ "Driver error: " <> T.unpack (renderError err)
```

`isTransient :: Error -> Bool` identifies retryable transient errors (excluding `Neo.TransientError.Transaction.Terminated` and `Neo.TransientError.Transaction.LockClientStopped` per the Neo4j driver specification), `isRoutingError :: Error -> Bool` identifies stale-routing failures (`NotALeader`, `ForbiddenOnReadOnlyDatabase`, `DatabaseUnavailable`), and `isRetryableException :: SomeException -> Bool` classifies arbitrary exceptions for retry loops.

## Bolt value types

Every cell in a query result is a `Bolt` value:

| Neo4j type | Bolt constructor | Haskell type inside |
|---|---|---|
| null | `BoltNull` | (unit / no payload) |
| boolean | `BoltBoolean` | `Bool` |
| integer | `BoltInteger` | `Int64` |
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
| unknown structure | `BoltStructure` (pattern) | `Tag` and `Vector Bolt` (construct via `mkBoltStructure`) |

## Upgrading from 0.4.x to 0.5.0

1. **`packstream-bolt 0.2.0.0`, `Int64`, and strict `HashMap`:** `BoltInteger` now holds `Int64` directly instead of `PSInteger`, and all public parameter/property/metadata maps use `Data.HashMap.Strict.HashMap` (instead of `Data.HashMap.Lazy`). Update imports from `Data.HashMap.Lazy` to `Data.HashMap.Strict` and replace `toPSInteger` calls with plain `Int64` values. `Decode.int` now decodes bounds-checked `Int` (`int64` decodes `Int64`).
2. **Strict temporal decoders and compiled `RowDecoder`:** `utcTime` now rejects timezone-less `BoltLocalDateTime` (use `localDateTime`) and `timeOfDay` rejects offset-bearing `BoltTime` (use `offsetTime`); `zonedTime`, `dateTimeZoneId`, `duration`, `point2D`, and `point3D` are now built-in decoders. `RowDecoder` now compiles column lookups once per result set and fails fast with `MissingField` even when 0 rows return; custom `RowDecoder` construction uses `compileRowDecoder` (or prefer `field`, `column`, `refineRow`, and `Applicative` combinators).
3. **`Database.Bolty.Guarded` and `ResultSet.groupByField` removed:** Replace `Guarded` with the general `TxConfig` + `TxDecision` + `TxOutcome` transaction helpers (`withTxOutcome`, `withBoltTxOutcome`, `withPoolTxOutcome`, `withRoutingTxOutcome`, `withSessionTxOutcome`) combined with `Stats.hasAnyUpdates`.
4. **Aeson helpers moved to `Database.Bolty.Aeson`:** `psToAeson`, `parsePs`, `propsToAeson`, and `propsFromAeson` now live in `Database.Bolty.Aeson` (still re-exported from `Database.Bolty`), alongside non-magic `aesonToPsPlain`, `parsePsPlain`, and `propsFromAesonPlain`.
5. **Typed `Version` and `PackStreamError`:** `connectionVersion` now returns `Version` (with `formatVersion`, `major`, `minor`) instead of `Word32`, and `Error.CannotReadResponse` carries `PackStreamError` instead of `Text`.
6. **Public types and internal wire modules:** Core public types (`Config`, `Error`, `Scheme`, `Routing`, `UserAgent`, `TxConfig`, `TxDecision`, `TxOutcome`, `ServerState`, `TelemetryApi`, `QueryMeta`, `RoutingTable`) now live in `Database.Bolty.Types` and `Version` in `Database.Bolty.Version` (all re-exported from `Database.Bolty`). The 7 legacy wire/message modules (`Connection`, `Connection.Pipe`, `Connection.Type`, `Connection.Version`, `Message.Request`, `Message.Response`, `Value.Helpers`) are replaced by `Database.Bolty.Internal` (with wire codecs in `Database.Bolty.Internal.Wire`) for companion packages and tests.

## Module structure

**Public API - import these:**

| Module | Purpose |
|---|---|
| `Database.Bolty` | Main entry point, re-exports the core API (`effectful` `Bolty` effect) |
| `Database.Bolty.Mtl` | `mtl` / `transformers` shim (`BoltMtl` and `MonadReader Connection` wrappers) |
| `Database.Bolty.Types` | Core configuration, error, transaction (`TxConfig`/`TxDecision`/`TxOutcome`), and metadata types |
| `Database.Bolty.Version` | BOLT protocol `Version` type and wire word encoding/decoding |
| `Database.Bolty.AccessMode` | Read/write transaction and routing access modes |
| `Database.Bolty.Aeson` | Typed and plain non-magic `aeson` JSON <-> PackStream conversions |
| `Database.Bolty.Decode` | Compiled record decoders (`Decode`, `RowDecoder`, `FromBolt`, temporal/spatial decoders) |
| `Database.Bolty.Pool` | Connection pooling, counters, and `isRetryableException` |
| `Database.Bolty.Routing` | Cluster routing |
| `Database.Bolty.Session` | Sessions with bookmark management |
| `Database.Bolty.ResultSet` | Multi-pass result set decoding |
| `Database.Bolty.Logging` | Query and error log types |
| `Database.Bolty.Notification` | Server notifications |
| `Database.Bolty.Plan` | EXPLAIN/PROFILE plan types, text renderers, and `ToJSON` |
| `Database.Bolty.Stats` | Query statistics types, `hasAnyUpdates`, and `formatStatsLine` |
| `Database.Bolty.Record` | Record type alias and field lookup |
| `Database.Bolty.Value.Type` | Bolt value constructors, `BoltStructure`, graph/temporal/spatial types, and JSON instances |

`Database.Bolty.Internal` (together with `Database.Bolty.Internal.Wire`, which it re-exports) is the **internal** surface exposed for companion packages such as `bolty-streamly` and `bolty-otel`; it is not part of the stable public API.

## Supported GHC & Neo4j versions

- **GHC:** 9.6.7, 9.8.4, 9.10.3, 9.12.3, 9.12.4
- **Neo4j (tested via BOLT 4.4 through 5.4):** Neo4j 4.4, Neo4j 5.26 LTS, and Neo4j 2026 CalVer (with and without authentication)

## License

Apache-2.0
