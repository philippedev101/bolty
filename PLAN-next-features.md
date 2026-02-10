# Plan: Next Features (Phases 14-18)

Phases 1-13 are complete (API overhaul + decode layer + ConnectionWithTimeout absorption).
These next phases surface server metadata that's currently discarded, add query
logging with timing, and bring typed decoding to the streaming interface.

---

## Phase 14: Query Logging with Timing

### Goal

Add an opt-in callback that fires after every query with timing information
(both server-reported and client-measured), the Cypher text, parameters, and
row count. Works with Community Edition — no enterprise features needed.

### Design

New types in a new module `Database.Bolty.Logging`:

```haskell
data QueryLog = QueryLog
  { qlCypher      :: Text
  , qlParameters  :: HashMap Text Ps
  , qlRowCount    :: Int
  -- Server-reported timing (from RUN SUCCESS / PULL SUCCESS metadata)
  , qlServerFirst :: Int64        -- t_first: ms until first record ready
  , qlServerLast  :: Int64        -- t_last: ms until last record consumed
  -- Client-measured timing (monotonic clock, covers full round-trip)
  , qlClientTime  :: Double       -- wall clock ms including network + (de)serialization
  }
```

Config gets a new field:

```haskell
data Config = Config
  { ...
  , queryLogger :: Maybe (QueryLog -> IO ())
  }
-- Default: Nothing (no logging)
```

### Implementation

- Add `queryLogger` to `Config`, `ValidatedConfig`, and `Connection` (threaded
  through from connect)
- In `Connection.hs`: instrument `queryPIO'` and `queryPWithFieldsIO`:
  - `getMonotonicTimeNSec` before `requestResponseRunIO`
  - `getMonotonicTimeNSec` after `requestResponsePullIO`
  - Extract `t_first` from `SuccessRun`, `t_last` from `PullInfos`
  - Build `QueryLog`, call the callback if present
- `queryIO`, `queryPIO`, `queryIO'`, `queryWithFieldsIO` all route through
  `queryPIO'` / `queryPWithFieldsIO` so they get logging for free
- For streaming (`bolty-streamly`): timing is different because `t_last` isn't
  known until the stream is fully consumed. Options:
  - Fire the callback when the stream completes (in the final SUCCESS handler)
  - Or skip logging for streaming queries initially (Phase 18 can revisit)
  The simpler approach: fire on stream completion, noting that `qlClientTime`
  then includes the consumer's processing time too. Document this.

### Changes

| File | Action |
|------|--------|
| `Database.Bolty.Logging` | **NEW** — `QueryLog` type |
| `Connection/Type.hs` | Add `queryLogger` to `Config`, `ValidatedConfig`, `Connection` |
| `Connection/Config.hs` | Thread `queryLogger` through validation |
| `Connection/Pipe.hs` | Store logger in `Connection` during `connect` |
| `Connection.hs` | Instrument `queryPIO'` and `queryPWithFieldsIO` |
| `Bolty.hs` | Re-export `QueryLog` |
| `test/Main.hs` | Unit tests: config with/without logger, QueryLog construction |
| `integration/Main.hs` | Integration test: logger callback fires, timing values are positive |

### Tests

- Config with `queryLogger = Nothing` behaves identically to today
- Config with a logger: callback fires once per query, `qlCypher` matches
- `qlServerFirst` and `qlServerLast` are non-negative
- `qlClientTime >= qlServerLast` (client time includes network)
- `qlRowCount` matches actual result count
- Parameterized query: `qlParameters` is populated

---

## Phase 15: Typed Notifications

### Goal

Surface server warnings (cartesian products, missing indexes, deprecated
features, unbounded shortest paths) that are currently stored as raw `Maybe Ps`
in `PullInfos` and only accessible via `query'`/`queryP'`.

### Design

Parse `notifications` into a typed structure:

```haskell
data Notification = Notification
  { nCode        :: Text          -- e.g. "Neo.ClientNotification.Statement.CartesianProduct"
  , nTitle       :: Text          -- human-readable title
  , nDescription :: Text          -- detailed description
  , nSeverity    :: Severity      -- WARNING or INFORMATION
  , nCategory    :: Text          -- e.g. "PERFORMANCE", "DEPRECATION", "HINT"
  , nPosition    :: Maybe Position -- offset/line/column in the Cypher query
  }

data Severity = SevWarning | SevInformation
  deriving (Show, Eq)

data Position = Position
  { offset :: Int, line :: Int, col :: Int }
  deriving (Show, Eq)
```

Two ways to consume them:

1. **Via `query'`/`queryP'`**: `PullInfos` gets a new field
   `parsedNotifications :: V.Vector Notification` alongside the existing raw
   `notifications :: Maybe Ps` (backward compatible).

2. **Via callback**: Config gets `notificationHandler :: Maybe (Notification -> IO ())`
   similar to `queryLogger`. Fires for each notification after every query.
   This is useful for logging warnings without changing query call sites.

### Implementation

- New module `Database.Bolty.Notification` with types and parser
- Parse the raw `PsList` of `PsDictionary` entries from PULL SUCCESS metadata
- Add `parsedNotifications` field to `PullInfos` in `Response.hs`
- Add `notificationHandler` to `Config`/`ValidatedConfig`/`Connection`
- In the query instrumentation point (same place as Phase 14 logging),
  iterate over parsed notifications and call the handler

### Wire format (from BOLT spec)

```
notifications: [
  { "code": "Neo.ClientNotification.Statement.CartesianProduct",
    "title": "...",
    "description": "...",
    "severity": "WARNING",
    "category": "PERFORMANCE",
    "position": {"offset": 0, "line": 1, "column": 1}
  }
]
```

### Changes

| File | Action |
|------|--------|
| `Database.Bolty.Notification` | **NEW** — types + parser |
| `Message/Response.hs` | Add `parsedNotifications` to `PullInfos`, parse in `makeSuccessPull`/`mapToSuccessPull` |
| `Connection/Type.hs` | Add `notificationHandler` to Config/ValidatedConfig/Connection |
| `Connection/Config.hs` | Thread through validation |
| `Connection/Pipe.hs` | Store in Connection |
| `Connection.hs` | Call handler after queries |
| `Bolty.hs` | Re-export types |
| `test/Main.hs` | Unit tests: parse sample notification Ps, severity mapping |
| `integration/Main.hs` | Integration: trigger a cartesian product warning, verify callback fires |

---

## Phase 16: Typed Query Statistics

### Goal

Parse the raw `stats` dictionary from PULL SUCCESS into a typed structure.
Currently `Maybe Ps` — callers must manually dig into the dictionary.

### Design

```haskell
data QueryStats = QueryStats
  { nodesCreated         :: Int
  , nodesDeleted         :: Int
  , relationshipsCreated :: Int
  , relationshipsDeleted :: Int
  , propertiesSet        :: Int
  , labelsAdded          :: Int
  , labelsRemoved        :: Int
  , indexesAdded          :: Int
  , indexesRemoved        :: Int
  , constraintsAdded     :: Int
  , constraintsRemoved   :: Int
  , containsUpdates      :: Bool
  , containsSystemUpdates :: Bool
  , systemUpdates        :: Int
  }
```

All fields default to 0/False when absent. The server omits the entire `stats`
dictionary for read-only queries, so the parsed type is `Maybe QueryStats`.

### Implementation

- Add `QueryStats` type and parser to `Database.Bolty.Notification` (or a new
  `Database.Bolty.Stats` module)
- Add `parsedStats :: Maybe QueryStats` to `PullInfos`
- Parse in `makeSuccessPull`/`mapToSuccessPull`
- Re-export from `Database.Bolty`

### Wire format

```
stats: {
  "nodes-created": 1,
  "relationships-created": 0,
  "properties-set": 2,
  "labels-added": 1,
  "contains-updates": true,
  ...
}
```

Note: keys use hyphens, not underscores.

### Changes

| File | Action |
|------|--------|
| `Database.Bolty.Stats` | **NEW** — `QueryStats` type + parser |
| `Message/Response.hs` | Add `parsedStats` to `PullInfos` |
| `Bolty.hs` | Re-export |
| `test/Main.hs` | Unit tests: parse sample stats dict, missing keys default to 0 |
| `integration/Main.hs` | Integration: CREATE query has `nodesCreated == 1` |

---

## Phase 17: Server Hint Processing

### Goal

The server sends `connection.recv_timeout_seconds` in HELLO SUCCESS hints,
telling the driver how long the server will keep an idle connection open.
We currently ignore this. The driver should use it to auto-configure the
connection pool's idle timeout so connections don't silently go stale.

### Design

- During handshake, extract `connection.recv_timeout_seconds` from hints
- Store in `Connection` as `serverIdleTimeout :: Maybe Int` (seconds)
- `createPool` can use this to cap `idleTime` in PoolConfig:
  `effectiveIdle = min (configured idle) (serverHint - buffer)`
- Log a warning (via `queryLogger` or stderr) if the configured pool idle
  timeout exceeds the server's hint

### Implementation

Small change — extract one more field from the hints dictionary in
`Pipe.handshake`, store in Connection, reference in Pool.

### Changes

| File | Action |
|------|--------|
| `Connection/Type.hs` | Add `serverIdleTimeout :: Maybe Int` to `Connection` |
| `Connection/Pipe.hs` | Parse hint in `handshake`, store in Connection |
| `Pool.hs` | Cap idle timeout based on server hint |
| `Bolty.hs` | Export `connectionServerIdleTimeout` accessor |
| `test/Main.hs` | Unit test: hint parsing |
| `integration/Main.hs` | Integration: verify hint is parsed (Neo4j 5 sends it) |

---

## Phase 18: Streaming Decode (bolty-streamly)

### Goal

Combine the streaming PULL (`bolty-streamly`) with the `RowDecoder`
(`Database.Bolty.Decode`) so callers get `Stream IO a` instead of
`Stream IO Record`, with per-row decoding happening inside the stream
unfold — no buffering.

### Design

New functions in `Database.Bolty.Streamly`:

```haskell
-- Core
queryStreamAs  :: RowDecoder a -> Connection -> Text -> IO (Stream IO a)
queryStreamPAs :: RowDecoder a -> Connection -> Text -> HashMap Text Ps -> IO (Stream IO a)

-- Pool
withPoolStreamAs  :: BoltPool -> RowDecoder a -> Text -> (Stream IO a -> IO b) -> IO b
withPoolStreamPAs :: BoltPool -> RowDecoder a -> Text -> HashMap Text Ps -> (Stream IO a -> IO b) -> IO b

-- Routing
withRoutingStreamAs  :: RoutingPool -> AccessMode -> RowDecoder a -> Text -> (Stream IO a -> IO b) -> IO b
withRoutingStreamPAs :: RoutingPool -> AccessMode -> RowDecoder a -> Text -> HashMap Text Ps -> (Stream IO a -> IO b) -> IO b

-- Session
sessionReadStreamAs   :: Session -> RowDecoder a -> Text -> (Stream IO a -> IO b) -> IO b
sessionWriteStreamAs  :: Session -> RowDecoder a -> Text -> (Stream IO a -> IO b) -> IO b
-- (+ P variants with params)
```

### Implementation

- `queryStreamPAs` sends RUN, captures `successFields` (column names),
  then creates a stream where the unfold step decodes each Record through
  `decodeRow decoder columns`. On `Left DecodeError`, `throwIO`.
- This is nearly identical to the existing `queryStreamP` + `pullStream`,
  but the unfold step wraps each `RRecord` through the decoder before yielding.
- Factor out a shared `pullStreamWith :: (Record -> IO a) -> Connection -> IO (Stream IO a)`
  that both `pullStream` (identity transform) and the decoded variant use.

### Changes

| File | Action |
|------|--------|
| `bolty-streamly/Streamly.hs` | Add all `*As` / `*PAs` functions, factor out `pullStreamWith` |
| `bolty-streamly/test/Main.hs` | Type-level tests for new functions |
| `bolty-streamly/integration/Main.hs` | Integration: `queryStreamAs` decodes rows correctly |

### Dependencies

- `bolty-streamly` already depends on `bolty` which exports `RowDecoder`,
  `decodeRow`, `DecodeError`
- `queryStreamPAs` needs column names from the RUN response. Currently
  `queryStreamP` calls `requestResponseRunIO` and discards the result.
  Change to capture `successFields` from the response (same pattern as
  `queryPWithFieldsIO` in bolty core).

---

## Phase order

```
Phase 14 (Query logging + timing)
  |
  v
Phase 15 (Typed notifications)
  |
  v
Phase 16 (Typed query statistics)
  |
  v
Phase 17 (Server hint processing)

Phase 18 (Streaming decode) — independent, can run in parallel with 15-17
```

Phase 14 first because the logging callback is the instrumentation point
that Phase 15 also hooks into. Phases 15-17 build on each other in the
same metadata parsing area. Phase 18 is independent.

---

## Non-goals (for now)

- **Typed plan/profile structures**: These are complex nested trees only
  returned with EXPLAIN/PROFILE queries. Keeping them as raw `Maybe Ps`
  is fine — callers who use EXPLAIN are already doing advanced debugging
  and can inspect the Ps directly.
- **`qid` (query ID)**: Only needed for multiplexed transactions (multiple
  concurrent queries on one connection). No driver in the ecosystem uses this.
