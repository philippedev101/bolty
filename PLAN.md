# Next Phase Plan

Based on research of the PHP Neo4j driver (laudis/neo4j-php-client) and gaps in bolty.

## Phase 9: Bookmark Management

The core missing piece for cluster correctness. Without bookmarks, read-after-write across different servers can return stale data.

### What to build

- `BookmarkManager` — mutable holder (`IORef (Set Text)`) that tracks bookmarks within a session
- On `COMMIT` SUCCESS response, extract `bookmark` from metadata and store it
- On `BEGIN` and auto-commit `RUN`, pass accumulated bookmarks to server
- `Session` type that bundles: Pipe (or Pool) + BookmarkManager + AccessMode + database name
- Public API:
  ```haskell
  data Session
  createSession :: BoltPool -> SessionConfig -> IO Session
  -- or for routing:
  createRoutingSession :: RoutingPool -> SessionConfig -> IO Session

  data SessionConfig = SessionConfig
    { database    :: Maybe Text
    , accessMode  :: AccessMode
    , fetchSize   :: Int64
    , bookmarks   :: [Text]  -- initial bookmarks
    }

  withSession :: Session -> BoltActionT IO a -> IO a
  getLastBookmark :: Session -> IO [Text]

  -- Managed transactions (recommended API, matches PHP driver)
  readTransaction  :: Session -> (TransactionHandle -> IO a) -> IO a
  writeTransaction :: Session -> (TransactionHandle -> IO a) -> IO a
  ```

### Files to change

- `Database.Bolty.Session` (NEW) — Session type, SessionConfig, managed transactions
- `Database.Bolty.Connection.Type` — add bookmark extraction to commit response handling
- `Database.Bolty.Message.Response` — extract bookmark from SUCCESS metadata
- `Database.Bolty` — re-export Session API
- `test/Main.hs` — unit tests for bookmark serialization
- `integration/Main.hs` — integration tests: bookmark propagation across sessions

### PHP driver reference

PHP uses `BookmarkHolder` (mutable) passed into every transaction. On commit, `$content['bookmark']` is extracted and stored. On BEGIN/RUN, `$holder->getBookmark()->values()` is included in extras.


## Phase 10: Graceful Failover

Currently if a server is down, the driver fails immediately. Should try the next server.

### What to build

- `withRoutingConnection`: on connection failure, try next address in round-robin order before giving up
- `refreshRoutingTable`: try multiple router addresses (not just the seed) when refreshing
- On `NotALeader` error during a write: invalidate routing table cache, refresh, retry on new leader
- On `TransientError`: retry via existing retry logic (already works)

### Files to change

- `Database.Bolty.Routing` — add multi-address failover in `withRoutingConnection`, `refreshRoutingTable`
- `Database.Bolty.Connection.Type` — add `NotALeader` pattern to `isTransient` or a new `isRoutingError` check
- `integration/Main.hs` — test failover (hard to test without killing containers, but can test retry logic)


## Phase 11: Connection Validation

Improve pool connection health checking. Currently `ping` sends a RESET, but there's no retry if a checked-out connection is dead.

### What to build

- On `withConnection` checkout: if the first operation fails with a connection error, discard the connection, checkout a fresh one, and retry once
- Track server state in-memory (already done via IORef). Skip ping for connections known to be in Ready state with recent activity
- Add configurable validation strategy to PoolConfig (ping always, ping if idle > N seconds, no validation)

### Files to change

- `Database.Bolty.Pool` — enhance `withConnection` with retry-on-dead logic
- `Database.Bolty.Connection.Type` — add validation strategy to PoolConfig


## Phase 12: bolty-streamly Integration with Routing

The streaming module should work transparently through routing pools.

### What to build

- `withRoutingStream` that acquires a routed connection and returns a streamly Stream
- Ensure fetch-size based pagination works through the routing layer
- Session-aware streaming that propagates bookmarks

### Files to change

- `bolty-streamly/src/Database/Bolty/Streamly.hs` — add routing-aware stream functions
- May need to depend on bolty's Routing module


## Phase 13: LOGON/LOGOFF (BOLT 5.1+)

Requires extending supported protocol versions beyond 5.0.

### Prerequisite

- Relax version validation to accept BOLT 5.1+ (currently rejects `major == 5 && minor > 0`)
- Update version negotiation to offer 5.1-5.4 range
- This is a non-trivial change since BOLT 5.1+ may have other wire-level differences

### What to build

- Detect negotiated version after handshake
- For BOLT 5.1+: split HELLO into HELLO (user_agent only) + LOGON (credentials)
- Add LOGOFF message type for re-authentication
- Pipeline HELLO+LOGON (send both before reading responses)
- `Session`-level re-authentication: LOGOFF + LOGON to switch users without reconnecting

### Files to change

- `Database.Bolty.Connection.Version` — accept 5.1+
- `Database.Bolty.Connection.Pipe` — version-aware handshake (HELLO vs HELLO+LOGON)
- `Database.Bolty.Message.Request` — add RLogon, RLogoff constructors
- `Database.Bolty.Connection.Type` — store negotiated version for feature detection


## Phase 14: TELEMETRY (BOLT 5.4+)

Low priority. The PHP driver opts out by default. Mostly a protocol compliance item.

### What to build

- Add TELEMETRY message (tag 0x54) with API usage metric
- Send after session creation to report which API surface was used
- Respect opt-out via environment variable or config flag
- Only send when negotiated version >= 5.4

### Files to change

- `Database.Bolty.Message.Request` — add RTelemetry constructor
- `Database.Bolty.Session` — send telemetry on session creation (if enabled)


## Phase 15: Haddock Documentation

All three packages need doc comments on public API.

### Packages

1. **packstream** — `Data.PackStream`, `Data.PackStream.Ps`, `Data.PackStream.Integer`, `Data.PackStream.Result`
2. **bolty** — `Database.Bolty` (main), `Database.Bolty.Pool`, `Database.Bolty.Routing`, `Database.Bolty.Session` (new)
3. **bolty-streamly** — `Database.Bolty.Streamly`

### What to do

- Add Haddock comments (`-- |`) to every exported function, type, and constructor
- Add module-level documentation with usage examples
- Ensure `stack haddock` builds without warnings
- Add a `@since 2.0` annotation for new APIs


## Implementation Order

| Phase | Feature | Priority | Depends on |
|-------|---------|----------|------------|
| 9 | Bookmark management + Session | High | — |
| 10 | Graceful failover | High | — |
| 11 | Connection validation | Medium | — |
| 12 | bolty-streamly + routing | Medium | Phase 9 (Session) |
| 13 | LOGON/LOGOFF (5.1+) | Low | Version extension |
| 14 | TELEMETRY (5.4+) | Low | Phase 13 |
| 15 | Haddock docs | Medium | After API stabilizes |

Phases 9-11 can be done in parallel. Phase 12 depends on the Session API from phase 9. Phases 13-14 require extending BOLT version support beyond 5.0. Phase 15 should be done last after the API is stable.
