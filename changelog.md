# Changelog for `bolty`

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to the
[Haskell Package Versioning Policy](https://pvp.haskell.org/).

## 0.4.0.0 - 2026-12-10

`bolty 0.4.0.0` moves the primary query API to a static-dispatch `effectful` effect (`Bolty :> es`, with `Database.Bolty.Mtl` for `mtl` / `transformers` stacks), adds `O(1)` single-row query helpers (`queryOne`, `queryMaybe`) and effect-polymorphic transactions (`withBoltTransaction`, `withBoltReadTransaction`), and introduces full observability hooks (`queryErrorLogger`, `poolEventLogger`, `routingPoolCounters`).

Under the hood, this release removes transformer overhead from the Bolt receive loop, hardens async-exception and `ExceptT`/`MaybeT` cancellation safety across wire round-trips and transactions, eliminates cluster routing and pool eviction races, tightens session/database and abstract-handle encapsulation, fixes `EXPLAIN`/`PROFILE` `EstimatedRows` and Neo4j transient-retry compliance, and drops unused dependencies and dead APIs.

### Breaking
- Migrated the primary query API from `mtl` (`newtype BoltM`) to a static-dispatch `effectful` effect (`data Bolty :: Effect`, `effectful-core >= 2.3 && < 2.8`) so `effectful` applications can compose Neo4j queries directly inside `Eff es` without `ReaderT`/`liftIO` boilerplate or exposing `IOE :> es` to business logic:
  - `BoltM` is now `type BoltM = Eff '[Bolty, IOE]`; `runBolt` still runs a `BoltM` action against a `Connection`, and `runBolty :: IOE :> es => Connection -> Eff (Bolty ': es) a -> Eff es a` discharges `Bolty` inside any larger `Eff` stack.
  - All query functions and `withBoltTransaction` / `withBoltReadTransaction` / `withBoltTxMode` now require only `Bolty :> es` (no `IOE :> es` constraint).
  - Connection management functions (`connect`, `close`, `reset`, `ping`, `logon`, `logoff`, `sendTelemetry`, `setState`, `getState`, `touchConnection`, `connectionLastActivity`) now take concrete `IO` signatures, eliminating monad-transformer indirection on the wire hot path.
  - Users on `mtl` / `transformers` can switch imports to the new `Database.Bolty.Mtl` module (`BoltMtl`, `runBoltMtl`, and `(MonadIO m, MonadReader Connection m)` wrappers).
- Renamed `Database.Bolty.Admin` to `Database.Bolty.Guarded` and removed its re-exports from `Database.Bolty`, making it clear that these are guarded transaction wrappers (read-only verification and two-step confirmed writes) rather than database user-administration tools and keeping the root namespace focused on core driver APIs.
- Wire timeouts now throw `TimeOut` (`Database.Bolty.Connection.Type.Error`) instead of an untyped `userError` `IOException`, so callers and retry logic can match timeout failures structurally without inspecting exception text.
- Added observability hooks to configuration records: `queryErrorLogger :: Maybe (QueryErrorLog -> IO ())` on `Config` and `Connection`, and `poolEventLogger :: Maybe (PoolEvent -> IO ())` on `PoolConfig`.
- `Scheme.Kerberos` now takes a `!Credentials` argument (`Kerberos !Credentials`) and encodes both `principal` and `credentials` per the Bolt specification, and `PackStream Scheme` now encodes/decodes the Bolt auth dictionary directly instead of generic constructor tags.
- `createRoutingSession` now inherits the routing pool's target database (`rpRoutingDb`) when `SessionConfig.database` is `Nothing` and throws `WrongMessageFormat` when an explicit `Just db` does not match `rpRoutingDb`, preventing transactions from silently routing with one database's topology while executing against another. `Database.Bolty.Session` now exports `Session` abstractly, and all abstract handle types (`BoltPool`, `CheckedOutConnection`, `RoutingPool`, `Session`) expose plain read-only accessor functions rather than raw record selectors so Haskell record-update syntax cannot bypass pool or session invariants.
- Removed unused/redundant API surface to keep the library lean and eliminate `UndecidableInstances` and orphan instances: dropped `ToBolt` (use `Data.PackStream.Ps.toPs` directly), `psDecode`, the unread `SessionConfig.accessMode` field, and `Error.NonboltyError`; refactored internal `ValidatedConfig` to wrap `Config` instead of duplicating `Config`'s fields; folded `Database.Bolty.Connection.Instances` directly into `Database.Bolty.Connection.Type`; hid 3 unused internal modules (`Database.Bolty.Util`, `Database.Bolty.Connection.Config`, `Database.Bolty.Connection.Connection`) into `other-modules`.

### Added
- Single-row query helpers `queryOne`, `queryOneWith`, `queryMaybe`, and `queryMaybeWith` in both `Database.Bolty` and `Database.Bolty.Mtl`, avoiding `Vector` traversal when only the first row is needed (`O(1)` decode of row 0).
- Effect-polymorphic transaction helpers `withBoltTransaction`, `withBoltReadTransaction`, and `withBoltTxMode` in `Database.Bolty` so explicit transactions can stay inside `Eff es` without dropping down to `IO`.
- `Database.Bolty.Mtl` public compatibility module (`BoltMtl`, `runBoltMtl`, `askConnection`, `withBoltConnection`, query helpers, and `withTransactionMtl` / `withReadTransactionMtl` / `withTxModeMtl` using `MonadMask`).
- End-to-end observability seams for OpenTelemetry and structured logging (`bolty-otel`): `QueryErrorLog(..)` via `queryErrorLogger` (covering failed queries and transaction lifecycle commands), `PoolEvent(..)` (`PoolConnectFailed`, `PoolValidationFailed`, `PoolLifetimeRecycle`, `PoolRetriesExhausted`) via `poolEventLogger`, and live `routingPoolCounters`.

### Changed
- Dropped unused dependencies `extra`, `split`, and `word8` for a smaller dependency footprint and faster builds.

### Fixed
- **Performance:** Removed per-record `ExceptT`/`MonadPipe` transformer overhead on the Bolt wire receive loop by running wire I/O directly in `IO` (avoiding `effectful` interpreter overhead on the hot path), and switched message chunking to `Data.ByteString.Builder`.
- **Plan/Profile parsing and retry classification:** Fixed `parsePlan`/`parseProfile` reading `EstimatedRows` from Neo4j's `args` dictionary (falling back to top-level `estimatedRows`); excluded `Neo.TransientError.Transaction.Terminated` and `Neo.TransientError.Transaction.LockClientStopped` from `isTransient` retries per the Neo4j driver specification; preserved non-security `RFailure` codes during handshake/LOGON instead of collapsing them into `AuthentificationFailed`.
- **Async-exception and transaction safety:** Masked complete Bolt wire round-trips and explicit transaction lifecycles so async exceptions cannot desynchronize sockets or leak pool slots; switched `withBoltTxMode` and `withTxModeMtl` to `generalBracket` so `ExceptT`/`MaybeT` aborts roll back cleanly; propagated `SomeAsyncException` across all catch sites instead of swallowing cancellation; prevented `connect` socket leaks and pool counter drift under exceptions.
- **Connection and pool reliability:** Preserved multi-address DNS fallback on connect timeouts while bounding total connect duration to `Config.timeout`; validated `timeout`, `fetchSize`, `maxConnections`, and `idleTimeout` strictly before use; bounded `maxLifetime` connection recycling and handled `NaN`/infinite/non-positive limits safely; tracked closed state in `destroyPool` so new checkouts and woken waiters fail fast without opening throwaway connections while in-flight connections close cleanly on return; recovered stale idle sockets on `BEGIN` without risking duplicate execution after a post-`COMMIT` timeout; returned healthy connections to the pool when a transaction rolled back cleanly.
- **Cluster routing hardening:** Eliminated races between routing table refresh, invalidation, pool creation, and eviction via atomic `IORef` state transitions; evicted and destroyed per-address pools for servers removed from the cluster; invalidated routing tables on `Neo.TransientError.General.DatabaseUnavailable`, empty-role tables, and sole-writer failover; forwarded `RoutingSpec` context on Bolt `ROUTE` messages; validated IPv6 seed addresses and strict `1..65535` ports; failed fast on fatal auth/version errors and post-destroy calls.
- **JSON & PackStream fidelity:** Preserved Neo4j temporal and spatial values (`Date`, `Time`, `LocalTime`, `DateTime`, `DateTimeZoneId`, `LocalDateTime`, `Duration`, `Point2D`, `Point3D`) during `psToAeson` / `parsePs` and `Node`/`Relationship` JSON round-trips instead of serializing them as `null`; rejected extra keys in speculative typed JSON parsing so plain user maps never lose fields; eliminated exponential backtracking on deeply nested malformed JSON; replaced a partial `error` in `queryProfile` with `WrongMessageFormat`.

## 0.3.0.0 - 2026-12-09

### Breaking
- `BoltPool`, `CheckedOutConnection`, and `RoutingPool` are now exported abstractly from `Database.Bolty.Pool`, `Database.Bolty.Routing`, and `Database.Bolty` (retaining read-only accessors `bpRetryConfig`, `cocConnection`, and `rpPoolConfig`) so internal pool state fields cannot break PVP in future releases.
- `Discard.qid` in `Database.Bolty.Message.Request` changed from `Int64` to `Maybe Int64` (matching `Pull.qid` and the Bolt 4/5 specification).
- Removed the empty placeholder module `Database.Bolty.Connection.Server`.

### Added
- Derived `MonadThrow`, `MonadCatch`, and `MonadMask` on `BoltM` (via boot library `exceptions >= 0.10 && < 0.11`) and exported `askConnection` and `withBoltConnection` from `Database.Bolty`.
- Promoted `Database.Bolty.Value.Type` to the public API and re-exported the Bolt value type names (`Node`, `Relationship`, `UnboundRelationship`, `Path`, `Date`, `Time`, `LocalTime`, `DateTime`, `DateTimeZoneId`, `LocalDateTime`, `Duration`, `Point2D`, `Point3D`) plus `decodeRow`, `decodeRows`, and `lookupField` from `Database.Bolty`.
- Added internal Bolt 4+ streaming primitives (`requestRunStreamIO`, `requestRunStreamWithModeIO`, `requestPullBatchIO`, `requestDiscardIO`, `fireStreamLogger`, `mkRunAutoCommitWithMode`, `defaultDiscard`, `successQid`, `safeReset`) for `bolty-streamly`.
- Require `packstream-bolt >= 0.1.1.0 && < 0.2` (for the `TAG_STRING_32` fix on strings >= 65,536 bytes).

### Fixed
- **Protocol and framing:** rejected `0x00000000` and non-zero upper 16 bits in handshake `versionAccepted`, eliminated `Word8` subtraction underflow, replaced O(N^2) chunk concatenation in `receiveResponse` with O(N) accumulation, marked connections `Defunct` on wire or parse failures, enforced Bolt state transitions and Bolt 5.1+ checks, and passed `qid` on follow-up `PULL`s in `timedQuery`.
- **Transactions and errors:** stopped auto-resetting `Failed -> Ready` on `RFailure` inside explicit transactions (`TXready`/`TXstreaming`) so caught errors cannot silently switch follow-up writes to auto-commit; wrapped `commitTx` with rollback on exception; fixed `tryRollback` in `TXstreaming`; wrapped `RFailure` cleanup in `safeReset` so server disconnects do not mask `ResponseErrorFailure`.
- **Pooling and lifecycle:** pinned checked-out connections in `BoltPool` until `releaseConnection`/`releaseConnectionOnError` under `mask_` so GHC GC finalizer ordering cannot close a socket FD before a caller's stream finalizer runs; fixed socket/connection leaks on connect/timeout/handshake/close/routing refresh; iterated all `getAddrInfo` addresses for IPv6-to-IPv4 fallback; checked `Ready` state on release to prevent pool poisoning; acquired fresh connections per retry attempt; made post-commit telemetry atomic and best-effort; guarded retry loops against non-positive limits; wrapped `timedQuery` eventlog `START`/`STOP` markers in `bracket_`.
- **Routing and messages:** preserved `RoutingSpec` in `createRoutingPool`; fixed `setRouting`/`setHostPort` dropping `fetchSize`; included `IOException`/`TimeOut` in `isServerUnavailable`; passed `rpRoutingDb` in `withRoutingTransaction`; prevented duplicate pool leaks in `getOrCreatePool`; supported bracketed IPv6 in `parseAddress`; omitted `Nothing` optional fields instead of encoding `PsNull` in `Begin`/`Run`; fixed `UserAgent.toBinary` and `fromPsToRunRequest`; accepted optional Bolt `PULL`/`RUN` metadata fields and parsed `qid`.
- **Values and decoding:** replaced `floatingOrInteger` with O(1) `toBoundedInteger` to prevent OOM on huge JSON exponents; preserved nanoseconds in `utcTime`; supported native `BoltDate`/`BoltLocalTime`/`BoltTime` in `day`/`timeOfDay`; bounds-checked field lookup; derived `containsUpdates`/`containsSystemUpdates` from mutation counters; fixed off-by-one integer range helpers.
- **Packaging and tests:** expanded `bolty-test` to 364 tests and `bolty-integration` to 217 tests, added PVP bounds to test suites, moved `readme.md` and `changelog.md` to `extra-doc-files`, derived the default `user_agent` version from `Paths_bolty.version`, updated `readme.md` and Haddock examples/links, and fixed `-Weverything -Werror` warnings including `Data.List.foldl'` on GHC 9.10+.

## 0.2.0.0

- New `Database.Bolty.AccessMode` module: `AccessMode = ReadAccess | WriteAccess` with a single `PackStream` instance. Re-exported from `Database.Bolty`.
- New `Database.Bolty.Admin` module with gated transaction primitives for admin tools, CLIs, and migrations: `withReadOnlyTransaction` and `withConfirmedWriteTransaction` (plus pool variants), `ReadOutcome` / `WriteOutcome` types, `totalAffected`, `describeReadOutcome` / `describeWriteOutcome`.
- New transaction primitives in `Database.Bolty`: `withReadTransaction` and `withReadTransaction'` (un-gated read tx with cluster routing-to-follower and server-side enforcement), public `withTxMode :: AccessMode -> ...`, `withRetryTransactionMode :: AccessMode -> ...`.
- New public Aeson interop: `parsePs`, `psToAeson`, `propsToAeson`, `propsFromAeson`.
- New exports `renderPlan` (from `Database.Bolty.Plan`) and `formatStatsLine` (from `Database.Bolty.Stats`).
- New `Show QueryMeta` instance.
- **Breaking**: `Begin.mode`, `RunExtra.mode`, `RunAutoCommitTransaction.mode` are now `AccessMode` instead of `Char`. Use `ReadAccess` / `WriteAccess` instead of `'r'` / `'w'`.
- **Breaking**: `withTxMode` and `withRetryTransactionMode` take `AccessMode` instead of `Char`.
- **Breaking**: `Database.Bolty.Tx` module renamed to `Database.Bolty.Admin`. `totalAffected` moved from `Database.Bolty.Stats` to `Database.Bolty.Admin` (re-export from `Database.Bolty` is unchanged).
- **Breaking**: `AccessMode(..)` no longer re-exported from `Database.Bolty.Routing`. Import from `Database.Bolty.AccessMode` or `Database.Bolty`.
- **Breaking**: Internal helper `fromPsMode` removed.
- Fix: `Begin.fromPs`, `RunExtra.fromPs`, and the autocommit RUN decoder now accept wire dicts where the optional `mode` key is absent (defaulting to `WriteAccess` per the Bolt spec). Previously bolty rejected spec-compliant peers that omitted the default.
- Fix: `withReadOnlyTransaction` opens BEGIN with `mode='r'` (was `mode='w'`) for cluster read routing and server-side write rejection on Neo4j 5+.
- Fix: pool-variant transaction helpers capture pool-acquire failures in the returned `Either` instead of propagating them as exceptions.
- 15 new direct `AccessMode` unit tests covering encode/decode round-trips, rejection of invalid `Ps` shapes, `Bounded` / `Enum` exhaustion, and parent-message decoders for the spec-default and rejection paths on `Begin`, `RunExtra`, and the autocommit `RUN`. bolty-test: 320 → 335 passing.

## 0.1.1.0

- Added `ToJSON`/`FromJSON` instances for all Bolt value types (`Bolt`, `Node`, `Relationship`, `UnboundRelationship`, `Path`, temporal and spatial types).
- Added `fetchSize` and `maxLifetime` to `PoolConfig` and switched record accumulation to `GrowVec`.
- Fixed NOOP chunk handling in `receiveResponse`.

## 0.1.0.2

- Fix pool crash on machines with more than 10 CPU cores (set numStripes to 1)
- Add `acquireConnection`, `releaseConnection`, `releaseConnectionOnError` for manual connection lifetime management
- Add `acquireRoutingConnection` for routing-aware manual connection acquisition
- Expose `Session(..)` and `SessionPool(..)` constructors
- Fix `sigLocalDateTime` tag (was 0x66, now 0x64)
- Send `patch_bolt: ["utc"]` in HELLO for BOLT 4.x connections
- Complete `psToBolt`/`boltToPs` for all 13 structure types

## 0.1.0.1

- Fix dependency name: packstream renamed to packstream-bolt

## 0.1.0.0

- Initial release
- BOLT protocol versions 4.4 through 5.4
- Connection pooling via resource-pool
- Routing support with TTL-based caching
- Transaction support with automatic retry logic
- All Neo4j graph types: Node, Relationship, Path
- All Neo4j temporal types: Date, Time, LocalTime, DateTime, DateTimeZoneId, LocalDateTime, Duration
- Spatial types: Point2D, Point3D
- Typed record decoding with FromBolt/ToBolt typeclasses
- ResultSet with groupByField
- Query plan and profile parsing
- TLS support via crypton-connection
