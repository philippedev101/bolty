# Neo4j Haskell Driver - TODO

## Phase 1: Fix PackStream serialization bugs
Without these fixes the driver cannot communicate with a real Neo4j server.

- [x] Fix `putList'` TAG_LIST_8 size encoding (uses `putWord16be`, should be `putWord8`)
- [x] Fix `putDictionary` TAG_DICTIONARY_8 size encoding (uses `putWord16be`, should be `putWord8`)
- [x] Fix `putDictionary` dead code: duplicate `len < 0x10000` guard means TAG_DICTIONARY_16 is unreachable
- [x] Fix dictionary key encoding: `getPs`/`putPs` use `Binary Text` (length-prefixed) instead of PackStream string format for dictionary keys — server responses will fail to parse
- [x] Implement `PsStructure` serialization in `putPs` (currently commented out)
- [x] Implement `PsStructure` deserialization in `getPs` (currently commented out — needs `tryStructure`)
- [x] Fix `putPSInteger` missing upper bounds on guards (128 wraps to -128 in Int8)
- [x] Add round-trip tests for structures, large integers, bytes, and fixed dictionary/list sizes

## Phase 2: BOLT message framing (chunking)
The BOLT protocol wraps messages in chunks. Without this layer, nothing can be sent/received.

- [x] Chunk encoder already implemented in `sendRequest` (splits into 65535-byte chunks with 2-byte headers)
- [x] Chunk decoder already implemented in `receiveResponse` (reads chunks until 0x0000 terminator)
- [x] Fix `Connection.send` double-encoding bug (was calling `Binary.encode` on raw bytes, adding 8-byte length prefix)

## Phase 3: HELLO handshake and authentication
After version negotiation, the server expects a HELLO message with auth before accepting queries.

- [x] HELLO already sent after version handshake in `Pipe.connect`
- [x] Fix HELLO serialization: remove double structure wrapping, remove spurious "extra" key, add routing field
- [x] Extract server_agent and connection_id from HELLO success response into Pipe
- [x] Scheme (Basic/Bearer/Kerberos/None) authentication already wired into HELLO
- [x] GOODBYE already sent on `Pipe.close` for new versions
- [x] Add message serialization round-trip tests

## Phase 4: Server state machine
Track connection state to prevent invalid operations and enable proper error recovery.

- [x] Use IORef for mutable server state tracking in Pipe
- [x] Validate state before sending requests (BEGIN requires Ready, COMMIT/ROLLBACK require TXready, etc.)
- [x] Update server_state after each request/response (Ready→Streaming, Ready→TXready, etc.)
- [x] Set Failed state on failure responses, reset to Ready via RESET
- [x] Add InvalidState error type with current state and operation name

## Phase 5: Robustness and error handling
- [x] `withTransaction`: catch exceptions and rollback before re-throwing
- [x] Automatic RESET after failed queries (already implemented in response handlers)
- [x] Connection health checks (detect broken connections)
- [x] Configurable retry logic for transient failures (`RetryConfig`, `withRetryTransaction`, `withTransaction'`)

## Phase 6: Connection pooling
- [x] Connection pool using `resource-pool` library (`BoltPool` type)
- [x] Configurable max connections and idle timeout via `PoolConfig`
- [x] `withConnection` bracket pattern for safe pool usage
- [x] `createPool` / `destroyPool` lifecycle management
- [x] Re-exported from `Database.Bolty`

## Phase 7: Structure deserialization
- [x] Manual PackStream instances for all structure types (Node, Relationship, UnboundRelationship, Path)
- [x] Manual PackStream instances for temporal types (Date, Time, LocalTime, DateTime, DateTimeZoneId, LocalDateTime, Duration)
- [x] Manual PackStream instances for spatial types (Point2D, Point3D)
- [x] Bolt fromPs dispatches by structure tag (no more silent BoltNull)
- [x] Unit tests for structure round-trips (16 tests)
- [x] Integration tests for graph/temporal/spatial queries (5 tests)

## Phase 8: Integration tests and polish
- [x] Integration tests against a real Neo4j instance (docker-compose setup)
- [x] Multi-version testing (Neo4j 5 and 4.4 via docker-compose, env-configurable port)
- [x] Test all auth schemes (Basic, None tested; Bearer/Kerberos require Enterprise edition)
- [x] Test transaction edge cases (rollback on error, nested queries)
- [ ] Haddock documentation on public API
- [x] Routing support for Neo4j cluster deployments (ROUTE message, RoutingTable, RoutingPool, full 4.4+5 coverage)
- [x] ~~Benchmark suite~~ — not useful; driver is network-bound, profiling already done during `persist` selection
