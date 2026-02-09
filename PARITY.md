# Feature Parity: Haskell Driver vs PHP Neo4j Driver

Comparison date: 2026-02-09

Reference: `/home/philippe/Projects/new-neo4j-driver/neo4j-php-client`

## Neo4j Database Versions Tested

| Version | PHP Driver | Haskell Driver |
|---|---|---|
| Neo4j 4.4 | Tested (enterprise cluster) | Tested (4.4-community) |
| Neo4j 5.x | Tested (5.23-community, 5-enterprise) | Tested (5-community) |
| Neo4j Aura | Tested | Not tested |

## Bolt Protocol Versions

| | PHP Driver | Haskell Driver |
|---|---|---|
| Negotiated | 4.4 through 5.4 | 4.1 through 5.0 |
| Version compression | Yes (4.3+) | Yes (4.3+) |

The Haskell driver's version validation rejects anything above Bolt 5.0.

## Feature Comparison

| Feature | PHP | Haskell | Notes |
|---|---|---|---|
| Basic auth | Yes | Yes | |
| Bearer auth | Yes | Type defined, untested | |
| Kerberos auth | Yes | Type defined, untested | |
| No auth | Yes | Yes | Untested in integration |
| Connection pooling | Yes | Yes | resource-pool based |
| Retry on transient failures | Yes | Yes | withRetryTransaction, exponential backoff |
| Managed transactions | Yes | Yes | withTransaction |
| Unmanaged transactions | Yes | Yes | begin/commit/rollback |
| Auto-commit queries | Yes | Yes | query/queryP |
| Routing / clustering | Yes | Types only, not functional | |
| Bookmarks | Yes | No | Needed for causal consistency |
| TLS/SSL | Yes | Yes | Via crypton-connection |
| Graph types (Node, Relationship, Path) | Yes | Yes | |
| Temporal types (Date, Time, DateTime, etc.) | Yes | Yes | All 7 types |
| Spatial types (Point2D, Point3D) | Yes | Yes | |
| Re-authentication (Bolt 5.1+) | Yes | No | |
| Impersonation | Yes | No | |
| Notification filters | Yes | No | |
| Auth pipelining (Bolt 5.1+) | Yes | No | |
| Server state machine | Yes | Yes | IORef-based |
| Connection health checks | Yes | Yes | Ping on checkout |
| HTTP protocol | Yes | No | Not planned (Bolt-only driver) |

## Key Gaps (priority order)

1. ~~**Multi-version testing**~~ -- tested against neo4j:5-community and neo4j:4.4-community
2. **Bolt 5.1-5.4 support** -- version validation caps at 5.0
3. **Bookmarks** -- required for causal consistency across transactions
4. **Routing** -- required for cluster deployments
5. **Re-authentication and impersonation** -- Bolt 5.1+ features
