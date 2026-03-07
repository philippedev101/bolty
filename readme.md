# bolty

Native Haskell driver for [Neo4j](https://neo4j.com/) using the BOLT protocol (versions 4.4 through 5.4).

## Features

- Connection pooling with configurable idle timeout and health checks
- Server-side routing for Neo4j clusters
- Transactions with automatic retry on transient errors
- Typed record decoding via `FromBolt`/`ToBolt` typeclasses
- All Neo4j types: nodes, relationships, paths, temporal, spatial
- TLS support
- Query plan and profile inspection

## Quick start

```haskell
import qualified Database.Bolty as Bolt
import           Data.Default   (def)

main :: IO ()
main = do
  conn <- Bolt.connect def  -- localhost:7687, no auth
  result <- Bolt.runBolt conn $ do
    Bolt.query "RETURN 1 AS n"
  Bolt.close conn
  print result
```

## Connection pooling

```haskell
pool <- Bolt.createPool connConfig Bolt.defaultPoolConfig
Bolt.withConnection pool $ \conn ->
  Bolt.runBolt conn $ Bolt.query "MATCH (n) RETURN n LIMIT 10"
Bolt.destroyPool pool
```

## Transactions with retry

```haskell
Bolt.withRetryTransaction pool Bolt.defaultRetryConfig $ \conn ->
  Bolt.runBolt conn $ Bolt.query "CREATE (n:Person {name: 'Alice'})"
```

## License

Apache-2.0
