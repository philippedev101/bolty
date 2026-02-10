# Plan: API Overhaul

## Motivation

The current API has several problems:

1. **`BoltActionT` is a double error layer.** It wraps `ReaderT Pipe (ExceptT Error m)`, so every query returns `m (Either Error a)`. Then the caller typically pattern-matches on the Either and re-throws. The `run` function does exactly this: calls `runE` then throws on `Left`. This means errors go through `ExceptT` only to be immediately turned into exceptions anyway.

2. **`Pipe` is a confusing name and a leaky abstraction.** Every field is exported, including internal mutable state (`server_state`, `lastActivity`) and the raw TCP connection. Downstream code never needs these. The name "Pipe" is non-standard; every other database driver calls this a "Connection."

3. **Record decoding is unstructured.** The current API returns `V.Vector Record` where `Record = V.Vector Bolt`. Extracting typed values requires manual positional indexing or `lookupField` with a column name vector. There's no composable decoding layer, which leads to ugly adapter code downstream (as seen in the Timey project's `Util.hs`, `UtilMatch.hs`).

4. **Transaction control is imperative and error-prone.** `begin`, `commit`, `rollback` are all exported as separate operations. Users must get the bracketing right themselves, or use `withTransaction` which works but still lives inside `BoltActionT`.

5. **Code duplication.** `Routing.hs`, `Session.hs`, and `Bolty.hs` all have their own copies of begin/commit/rollback logic. The `BoltActionT` wrapper forces this pattern because each module needs to run the transformer differently.

## Design Principles

- **Server errors become exceptions.** Neo4j failures (`ResponseErrorFailure`, `AuthentificationFailed`, etc.) are exceptional conditions. They should be thrown as `IOException`-style exceptions, not returned in `Either`.
- **Decode errors stay as `Either`.** Turning a `Bolt` value into a domain type is a pure operation that can fail with a type mismatch. This stays as `Either DecodeError a`.
- **Connection is opaque.** Internal fields are hidden. Only accessor functions are exposed where needed (e.g., `connectionVersion` for version checks).
- **Bracket pattern for transactions.** `withTransaction :: Connection -> (Connection -> IO a) -> IO a` handles BEGIN/COMMIT/ROLLBACK automatically. No more separate `begin`/`commit`/`rollback` exports.
- **Explicit Connection passing.** Functions take `Connection` as a first argument instead of reading it from a `ReaderT` environment. This is simpler and makes the data flow obvious.
- **No MonadIO polymorphism on the query path.** The query and transaction functions operate in `IO`. Downstream code that needs a different monad can `liftIO`. This removes the typeclass dictionary overhead and simplifies signatures.

## Phases

### Phase 1: Rename Pipe to Connection (mechanical)

A pure rename with no semantic changes. Every other phase builds on this naming.

**Changes:**

- `Type.hs`: Rename `data Pipe` to `data Connection`
  - Keep `ConnectionWithTimeout` as-is (it's the raw TCP wrapper, different concept)
  - Rename field references throughout
- All modules: `Pipe` -> `Connection` in type signatures, pattern matches, variable names
  - `Pipe.hs` -> rename module to `Database.Bolty.Connection.Internal` (or keep filename, rename types)
  - `Pool.hs`: `Pool Pipe` -> `Pool Connection`, `(Pipe -> IO a)` -> `(Connection -> IO a)`
  - `Session.hs`: same
  - `Routing.hs`: same
  - `Bolty.hs`: export `Connection` instead of `Pipe`
- Tests and integration tests: update all references
- Keep `Pipe` as a type alias temporarily for backwards compatibility? **No** -- this is an internal driver, no external consumers. Clean break.

**Files:** Type.hs, Pipe.hs, Connection.hs, Pool.hs, Session.hs, Routing.hs, Bolty.hs, test/Main.hs, integration/Main.hs

### Phase 2: Make Connection opaque

Stop exporting `Connection(..)` with all fields. Export only the type and accessor functions.

**Changes:**

- `Type.hs`: Change export from `Connection(..)` to just `Connection`
- Add accessor functions to `Pipe.hs` (or a new `Connection.Accessors` module):
  ```haskell
  connectionVersion :: Connection -> Word32
  connectionAgent :: Connection -> Text
  connectionId :: Connection -> Text
  telemetryEnabled :: Connection -> Bool
  ```
- `Pool.hs` currently accesses `lastActivity` directly. Move the `writeIORef (lastActivity conn) now` logic into a `touchConnection :: Connection -> IO ()` function in `Pipe.hs`.
- `Session.hs` accesses no Connection fields directly (it goes through `P.*` functions). No changes needed.
- `Routing.hs` accesses no Connection fields directly. No changes needed.
- Integration tests that check `version` field: use `connectionVersion` accessor instead.

**Files:** Type.hs, Pipe.hs, Pool.hs, Bolty.hs, integration/Main.hs

### Phase 3: Drop BoltActionT from internal query path

Replace the internal query execution with plain `IO` functions that take `Connection` explicitly. This is the core change.

**New internal query signatures:**

```haskell
-- Connection.hs (was: Database.Bolty.Connection)
queryInternal :: Connection -> Text -> H.HashMap Text Ps -> IO SuccessPull
runStatement  :: Connection -> Text -> H.HashMap Text Ps -> IO SuccessRun
pullRecords   :: Connection -> IO SuccessPull
```

These functions:
- Take `Connection` as the first argument
- Call `requireState`, `flush`, `fetch`, `setState` directly (these already work in plain `MonadIO m`)
- Throw `Error` exceptions on failure (via `throwIO`)
- No `ExceptT`, no `ReaderT`

**Changes:**

- `Connection.hs`: Rewrite `querySL`, `requestResponseRun`, `requestResponsePull` as plain `IO` functions
  - Remove `MonadReader Pipe`, `MonadError Error` constraints
  - Replace `ask` with explicit `Connection` parameter
  - Replace `throwError` with `throwIO`
  - Replace `liftE $ P.requireState pipe ...` with `P.requireState pipe ...` (requireState already throws)
  - Replace `catchError` with `catch`/`try` from `Control.Exception`

Wait -- `P.requireState` currently uses `MonadPipe m` which is `(MonadIO m, MonadError Error m)`. We need to change its signature first.

**Prerequisite: Change Pipe.hs functions to throw instead of using MonadError:**

```haskell
-- Before:
requireState :: MonadPipe m => Connection -> [ServerState] -> T.Text -> m ()
-- After:
requireState :: Connection -> [ServerState] -> T.Text -> IO ()

-- Before:
flush :: MonadPipe m => Connection -> Request -> m ()
-- After:
flush :: Connection -> Request -> IO ()

-- Before:
fetch :: MonadPipe m => Connection -> m Response
-- After:
fetch :: Connection -> IO Response

-- Before:
sendRequest :: MonadPipe m => ConnectionWithTimeout -> Request -> m ()
-- After:
sendRequest :: ConnectionWithTimeout -> Request -> IO ()

-- Before:
receiveResponse :: MonadPipe m => ConnectionWithTimeout -> m Response
-- After:
receiveResponse :: ConnectionWithTimeout -> IO Response
```

All these functions replace `throwError` with `throwIO`. The `MonadPipe` type alias is removed entirely.

**Files:** Pipe.hs (change all signatures), Connection.hs (rewrite to plain IO), Type.hs (remove BoltActionT, liftE)

### Phase 4: Rewrite public query API

Replace the `BoltActionT`-based public API with plain functions.

**New public API:**

```haskell
-- Simple query, returns records only
query :: Connection -> Text -> IO (V.Vector Record)

-- Query with parameters
queryP :: Connection -> Text -> H.HashMap Text Ps -> IO (V.Vector Record)

-- Query returning full response (records + metadata)
query' :: Connection -> Text -> IO SuccessPull

-- Query with parameters, full response
queryP' :: Connection -> Text -> H.HashMap Text Ps -> IO SuccessPull
```

**Remove from exports:**
- `BoltActionT`
- `run`, `runE`
- `liftE`
- `begin`, `commit`, `rollback` (replaced by bracket-style transactions)

**Files:** Bolty.hs

### Phase 5: Rewrite transaction API

Replace imperative begin/commit/rollback with bracket-style.

**New public API:**

```haskell
-- Run an action inside an auto-commit transaction (no explicit BEGIN).
-- This is the current behavior of `query` outside a transaction.
-- No change needed, query already does auto-commit when in Ready state.

-- Run an action inside an explicit transaction.
-- BEGIN is sent before, COMMIT after. On exception, ROLLBACK.
withTransaction :: Connection -> (Connection -> IO a) -> IO a

-- Same but with retry on transient failures.
withRetryTransaction :: RetryConfig -> Connection -> (Connection -> IO a) -> IO a

-- Convenience: pool + retry transaction.
withTransaction' :: BoltPool -> (Connection -> IO a) -> IO a
```

The callback receives the same `Connection` (transactions happen on a single connection). The user calls `query conn "..."` inside the callback.

**Internal implementation:**

```haskell
withTransaction conn action = do
  beginTx conn
  result <- action conn `catch` \(e :: SomeException) -> do
    st <- getState conn
    when (st == TXready || st == TXstreaming) $
      catch (rollbackTx conn) (\(_ :: SomeException) -> pure ())
    throwIO e
  commitTx conn
  pure result
```

Where `beginTx`, `commitTx`, `rollbackTx` are internal (not exported).

**Changes to Connection.hs:**

`requestResponseRun` needs to know whether we're in a transaction (TXready) or auto-commit (Ready) to choose the right request type. It already checks `getState`, so this keeps working with the `Connection` parameter.

**Files:** Bolty.hs, Connection.hs, Session.hs, Routing.hs

### Phase 6: Rewrite Session module

Sessions currently use `BoltActionT IO a` for the user action. Change to callback style.

**New API:**

```haskell
readTransaction :: Session -> (Connection -> IO a) -> IO a
writeTransaction :: Session -> (Connection -> IO a) -> IO a
```

The user passes a callback that receives a `Connection` and runs queries on it:

```haskell
writeTransaction session $ \conn -> do
  query conn "CREATE (n:Person {name: $name})"
  query conn "RETURN 1"
```

**Internal changes:**

- `managedTransaction` acquires a pooled connection, runs `beginWithBookmarks` (as plain IO), executes the user callback, commits, extracts bookmark.
- No more `runExceptT . runReaderT . runBoltActionT` unwrapping.
- Telemetry logic stays the same, just uses plain IO.

**Files:** Session.hs, Bolty.hs

### Phase 7: Rewrite Routing module

Same pattern as Session: remove `BoltActionT` from internal transaction logic.

**Changes:**

- `getRoutingTable` becomes a plain IO function:
  ```haskell
  getRoutingTable :: Connection -> Maybe Text -> IO RoutingTable
  ```
- `withRoutingTransaction` callback becomes `(Connection -> IO a)`:
  ```haskell
  withRoutingTransaction :: RoutingPool -> AccessMode -> (Connection -> IO a) -> IO a
  ```
- Internal `beginTx`, `commitTx`, `rollbackTx` in Routing.hs: replace `BoltActionT` with plain IO calls to `P.flush`, `P.fetch`, etc.
- `refreshRoutingTable` no longer needs `runExceptT . runReaderT . runBoltActionT`.

**Files:** Routing.hs, Bolty.hs

### Phase 8: Remove BoltActionT entirely

After phases 3-7, nothing should reference `BoltActionT` anymore.

**Changes:**

- `Type.hs`: Remove `BoltActionT` newtype, `liftE` function
- `Type.hs`: Remove `MonadError Error`, `MonadReader Pipe` imports if unused
- `Bolty.hs`: Remove `BoltActionT`, `run`, `runE` from exports
- Clean up any remaining imports across all modules

**Files:** Type.hs, Bolty.hs, any stragglers

### Phase 9: Add Record decoding layer

Add a composable, type-safe way to decode query results. This is an additive change with no breaking modifications.

**New module: `Database.Bolty.Decode`**

```haskell
-- | Errors that can occur when decoding Bolt values into Haskell types.
data DecodeError
  = TypeMismatch { expected :: Text, got :: Text }
  | MissingField Text
  | IndexOutOfBounds Int Int  -- requested, actual length
  deriving (Show, Eq)

instance Exception DecodeError

-- | A decoder for a single Bolt value.
newtype Decode a = Decode { runDecode :: Bolt -> Either DecodeError a }
  deriving (Functor)

instance Applicative Decode where ...
instance Monad Decode where ...

-- | Primitive decoders
bool :: Decode Bool
int :: Decode Int64
float :: Decode Double
text :: Decode Text
bytes :: Decode BS.ByteString
nullable :: Decode a -> Decode (Maybe a)
list :: Decode a -> Decode (V.Vector a)
node :: Decode Node
relationship :: Decode Relationship

-- | Record decoder: extracts values by column position
class FromRecord a where
  fromRecord :: V.Vector Text -> Record -> Either DecodeError a

-- | Decode a single column by index
column :: Int -> Decode a -> V.Vector Text -> Record -> Either DecodeError a

-- | Decode a single column by name
field :: Text -> Decode a -> V.Vector Text -> Record -> Either DecodeError a
```

**Typed query function:**

```haskell
-- | Run a query and decode each record.
queryAs :: FromRecord a => Connection -> Text -> IO (V.Vector a)

-- | Run a query with params and decode each record.
queryPAs :: FromRecord a => Connection -> Text -> H.HashMap Text Ps -> IO (V.Vector a)
```

These throw `DecodeError` (as an exception) if any record fails to decode. For users who want `Either`, they can use:

```haskell
-- | Run a query and decode, returning Either for decode failures.
queryDecode :: FromRecord a => Connection -> Text -> IO (Either DecodeError (V.Vector a))
```

**Files:** New file `Decode.hs`, update Bolty.hs exports

### Phase 10: Absorb ConnectionWithTimeout

Currently `ConnectionWithTimeout` wraps `Network.Connection.Connection` + timeout. This is an implementation detail that leaks into the type signatures of `sendRequest`/`receiveResponse`.

**Changes:**

- Move `timeout_milliseconds` into `Connection` (the renamed Pipe)
- Remove `ConnectionWithTimeout` as a separate type
- `sendRequest`, `receiveResponse`, `sendPs` all take `Connection` directly instead of `ConnectionWithTimeout`
- `C.send`, `C.receiveBinary`, `C.receiveBytestring` take the timeout from the `Connection`

This simplifies the internal API and removes one level of wrapping.

**Files:** Type.hs, Pipe.hs, Connection/Connection.hs

## Migration path for downstream code

The Timey project (and similar downstream code) currently uses:

```haskell
-- Current pattern:
run pipe $ do
  records <- query "MATCH (n) RETURN n"
  -- manual record extraction...
```

After the overhaul:

```haskell
-- New pattern:
records <- query conn "MATCH (n) RETURN n"
-- or with decoding:
nodes <- queryAs @MyType conn "MATCH (n) RETURN n"
```

The `eitherToBoltAction`, `recordsHead`, `filterNullRecord`, `groupRecordsByKey` utility functions in Timey become unnecessary because:
- Errors are exceptions (no Either to unwrap)
- Record decoding is handled by `FromRecord` instances
- The code reads linearly with no monad transformer gymnastics

## Phase order and dependencies

```
Phase 1 (rename Pipe)
  |
  v
Phase 2 (make opaque)
  |
  v
Phase 3 (drop BoltActionT from internals) ----+
  |                                            |
  v                                            v
Phase 4 (public query API)              Phase 10 (absorb ConnectionWithTimeout)
  |
  v
Phase 5 (transaction API)
  |
  +-----+------+
  |            |
  v            v
Phase 6      Phase 7
(Session)    (Routing)
  |            |
  +-----+------+
        |
        v
Phase 8 (remove BoltActionT)
        |
        v
Phase 9 (decode layer)
```

Phases 1-8 are sequential prerequisites. Phase 9 is additive and can be done at any time after Phase 4. Phase 10 is independent after Phase 3.

## Testing strategy

Each phase must leave the codebase compiling and all tests passing. The integration tests serve as the ground truth: if queries, transactions, sessions, routing, and pooling still work against a live Neo4j instance, the refactor is correct.

- Phases 1-2: Pure rename/encapsulation. All tests must pass unchanged (modulo type name updates).
- Phases 3-7: Signature changes. Tests need updating to match new signatures (remove `run pipe $`, pass `conn` explicitly). The test assertions stay the same.
- Phase 8: Cleanup. Tests should not reference `BoltActionT` anymore.
- Phase 9: New tests for the decode layer (unit tests for each decoder, integration tests for `queryAs`).
- Phase 10: No test changes needed (internal refactor).
