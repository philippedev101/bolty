# Plan: API Overhaul

## Motivation

The current API has several problems:

1. **`BoltActionT` is a double error layer.** It wraps `ReaderT Pipe (ExceptT Error m)`, so every query returns `m (Either Error a)`. Then the caller typically pattern-matches on the Either and re-throws. The `run` function does exactly this: calls `runE` then throws on `Left`. This means errors go through `ExceptT` only to be immediately turned into exceptions anyway.

2. **`Pipe` is a confusing name and a leaky abstraction.** Every field is exported, including internal mutable state (`server_state`, `lastActivity`) and the raw TCP connection. Downstream code never needs these. The name "Pipe" is non-standard; every other database driver calls this a "Connection."

3. **Record decoding is unstructured.** The current API returns `V.Vector Record` where `Record = V.Vector Bolt`. Extracting typed values requires manual positional indexing or `lookupField` with a column name vector. There's no composable decoding layer, which leads to ugly adapter code downstream (as seen in the Timey project's `Util.hs`, `UtilMatch.hs`).

4. **Transaction control is imperative and error-prone.** `begin`, `commit`, `rollback` are all exported as separate operations. Users must get the bracketing right themselves, or use `withTransaction` which works but still lives inside `BoltActionT`.

5. **Code duplication.** `Routing.hs`, `Session.hs`, and `Bolty.hs` all have their own copies of begin/commit/rollback logic. The `BoltActionT` wrapper forces this pattern because each module needs to run the transformer differently.


## Error handling philosophy

There are three major camps in the Haskell community:

**Camp 1: `ExceptT IO` is an anti-pattern (Snoyman / FP Complete).** `ExceptT MyError IO a` gives the false impression that `MyError` is the only thing that can go wrong. In reality any IO action can throw, and async exceptions can arrive at any time. You haven't eliminated exceptions — you've added a *second* error channel. The `bracket` pattern also breaks under `ExceptT` because a `Left` return short-circuits without running cleanup. The recommendation: use `throwIO` for exceptional IO conditions, plain `Either` for expected failures.

**Camp 2: Make all errors explicit (hasql).** hasql returns `IO (Either SessionError a)` from every operation and deliberately removed `Exception` instances from its error types. Every possible failure is visible in the type signature. The tradeoff: callers must pattern-match at every call site, even when they just want to propagate errors up. This is exactly the boilerplate problem Timey's `eitherToBoltAction` works around.

**Camp 3: Pragmatic split (Karpov).** If a failure is common and expected (validation, decoding), force the caller to handle it via `Either`. If a failure is exceptional (server crash, auth failure, protocol violation), use runtime exceptions. "Make common things easy and more tricky things possible."

### Our choice: Camp 3 (pragmatic split)

- **Server/protocol errors → exceptions via `throwIO`.** `AuthentificationFailed`, `ResponseErrorFailure`, `TimeOut`, `ResetFailed`, `UnsupportedServerVersion` are all genuinely exceptional. There's nothing useful the caller can do except propagate or retry at a higher level. These use GHC's precise synchronous exception mechanism (`throwIO`, not `throw`), which guarantees ordering with respect to other IO actions.

- **Record decode errors → `Either DecodeError`.** Turning a `Bolt` value into a domain type is a pure operation that can fail with a type mismatch. The caller should handle this locally. `DecodeError` also gets an `Exception` instance so callers who *want* to throw can do `either throwIO pure`.

- **No `ExceptT` over `IO` anywhere.** This eliminates the double error channel problem and makes `bracket`/`finally`/`onException` work correctly without needing `generalBracket`.

### `throw` vs `throwIO`

Always `throwIO` in IO code. `throw` produces imprecise exceptions where the compiler can reorder them (`(throw A) + (throw B)` might throw either). `throwIO` guarantees the exception fires at the exact point in the IO sequence where it appears.


## Architecture notes

### The library is synchronous

The core `bolty` package is entirely synchronous and blocking. It has no dependency on streamly and no async patterns. All query/transaction operations block until the server responds.

The `bolty-streamly` package is an **optional adapter** that wraps bolty's blocking record-at-a-time PULL loop into a streamly `Stream` for lazy, memory-efficient consumption of large result sets. Its stream monad is currently `Stream (BoltActionT m) Record` — it depends heavily on `BoltActionT` and must be updated as part of this overhaul.

### ConnectionWithTimeout is an implementation detail

`ConnectionWithTimeout` wraps `Network.Connection.Connection` + a timeout value. It's used internally by `sendRequest`/`receiveResponse` but has no business being a separate exported type. It should be absorbed into `Connection`.


## Design principles

- **Server errors become exceptions** (via `throwIO`). No `ExceptT`.
- **Decode errors stay as `Either DecodeError`.**
- **Connection is opaque.** Internal fields are hidden. Only accessor functions are exposed where needed.
- **Bracket pattern for transactions.** `withTransaction :: Connection -> (Connection -> IO a) -> IO a` handles BEGIN/COMMIT/ROLLBACK automatically. No more separate `begin`/`commit`/`rollback` exports.
- **Explicit Connection passing.** Functions take `Connection` as a first argument instead of reading it from a `ReaderT` environment.
- **Plain `IO`, not `MonadIO m`.** The query and transaction functions operate in `IO`. Downstream code that needs a different monad can `liftIO`.


## Phases

### Phase 1: Rename Pipe to Connection

A pure rename with no semantic changes. Every other phase builds on this naming.

**Changes:**

- `Type.hs`: Rename `data Pipe` to `data Connection`
  - Keep `ConnectionWithTimeout` as-is for now (absorbed later in Phase 10)
  - Rename field references throughout
- All modules: `Pipe` -> `Connection` in type signatures, pattern matches, variable names
  - `Pipe.hs`: rename module to `Database.Bolty.Connection.Conn` (can't use `Database.Bolty.Connection.Connection` — too repetitive, and `Database.Bolty.Connection` is already taken by `Connection.hs`)
  - `Pool.hs`: `Pool Pipe` -> `Pool Connection`
  - `Session.hs`, `Routing.hs`, `Bolty.hs`, `Streamly.hs`: same
- Tests and integration tests: update all references
- No backwards-compat alias. This is an internal driver with no external consumers.

**Files:** Type.hs, Pipe.hs (renamed), Connection.hs, Pool.hs, Session.hs, Routing.hs, Bolty.hs, Streamly.hs, test/Main.hs, integration/Main.hs, bolty-streamly tests

### Phase 2: Make Connection opaque

Stop exporting `Connection(..)` with all fields. Export only the type and accessor functions.

**Changes:**

- `Type.hs`: Change export from `Connection(..)` to just `Connection`
- Add accessor functions (in Pipe.hs or a new internal module):
  ```haskell
  connectionVersion :: Connection -> Word32
  connectionAgent :: Connection -> Text
  connectionId :: Connection -> Text
  telemetryEnabled :: Connection -> Bool
  ```
- `Pool.hs` currently accesses `lastActivity` directly — extract to `touchConnection :: Connection -> IO ()` in Pipe.hs
- Integration tests that check `version` field: use `connectionVersion` accessor

**Files:** Type.hs, Pipe.hs, Pool.hs, Bolty.hs, integration/Main.hs

### Phase 3: Consolidate transaction logic into shared internals

Before rewriting the error model, eliminate the duplicated begin/commit/rollback code. Currently three modules have their own copies:
- `Bolty.hs` (lines 202-254): `begin`, `commit`, `rollback`
- `Session.hs` (lines 238-293): `beginWithBookmarks`, `commitAndExtractBookmark`, `rollbackTx`
- `Routing.hs` (lines 259-309): `beginTx`, `commitTx`, `rollbackTx`

**Changes:**

- Create a shared internal module (e.g., `Database.Bolty.Transaction.Internal`) with:
  ```haskell
  beginTx :: Connection -> BeginParams -> IO ()
  commitTx :: Connection -> IO (Maybe Text)  -- returns bookmark if present
  rollbackTx :: Connection -> IO ()
  withTx :: Connection -> BeginParams -> (Connection -> IO a) -> IO a
  ```
  These still use `BoltActionT` internally for now (just moving code, not changing the error model yet).

- `Bolty.hs`, `Session.hs`, `Routing.hs`: delegate to shared internals

This makes Phase 5 much simpler since there's only one place to change.

**Files:** New Transaction/Internal.hs, Bolty.hs, Session.hs, Routing.hs

### Phase 4: Drop BoltActionT from wire-level functions (Pipe.hs)

Change all Pipe.hs functions from `MonadPipe m` to plain `IO`, using `throwIO` instead of `throwError`.

**Before → After:**

```haskell
-- type MonadPipe m = (HasCallStack, MonadIO m, MonadError Error m)
-- REMOVED entirely

requireState :: Connection -> [ServerState] -> Text -> IO ()
setState     :: Connection -> ServerState -> IO ()
getState     :: Connection -> IO ServerState
flush        :: Connection -> Request -> IO ()
fetch        :: Connection -> IO Response
sendRequest  :: ConnectionWithTimeout -> Request -> IO ()
receiveResponse :: ConnectionWithTimeout -> IO Response
```

All `throwError` calls become `throwIO`. The `MonadPipe` type alias is deleted.

**Files:** Pipe.hs

### Phase 5: Drop BoltActionT from query path (Connection.hs)

Rewrite the query execution functions as plain `IO`.

**Before → After:**

```haskell
-- Before: querySL :: MonadIO m => Text -> H.HashMap Text Ps -> BoltActionT m SuccessPull
-- After:
querySL :: Connection -> Text -> H.HashMap Text Ps -> IO SuccessPull

-- Before: requestResponseRun :: MonadIO m => Text -> H.HashMap Text Ps -> BoltActionT m SuccessRun
-- After:
requestResponseRun :: Connection -> Text -> H.HashMap Text Ps -> IO SuccessRun

-- Before: requestResponsePull :: MonadIO m => BoltActionT m SuccessPull
-- After:
requestResponsePull :: Connection -> IO SuccessPull
```

- Replace `ask` with explicit `Connection` parameter
- Replace `throwError` with `throwIO`
- Replace `liftE $ P.requireState ...` with `P.requireState ...` (it now throws directly)
- Replace `catchError` with `catch` from `Control.Exception`

**Files:** Connection.hs

### Phase 6: Drop BoltActionT from transaction internals

Update the shared transaction module from Phase 3 to use plain `IO`.

```haskell
beginTx    :: Connection -> BeginParams -> IO ()
commitTx   :: Connection -> IO (Maybe Text)
rollbackTx :: Connection -> IO ()
withTx     :: Connection -> BeginParams -> (Connection -> IO a) -> IO a
```

`withTx` uses `catch`/`onException` instead of `catchError`.

**Files:** Transaction/Internal.hs

### Phase 7: Rewrite public API (Bolty.hs)

Replace `BoltActionT`-based public API with plain functions.

**New public query API:**

```haskell
query   :: Connection -> Text -> IO (V.Vector Record)
queryP  :: Connection -> Text -> H.HashMap Text Ps -> IO (V.Vector Record)
query'  :: Connection -> Text -> IO SuccessPull
queryP' :: Connection -> Text -> H.HashMap Text Ps -> IO SuccessPull
```

**New public transaction API:**

```haskell
withTransaction      :: Connection -> (Connection -> IO a) -> IO a
withRetryTransaction :: RetryConfig -> Connection -> (Connection -> IO a) -> IO a
withTransaction'     :: BoltPool -> (Connection -> IO a) -> IO a
```

**Remove from exports:**
- `BoltActionT`, `run`, `runE`
- `begin`, `commit`, `rollback` (replaced by `withTransaction`)

**Files:** Bolty.hs

### Phase 8: Rewrite Session module

Change managed transaction callbacks from `BoltActionT IO a` to `(Connection -> IO a)`.

**New API:**

```haskell
readTransaction  :: Session -> (Connection -> IO a) -> IO a
writeTransaction :: Session -> (Connection -> IO a) -> IO a
```

Usage becomes:

```haskell
writeTransaction session $ \conn -> do
  queryP conn "CREATE (n:Person {name: $name})" params
  query conn "RETURN 1"
```

Internal `managedTransaction` uses the shared `withTx` from Phase 6. No more `runExceptT . runReaderT . runBoltActionT` unwrapping.

**Files:** Session.hs, Bolty.hs

### Phase 9: Rewrite Routing module

Same pattern as Session.

**Changes:**

- `getRoutingTable` becomes plain IO:
  ```haskell
  getRoutingTable :: Connection -> Maybe Text -> IO RoutingTable
  ```
- `withRoutingTransaction` callback becomes `(Connection -> IO a)`:
  ```haskell
  withRoutingTransaction :: RoutingPool -> AccessMode -> (Connection -> IO a) -> IO a
  ```
- `refreshRoutingTable` calls `getRoutingTable` directly, no `BoltActionT` unwrapping
- Internal begin/commit/rollback delegates to shared `withTx`

**Files:** Routing.hs, Bolty.hs

### Phase 10: Remove BoltActionT entirely

After phases 4-9, nothing references `BoltActionT`.

**Changes:**

- `Type.hs`: Delete `BoltActionT` newtype, `liftE`, remove `Control.Monad.Except` / `Control.Monad.Reader` imports
- `Bolty.hs`: Remove `BoltActionT`, `run`, `runE` from exports (already done in Phase 7, this is cleanup)
- Grep the entire codebase for any remaining references

**Files:** Type.hs, Bolty.hs, any stragglers

### Phase 11: Rewrite bolty-streamly

The streamly adapter currently depends on `BoltActionT` throughout — the stream monad is `Stream (BoltActionT m) Record` and the session functions pass `BoltActionT IO a` to `readTransaction`/`writeTransaction`.

**New API:**

```haskell
-- Stream monad becomes plain IO
queryStream  :: Connection -> Text -> IO (Stream IO Record)
queryStreamP :: Connection -> Text -> H.HashMap Text Ps -> IO (Stream IO Record)
pullStream   :: Connection -> IO (Stream IO Record)

-- Pool/routing/session wrappers use callback style
withPoolStream :: BoltPool -> Text -> (Stream IO Record -> IO a) -> IO a
withRoutingStream :: RoutingPool -> AccessMode -> Text -> (Stream IO Record -> IO a) -> IO a
sessionReadStream :: Session -> Text -> (Stream IO Record -> IO a) -> IO a
sessionWriteStream :: Session -> Text -> (Stream IO Record -> IO a) -> IO a
-- (+ P variants with params for each)
```

The stream consumer is a plain `IO` callback. `pullStream` uses `Stream.unfoldrM` with `IO` instead of `BoltActionT m`. Error handling uses `throwIO` — if the server sends a FAILURE during streaming, the exception propagates through the stream consumer.

The internal `runBolt` helper is deleted.

**Files:** bolty-streamly/src/Database/Bolty/Streamly.hs, bolty-streamly tests

### Phase 12: Add Record decoding layer

Add a composable, type-safe way to decode query results. Purely additive — no breaking changes.

**New module: `Database.Bolty.Decode`**

```haskell
data DecodeError
  = TypeMismatch { expected :: Text, got :: Text }
  | MissingField Text
  | IndexOutOfBounds Int Int  -- requested, actual length
  deriving (Show, Eq)

instance Exception DecodeError

-- A decoder for a single Bolt value.
newtype Decode a = Decode { runDecode :: Bolt -> Either DecodeError a }
  deriving (Functor)

instance Applicative Decode where ...
instance Monad Decode where ...

-- Primitive decoders
bool :: Decode Bool
int  :: Decode Int64
float :: Decode Double
text :: Decode Text
bytes :: Decode BS.ByteString
nullable :: Decode a -> Decode (Maybe a)
list :: Decode a -> Decode (V.Vector a)
node :: Decode Node
relationship :: Decode Relationship

-- Record decoders
class FromRecord a where
  fromRecord :: V.Vector Text -> Record -> Either DecodeError a

column :: Int -> Decode a -> V.Vector Text -> Record -> Either DecodeError a
field  :: Text -> Decode a -> V.Vector Text -> Record -> Either DecodeError a
```

**Typed query functions:**

```haskell
-- Throws DecodeError on failure
queryAs  :: FromRecord a => Connection -> Text -> IO (V.Vector a)
queryPAs :: FromRecord a => Connection -> Text -> H.HashMap Text Ps -> IO (V.Vector a)

-- Returns Either for callers who want to handle decode errors locally
queryDecode  :: FromRecord a => Connection -> Text -> IO (Either DecodeError (V.Vector a))
queryPDecode :: FromRecord a => Connection -> Text -> H.HashMap Text Ps -> IO (Either DecodeError (V.Vector a))
```

**Files:** New `Decode.hs`, Bolty.hs (new exports)

### Phase 13: Absorb ConnectionWithTimeout

`ConnectionWithTimeout` wraps `Network.Connection.Connection` + timeout. This is an implementation detail that shouldn't be a separate type.

**Changes:**

- Move `timeout_milliseconds` into `Connection` (alongside the existing fields)
- Remove `ConnectionWithTimeout` as a separate type
- `sendRequest`, `receiveResponse`, `sendPs` take `Connection` directly
- `C.send`, `C.receiveBinary`, `C.receiveBytestring` extract the timeout from `Connection`

**Files:** Type.hs, Pipe.hs, Connection/Connection.hs


## Phase order and dependencies

```
Phase 1  (rename Pipe → Connection)
  │
  v
Phase 2  (make Connection opaque)
  │
  v
Phase 3  (consolidate tx internals)
  │
  v
Phase 4  (Pipe.hs → plain IO)
  │
  v
Phase 5  (Connection.hs → plain IO)
  │
  v
Phase 6  (tx internals → plain IO)
  │
  ├──────────────┬──────────────┐
  v              v              v
Phase 7        Phase 8        Phase 9
(public API)   (Session)      (Routing)
  │              │              │
  └──────────────┴──────────────┘
                 │
                 v
Phase 10 (delete BoltActionT)
  │
  ├──────────────┐
  v              v
Phase 11       Phase 13
(streamly)     (absorb CWT)
  │
  v
Phase 12 (decode layer)
```

Phases 1-10 are sequential. Phase 11 (streamly) depends on Phase 10. Phase 12 (decode) depends on Phase 11 only because the streamly package may want `queryStreamAs` variants. Phase 13 (absorb ConnectionWithTimeout) is independent after Phase 10.


## Migration path for downstream code

Current pattern:

```haskell
run pipe $ do
  records <- query "MATCH (n) RETURN n"
  -- manual record extraction with Maybe/Either gymnastics...
```

After the overhaul:

```haskell
-- Plain IO, no monad transformer
records <- query conn "MATCH (n) RETURN n"

-- Or with typed decoding
nodes <- queryAs @MyType conn "MATCH (n) RETURN n"

-- Transactions with bracket pattern
withTransaction conn $ \conn -> do
  queryP conn "CREATE (n:Person {name: $name})" params
  query conn "RETURN 1"

-- Sessions
writeTransaction session $ \conn -> do
  queryP conn "CREATE ..." params
```

The `eitherToBoltAction`, `recordsHead`, `filterNullRecord`, `groupRecordsByKey` utility functions in Timey become unnecessary because:
- Server errors are exceptions (no Either to unwrap at every call site)
- Record decoding is handled by `FromRecord` instances
- The code reads linearly with no monad transformer gymnastics


## Testing strategy

Each phase must leave the codebase compiling and all tests passing. The integration tests are the ground truth.

- **Phases 1-2:** Pure rename/encapsulation. All tests pass with type name updates only.
- **Phase 3:** Code movement. Behavior unchanged. All tests pass.
- **Phases 4-6:** Signature changes in internals. Tests need updating where they reference internal functions.
- **Phases 7-9:** Public API changes. Tests rewritten: remove `run pipe $` wrapping, pass `conn` explicitly, `BoltActionT` actions become plain `IO`. Assertions stay the same.
- **Phase 10:** Cleanup pass. Grep for `BoltActionT` — should be zero hits.
- **Phase 11:** Streamly tests updated to use `Stream IO Record` instead of `Stream (BoltActionT IO) Record`.
- **Phase 12:** New tests for the decode layer (unit tests for each decoder, integration tests for `queryAs`).
- **Phase 13:** Internal refactor. No test changes needed.
