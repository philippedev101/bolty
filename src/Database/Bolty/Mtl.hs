-- | mtl \/ @transformers@-flavoured interface to bolty.
--
-- The library's native interface runs on @effectful@ (see "Database.Bolty").
-- This module is a thin shim layer for consumers who prefer mtl-shaped
-- types (@ReaderT@\/@StateT@\/etc. with 'MonadIO' + 'MonadReader'
-- constraints) over an effect system.
--
-- Two shapes are offered side by side:
--
-- * /Polymorphic mtl-style functions/ ('query', 'queryWith',
--   'queryOne', 'queryOneWith', 'queryMaybe', 'queryMaybeWith',
--   'queryResult', 'queryMeta', 'queryMetaWith', 'queryResultMeta',
--   'execute', 'queryExplain', 'queryProfile', 'askConnection',
--   'withBoltConnection', plus IO-callback transaction helpers
--   'withTransaction', 'withReadTransaction', 'withTxMode',
--   'withRetryTransaction', 'withRetryTransactionMode') that run in any
--   @(MonadIO m, MonadReader Connection m)@ stack, and mtl-native
--   transaction helpers ('withTransactionMtl', 'withReadTransactionMtl',
--   'withTxModeMtl') that additionally require 'MonadMask' @m@.
--
-- * A concrete 'BoltMtl' monad ('runBoltMtl' to discharge) for
--   consumers who do not want to introduce a transformer stack.
--   'BoltMtl' is a @newtype@ over @ReaderT Connection IO@ with
--   'MonadIO', 'MonadReader', 'MonadFail', 'MonadThrow', 'MonadCatch',
--   and 'MonadMask' derived; the polymorphic functions above work on it
--   directly.
--
-- Import this module qualified when also importing "Database.Bolty" to avoid
-- clashing query and transaction names:
--
-- @
-- import qualified Database.Bolty     as Bolt
-- import qualified Database.Bolty.Mtl as Mtl
--
-- -- Using the concrete BoltMtl monad
-- emails :: Mtl.'BoltMtl' (Either Bolt.DecodeError (Vector Text))
-- emails = Mtl.'queryWith' (Bolt.field \"email\" Bolt.text) \"MATCH (u:User) RETURN u.email AS email\" mempty
--
-- main = Bolt.withConnection pool $ \\conn -> Mtl.'runBoltMtl' conn emails
-- @
--
-- @
-- -- Using your own transformer stack
-- myAction
--   :: (MonadIO m, MonadReader Connection m, MonadState Int m)
--   => m ResultSet
-- myAction = do
--   n  <- get
--   rs <- 'queryResult' \"MATCH (n) RETURN n\" mempty
--   put (n + 1)
--   pure rs
-- @
--
-- Query functions invoke the underlying plain-'IO' wire helpers directly
-- without allocating an @effectful@ interpreter.
--
-- Connection-management functions ('Database.Bolty.connect',
-- 'Database.Bolty.close', 'Database.Bolty.reset', 'Database.Bolty.ping',
-- 'Database.Bolty.logon', 'Database.Bolty.logoff',
-- 'Database.Bolty.sendTelemetry') are already plain 'IO' in
-- "Database.Bolty", so mtl consumers can call them via 'liftIO'.
module Database.Bolty.Mtl
  ( -- * Concrete mtl monad
    BoltMtl
  , runBoltMtl
  , askConnection
  , withBoltConnection
    -- * Queries (mtl-polymorphic)
  , query
  , queryWith
  , queryOne
  , queryOneWith
  , queryMaybe
  , queryMaybeWith
  , queryResult
  , queryMeta
  , queryMetaWith
  , queryResultMeta
  , execute
  , queryExplain
  , queryProfile
    -- * Transactions (IO-callback shims)
  , withTransaction
  , withReadTransaction
  , withTxMode
  , withRetryTransaction
  , withRetryTransactionMode
    -- * Transactions (mtl-native, staying in @m@)
  , withTransactionMtl
  , withReadTransactionMtl
  , withTxModeMtl
  ) where

import qualified Control.Exception            as E
import           Control.Exception            (throwIO)
import           Control.Monad                (void)
import           Control.Monad.Catch          (MonadCatch, MonadMask, MonadThrow)
import qualified Control.Monad.Catch          as MC
import           Control.Monad.IO.Class       (MonadIO (..))
import           Control.Monad.Reader         (MonadReader, ReaderT, ask,
                                               runReaderT)
import           Data.HashMap.Lazy            (HashMap)
import qualified Data.HashMap.Lazy            as H
import           Data.Kind                    (Type)
import           Data.PackStream.Ps           (Ps)
import           Data.Text                    (Text)
import           Data.Vector                  (Vector)
import qualified Data.Vector                  as V
import           GHC.Stack                    (HasCallStack)

import qualified Database.Bolty               as B
import           Database.Bolty               (AccessMode (..), Connection,
                                               DecodeError (EmptyResultSet), Error (WrongMessageFormat),
                                               FromBolt (rowDecoder), PlanNode,
                                               ProfileNode, QueryMeta (..),
                                               ResultSet (..), RetryConfig,
                                               RowDecoder, decodeRow, decodeRows)
import           Database.Bolty.Connection    (queryPMetaIO, queryPWithFieldsIO)
import qualified Database.Bolty.Connection.Pipe as P
import           Database.Bolty.Message.Request (Begin (..))


-- ---------------------------------------------------------------------------
-- Concrete mtl monad
-- ---------------------------------------------------------------------------

-- | A concrete mtl monad for running bolty queries: @ReaderT
-- Connection IO@ under the hood, with 'MonadIO', 'MonadReader',
-- 'MonadFail', 'MonadThrow', 'MonadCatch', and 'MonadMask' derived.
--
-- Use 'runBoltMtl' to discharge it, or compose with your own
-- transformers and use the polymorphic 'query' \/ 'execute' \/ ...
-- functions in this module.
type BoltMtl :: Type -> Type
type role BoltMtl nominal
newtype BoltMtl a = BoltMtl (ReaderT Connection IO a)
  deriving newtype
    ( Functor
    , Applicative
    , Monad
    , MonadFail
    , MonadIO
    , MonadReader Connection
    , MonadThrow
    , MonadCatch
    , MonadMask
    )

-- | Discharge a 'BoltMtl' action against a 'Connection'.
runBoltMtl :: Connection -> BoltMtl a -> IO a
runBoltMtl conn (BoltMtl m) = runReaderT m conn

-- | Access the underlying 'Connection' from any @'MonadReader' 'Connection'@ stack.
askConnection :: MonadReader Connection m => m Connection
askConnection = ask

-- | Run an 'IO' action that needs the underlying 'Connection' inside any mtl stack.
withBoltConnection :: forall a m. (MonadIO m, MonadReader Connection m) => (Connection -> IO a) -> m a
withBoltConnection f = ask >>= liftIO . f


-- ---------------------------------------------------------------------------
-- mtl-polymorphic query API
-- ---------------------------------------------------------------------------

-- | mtl-shaped 'Database.Bolty.query'. Runs a Cypher query, decodes
-- each record via 'FromBolt', returns decoded rows or a
-- 'DecodeError'. Pass 'mempty' for no parameters.
query :: forall a m.
  (FromBolt a, MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m (Either DecodeError (Vector a))
query = queryWith rowDecoder


-- | mtl-shaped 'Database.Bolty.queryWith'. Like 'query' but with an
-- explicit 'RowDecoder' instead of using 'FromBolt'.
queryWith :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RowDecoder a -> Text -> HashMap Text Ps ->
  m (Either DecodeError (Vector a))
queryWith decoder cypher params = do
  conn <- ask
  (cols, recs) <- liftIO $ queryPWithFieldsIO conn cypher params
  pure $ decodeRows decoder cols recs


-- | mtl-shaped 'Database.Bolty.queryOne'. Decodes the first row via 'FromBolt',
-- returning @Left 'EmptyResultSet'@ when zero rows are returned.
queryOne :: forall a m.
  (FromBolt a, MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m (Either DecodeError a)
queryOne = queryOneWith rowDecoder


-- | mtl-shaped 'Database.Bolty.queryOneWith'. Like 'queryOne' with an explicit
-- 'RowDecoder'.
queryOneWith :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RowDecoder a -> Text -> HashMap Text Ps -> m (Either DecodeError a)
queryOneWith decoder cypher params = do
  conn <- ask
  (cols, recs) <- liftIO $ queryPWithFieldsIO conn cypher params
  pure $ case recs V.!? 0 of
    Nothing  -> Left EmptyResultSet
    Just rec -> decodeRow decoder cols rec


-- | mtl-shaped 'Database.Bolty.queryMaybe'. Decodes the first row via 'FromBolt',
-- returning @Right Nothing@ when zero rows are returned.
queryMaybe :: forall a m.
  (FromBolt a, MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m (Either DecodeError (Maybe a))
queryMaybe = queryMaybeWith rowDecoder


-- | mtl-shaped 'Database.Bolty.queryMaybeWith'. Like 'queryMaybe' with an
-- explicit 'RowDecoder'.
queryMaybeWith :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RowDecoder a -> Text -> HashMap Text Ps -> m (Either DecodeError (Maybe a))
queryMaybeWith decoder cypher params = do
  conn <- ask
  (cols, recs) <- liftIO $ queryPWithFieldsIO conn cypher params
  pure $ case recs V.!? 0 of
    Nothing  -> Right Nothing
    Just rec -> Just <$> decodeRow decoder cols rec


-- | mtl-shaped 'Database.Bolty.queryResult'. Runs a Cypher query and
-- returns a 'ResultSet' (field names + records) for multi-pass
-- decoding.
queryResult ::
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m ResultSet
queryResult cypher params = do
  conn <- ask
  (fs, rs) <- liftIO $ queryPWithFieldsIO conn cypher params
  pure $ ResultSet fs rs


-- | mtl-shaped 'Database.Bolty.queryMeta'. Runs a Cypher query,
-- decodes via 'FromBolt', returns decoded rows paired with server
-- metadata.
queryMeta :: forall a m.
  (FromBolt a, MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps ->
  m (Either DecodeError (Vector a), QueryMeta)
queryMeta = queryMetaWith rowDecoder


-- | mtl-shaped 'Database.Bolty.queryMetaWith'. Like 'queryMeta' but
-- with an explicit 'RowDecoder'.
queryMetaWith :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RowDecoder a -> Text -> HashMap Text Ps ->
  m (Either DecodeError (Vector a), QueryMeta)
queryMetaWith decoder cypher params = do
  conn <- ask
  (fs, rs, qi) <- liftIO $ queryPMetaIO conn cypher params
  pure (decodeRows decoder fs rs, qi)


-- | mtl-shaped 'Database.Bolty.queryResultMeta'. Runs a Cypher query
-- and returns a 'ResultSet' paired with server metadata (timing,
-- statistics, notifications, plan\/profile).
queryResultMeta ::
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m (ResultSet, QueryMeta)
queryResultMeta cypher params = do
  conn <- ask
  (fs, rs, qi) <- liftIO $ queryPMetaIO conn cypher params
  pure (ResultSet fs rs, qi)


-- | mtl-shaped 'Database.Bolty.execute'. Runs a Cypher query for
-- side effects only, discarding the result.
execute ::
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m ()
execute cypher params = void $ queryResult cypher params


-- | mtl-shaped 'Database.Bolty.queryExplain'. Runs @EXPLAIN@ on a
-- Cypher query, returning the query plan without executing it.
queryExplain ::
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m (Maybe PlanNode)
queryExplain cypher params = do
  (_, meta) <- queryResultMeta ("EXPLAIN " <> cypher) params
  pure (parsedPlan meta)


-- | mtl-shaped 'Database.Bolty.queryProfile'. Runs @PROFILE@ on a
-- Cypher query, returning both decoded rows and the profile tree
-- with actual execution statistics.
queryProfile :: forall a m.
  (FromBolt a, MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps ->
  m (Either DecodeError (Vector a), ProfileNode)
queryProfile cypher params = do
  (result, meta) <- queryMeta ("PROFILE " <> cypher) params
  case parsedProfile meta of
    Just prof -> pure (result, prof)
    Nothing   -> liftIO $ throwIO $ WrongMessageFormat "queryProfile: no profile in response"


-- ---------------------------------------------------------------------------
-- mtl-polymorphic transaction helpers (IO callback shims)
-- ---------------------------------------------------------------------------

-- | mtl-shaped 'Database.Bolty.withTransaction'. Runs the action
-- inside an explicit /write/ transaction and commits on success
-- (rolls back on failure). The 'Connection' comes from the
-- 'MonadReader' environment.
withTransaction :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  (Connection -> IO a) -> m a
withTransaction action = do
  conn <- ask
  liftIO (B.withTransaction conn action)


-- | mtl-shaped 'Database.Bolty.withReadTransaction'. Same as
-- 'withTransaction' but opens a read-only transaction (cluster
-- routing to a follower, server-enforced no-writes).
withReadTransaction :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  (Connection -> IO a) -> m a
withReadTransaction action = do
  conn <- ask
  liftIO (B.withReadTransaction conn action)


-- | mtl-shaped 'Database.Bolty.withTxMode'. Opens an explicit transaction
-- with the given 'AccessMode'.
withTxMode :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  AccessMode -> (Connection -> IO a) -> m a
withTxMode mode action = do
  conn <- ask
  liftIO (B.withTxMode mode conn action)


-- | mtl-shaped 'Database.Bolty.withRetryTransaction'. Runs the
-- transaction with automatic retry on transient failures using the
-- supplied 'RetryConfig'.
withRetryTransaction :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RetryConfig -> (Connection -> IO a) -> m a
withRetryTransaction cfg action = do
  conn <- ask
  liftIO (B.withRetryTransaction cfg conn action)


-- | mtl-shaped 'Database.Bolty.withRetryTransactionMode'. Like
-- 'withRetryTransaction' but parameterised on the 'AccessMode'.
withRetryTransactionMode :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  AccessMode -> RetryConfig -> (Connection -> IO a) -> m a
withRetryTransactionMode mode cfg action = do
  conn <- ask
  liftIO (B.withRetryTransactionMode mode cfg conn action)


-- ---------------------------------------------------------------------------
-- mtl-native transaction helpers (staying in @m@)
-- ---------------------------------------------------------------------------

-- | Run an @m@ action inside an explicit transaction opened with the given
-- 'AccessMode', staying in @m@ (e.g. 'BoltMtl', a @ReaderT@\/@StateT@ stack,
-- or @ExceptT e (ReaderT Connection IO)@) without dropping down to
-- @'Connection' -> IO a@.
--
-- Uses 'Control.Monad.Catch.generalBracket' so the transaction lifecycle is
-- async-exception safe: it commits on normal return and rolls back on both
-- runtime exceptions ('Control.Monad.Catch.ExitCaseException') and monadic
-- aborts ('Control.Monad.Catch.ExitCaseAbort', such as @ExceptT@'s
-- @throwError@ or @MaybeT@'s @empty@).
withTxModeMtl :: forall a m.
  (MonadIO m, MonadReader Connection m, MonadMask m, HasCallStack) =>
  AccessMode -> m a -> m a
withTxModeMtl mode action = do
  conn <- ask
  fst <$> MC.generalBracket
    (liftIO $ P.beginTx conn (Begin V.empty Nothing H.empty mode Nothing Nothing))
    (\() exitCase -> liftIO $ case exitCase of
        MC.ExitCaseSuccess _   -> void (P.commitTx conn `E.onException` P.tryRollback conn)
        MC.ExitCaseException _ -> P.tryRollback conn
        MC.ExitCaseAbort       -> P.tryRollback conn)
    (\() -> action)


-- | Run an @m@ action inside an explicit /write/ transaction.
-- Equivalent to @'withTxModeMtl' 'WriteAccess'@.
withTransactionMtl :: forall a m.
  (MonadIO m, MonadReader Connection m, MonadMask m, HasCallStack) =>
  m a -> m a
withTransactionMtl = withTxModeMtl WriteAccess


-- | Run an @m@ action inside an explicit /read/ transaction.
-- Equivalent to @'withTxModeMtl' 'ReadAccess'@.
withReadTransactionMtl :: forall a m.
  (MonadIO m, MonadReader Connection m, MonadMask m, HasCallStack) =>
  m a -> m a
withReadTransactionMtl = withTxModeMtl ReadAccess
