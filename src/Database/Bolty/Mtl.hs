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
--   'execute', 'queryExplain', 'queryProfile', 'queryProfileWith', 'askConnection',
--   'withBoltConnection', plus IO-callback transaction helpers
--   'withTransaction', 'withReadTransaction', 'withTxMode', 'withTxConfig',
--   'withTxOutcome', 'withRetryTransaction', 'withRetryTransactionMode') that
--   run in any @(MonadIO m, MonadReader Connection m)@ stack, and mtl-native
--   transaction helpers ('withTransactionMtl', 'withReadTransactionMtl',
--   'withTxModeMtl', 'withTxConfigMtl', 'withTxOutcomeMtl') that additionally
--   require 'MonadMask' @m@.
--
-- * A concrete 'BoltMtl' monad ('runBoltMtl' to discharge) for
--   consumers who do not want to introduce a transformer stack.
--
-- Import this module qualified when also importing "Database.Bolty" to avoid
-- clashing query and transaction names:
--
-- @
-- import qualified Database.Bolty     as Bolt
-- import qualified Database.Bolty.Mtl as Mtl
--
-- emails :: Mtl.'BoltMtl' (Either Bolt.DecodeError (Vector Text))
-- emails = Mtl.'queryWith' (Bolt.field \"email\" Bolt.text) \"MATCH (u:User) RETURN u.email AS email\" mempty
--
-- main = Bolt.withConnection pool $ \\conn -> Mtl.'runBoltMtl' conn emails
-- @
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
  , queryProfileWith
    -- * Transactions (IO-callback shims)
  , withTransaction
  , withReadTransaction
  , withTxMode
  , withTxConfig
  , withTxOutcome
  , withRetryTransaction
  , withRetryTransactionMode
    -- * Transactions (mtl-native, staying in @m@)
  , withTransactionMtl
  , withReadTransactionMtl
  , withTxModeMtl
  , withTxConfigMtl
  , withTxOutcomeMtl
  ) where

import qualified Control.Exception              as E
import           Control.Exception              (throwIO)
import           Control.Monad                  (void)
import           Control.Monad.Catch            (MonadCatch, MonadMask, MonadThrow)
import qualified Control.Monad.Catch            as MC
import           Control.Monad.IO.Class         (MonadIO(..))
import           Control.Monad.Reader           (MonadReader, ReaderT, ask, runReaderT)
import           Data.HashMap.Strict            (HashMap)
import           Data.Kind                      (Type)
import           Data.PackStream.Ps             (Ps)
import           Data.Text                      (Text)
import           Data.Vector                    (Vector)
import           GHC.Stack                      (HasCallStack)

import qualified Database.Bolty                 as B
import           Database.Bolty                 (AccessMode(..), Connection, DecodeError,
                                                 Error(WrongMessageFormat), FromBolt(rowDecoder),
                                                 PlanNode, ProfileNode, QueryMeta(..),
                                                 ResultSet(..), RetryConfig, RowDecoder,
                                                 TxConfig(..), TxDecision, TxOutcome, decodeHead,
                                                 decodeHeadMaybe, decodeRows, defaultTxConfig)
import           Database.Bolty.Connection      (queryPMetaIO, queryPWithFieldsIO)
import qualified Database.Bolty.Connection.Pipe as P
import           Database.Bolty.Internal.Wire   (txConfigToBegin)
import           Database.Bolty.Util            (ensureQueryPrefix)


-- ---------------------------------------------------------------------------
-- Concrete mtl monad
-- ---------------------------------------------------------------------------

-- | A concrete mtl monad for running bolty queries: @ReaderT Connection IO@
-- under the hood, with 'MonadIO', 'MonadReader', 'MonadFail', 'MonadThrow',
-- 'MonadCatch', and 'MonadMask' derived.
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

-- | mtl-shaped 'Database.Bolty.query'.
query :: forall a m.
  (FromBolt a, MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m (Either DecodeError (Vector a))
query = queryWith rowDecoder


-- | mtl-shaped 'Database.Bolty.queryWith'.
queryWith :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RowDecoder a -> Text -> HashMap Text Ps ->
  m (Either DecodeError (Vector a))
queryWith decoder cypher params = do
  conn <- ask
  (cols, recs) <- liftIO $ queryPWithFieldsIO conn cypher params
  pure $ decodeRows decoder cols recs


-- | mtl-shaped 'Database.Bolty.queryOne'.
queryOne :: forall a m.
  (FromBolt a, MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m (Either DecodeError a)
queryOne = queryOneWith rowDecoder


-- | mtl-shaped 'Database.Bolty.queryOneWith'.
queryOneWith :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RowDecoder a -> Text -> HashMap Text Ps -> m (Either DecodeError a)
queryOneWith decoder cypher params = do
  conn <- ask
  (cols, recs) <- liftIO $ queryPWithFieldsIO conn cypher params
  pure $ decodeHead decoder (ResultSet cols recs)


-- | mtl-shaped 'Database.Bolty.queryMaybe'.
queryMaybe :: forall a m.
  (FromBolt a, MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m (Either DecodeError (Maybe a))
queryMaybe = queryMaybeWith rowDecoder


-- | mtl-shaped 'Database.Bolty.queryMaybeWith'.
queryMaybeWith :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RowDecoder a -> Text -> HashMap Text Ps -> m (Either DecodeError (Maybe a))
queryMaybeWith decoder cypher params = do
  conn <- ask
  (cols, recs) <- liftIO $ queryPWithFieldsIO conn cypher params
  pure $ decodeHeadMaybe decoder (ResultSet cols recs)


-- | mtl-shaped 'Database.Bolty.queryResult'.
queryResult ::
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m ResultSet
queryResult cypher params = do
  conn <- ask
  (fs, rs) <- liftIO $ queryPWithFieldsIO conn cypher params
  pure $ ResultSet fs rs


-- | mtl-shaped 'Database.Bolty.queryMeta'.
queryMeta :: forall a m.
  (FromBolt a, MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps ->
  m (Either DecodeError (Vector a), QueryMeta)
queryMeta = queryMetaWith rowDecoder


-- | mtl-shaped 'Database.Bolty.queryMetaWith'.
queryMetaWith :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RowDecoder a -> Text -> HashMap Text Ps ->
  m (Either DecodeError (Vector a), QueryMeta)
queryMetaWith decoder cypher params = do
  conn <- ask
  (fs, rs, qi) <- liftIO $ queryPMetaIO conn cypher params
  pure (decodeRows decoder fs rs, qi)


-- | mtl-shaped 'Database.Bolty.queryResultMeta'.
queryResultMeta ::
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m (ResultSet, QueryMeta)
queryResultMeta cypher params = do
  conn <- ask
  (fs, rs, qi) <- liftIO $ queryPMetaIO conn cypher params
  pure (ResultSet fs rs, qi)


-- | mtl-shaped 'Database.Bolty.execute'.
execute ::
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m ()
execute cypher params = void $ queryResult cypher params


-- | mtl-shaped 'Database.Bolty.queryExplain'.
queryExplain ::
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps -> m (Maybe PlanNode)
queryExplain cypher params = do
  (_, meta) <- queryResultMeta (ensureQueryPrefix "EXPLAIN" cypher) params
  pure (parsedPlan meta)


-- | mtl-shaped 'Database.Bolty.queryProfile'.
queryProfile :: forall a m.
  (FromBolt a, MonadIO m, MonadReader Connection m, HasCallStack) =>
  Text -> HashMap Text Ps ->
  m (Either DecodeError (Vector a), ProfileNode)
queryProfile = queryProfileWith rowDecoder


-- | mtl-shaped 'Database.Bolty.queryProfileWith'.
queryProfileWith :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RowDecoder a -> Text -> HashMap Text Ps ->
  m (Either DecodeError (Vector a), ProfileNode)
queryProfileWith decoder cypher params = do
  (result, meta) <- queryMetaWith decoder (ensureQueryPrefix "PROFILE" cypher) params
  case parsedProfile meta of
    Just prof -> pure (result, prof)
    Nothing   -> liftIO $ throwIO $ WrongMessageFormat "queryProfileWith: no profile in response"


-- ---------------------------------------------------------------------------
-- mtl-polymorphic transaction helpers (IO callback shims)
-- ---------------------------------------------------------------------------

-- | mtl-shaped 'Database.Bolty.withTransaction'.
withTransaction :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  (Connection -> IO a) -> m a
withTransaction action = do
  conn <- ask
  liftIO (B.withTransaction conn action)


-- | mtl-shaped 'Database.Bolty.withReadTransaction'.
withReadTransaction :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  (Connection -> IO a) -> m a
withReadTransaction action = do
  conn <- ask
  liftIO (B.withReadTransaction conn action)


-- | mtl-shaped 'Database.Bolty.withTxMode'.
withTxMode :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  AccessMode -> (Connection -> IO a) -> m a
withTxMode mode action = do
  conn <- ask
  liftIO (B.withTxMode mode conn action)


-- | mtl-shaped 'Database.Bolty.withTxConfig'.
withTxConfig :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  TxConfig -> (Connection -> IO a) -> m a
withTxConfig txCfg action = do
  conn <- ask
  liftIO (B.withTxConfig txCfg conn action)


-- | mtl-shaped 'Database.Bolty.withTxOutcome'.
withTxOutcome :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  TxConfig -> (Connection -> IO (a, TxDecision)) -> m (TxOutcome a)
withTxOutcome txCfg action = do
  conn <- ask
  liftIO (B.withTxOutcome txCfg conn action)


-- | mtl-shaped 'Database.Bolty.withRetryTransaction'.
withRetryTransaction :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  RetryConfig -> (Connection -> IO a) -> m a
withRetryTransaction cfg action = do
  conn <- ask
  liftIO (B.withRetryTransaction cfg conn action)


-- | mtl-shaped 'Database.Bolty.withRetryTransactionMode'.
withRetryTransactionMode :: forall a m.
  (MonadIO m, MonadReader Connection m, HasCallStack) =>
  AccessMode -> RetryConfig -> (Connection -> IO a) -> m a
withRetryTransactionMode mode cfg action = do
  conn <- ask
  liftIO (B.withRetryTransactionMode mode cfg conn action)


-- ---------------------------------------------------------------------------
-- mtl-native transaction helpers (staying in @m@)
-- ---------------------------------------------------------------------------

-- | Run an @m@ action inside an explicit transaction configured by 'TxConfig',
-- staying in @m@. Commits on normal return and rolls back on runtime exceptions
-- or monadic aborts (@ExceptT@\/@MaybeT@).
withTxConfigMtl :: forall a m.
  (MonadIO m, MonadReader Connection m, MonadMask m, HasCallStack) =>
  TxConfig -> m a -> m a
withTxConfigMtl txCfg action = do
  conn <- ask
  fst <$> MC.generalBracket
    (liftIO $ P.beginTx conn (txConfigToBegin txCfg))
    (\() exitCase -> liftIO $ case exitCase of
        MC.ExitCaseSuccess _   -> void (P.commitTx conn `E.onException` P.tryRollback conn)
        MC.ExitCaseException _ -> P.tryRollback conn
        MC.ExitCaseAbort       -> P.tryRollback conn)
    (\() -> action)


-- | Run an @m@ action inside an explicit-decision transaction configured by
-- 'TxConfig', staying in @m@ and returning 'TxOutcome'. Propagates explicit
-- server rejections ('Database.Bolty.ResponseErrorFailure') and pre-send
-- 'Database.Bolty.InvalidState' errors as exceptions; surfaces genuinely
-- ambiguous wire\/timeout @COMMIT@ failures as
-- 'Database.Bolty.TxCommitUnconfirmed'.
withTxOutcomeMtl :: forall a m.
  (MonadIO m, MonadReader Connection m, MonadMask m, HasCallStack) =>
  TxConfig -> m (a, TxDecision) -> m (TxOutcome a)
withTxOutcomeMtl txCfg action = do
  conn <- ask
  (_, mOutcome) <- MC.generalBracket
    (liftIO $ P.beginTx conn (txConfigToBegin txCfg))
    (\() exitCase -> liftIO $ case exitCase of
        MC.ExitCaseSuccess (val, decision) ->
          Just <$> P.finishTxOutcome conn id (\_ -> pure ()) val decision
        MC.ExitCaseException _ -> P.tryRollback conn >> pure Nothing
        MC.ExitCaseAbort       -> P.tryRollback conn >> pure Nothing)
    (\() -> action)
  case mOutcome of
    Just outcome -> pure outcome
    Nothing      -> liftIO $ throwIO $ WrongMessageFormat "withTxOutcomeMtl: missing transaction outcome"


-- | Run an @m@ action inside an explicit transaction opened with the given
-- 'AccessMode', staying in @m@.
withTxModeMtl :: forall a m.
  (MonadIO m, MonadReader Connection m, MonadMask m, HasCallStack) =>
  AccessMode -> m a -> m a
withTxModeMtl mode = withTxConfigMtl defaultTxConfig { txMode = mode }


-- | Run an @m@ action inside an explicit /write/ transaction.
withTransactionMtl :: forall a m.
  (MonadIO m, MonadReader Connection m, MonadMask m, HasCallStack) =>
  m a -> m a
withTransactionMtl = withTxModeMtl WriteAccess


-- | Run an @m@ action inside an explicit /read/ transaction.
withReadTransactionMtl :: forall a m.
  (MonadIO m, MonadReader Connection m, MonadMask m, HasCallStack) =>
  m a -> m a
withReadTransactionMtl = withTxModeMtl ReadAccess
