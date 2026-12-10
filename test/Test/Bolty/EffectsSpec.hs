module Test.Bolty.EffectsSpec
  ( effectsSpec
  ) where

import           Test.Sandwich                     hiding ((:>))

import           Control.Exception                 (SomeException, bracket, try)
import           Control.Monad.IO.Class            (MonadIO, liftIO)
import qualified Control.Monad.Catch               as MC
import qualified Control.Monad.Except              as Mtl (ExceptT, runExceptT, throwError)
import qualified Control.Monad.Reader              as Mtl (MonadReader, ReaderT(..))
import qualified Control.Monad.State.Strict        as Mtl (MonadState, StateT, get)
import qualified Data.HashMap.Lazy                 as H
import           Data.Int                          (Int64)
import           Data.IORef                        (atomicModifyIORef', newIORef, readIORef, writeIORef)
import           Data.Kind                         (Type)
import qualified Data.Text                         as T
import qualified Data.Vector                       as V
import           Data.Word                         (Word8)
import           GHC.Stack                         (HasCallStack)

import           Data.PackStream.Ps                (Ps(..))
import           Database.Bolty hiding             (Error)
import           Database.Bolty.Connection.Pipe    (getState)
import           Database.Bolty.Connection.Type    (Error(..))
import qualified Database.Bolty.Connection.Type    as CT
import           Database.Bolty.Decode             (DecodeError(..))
import           Database.Bolty.Message.Response   (Response(..))
import qualified Database.Bolty.Message.Response   as Resp
import qualified Database.Bolty.Mtl                as Mtl
import qualified Database.Bolty.ResultSet          as RS
import           Effectful                         (Eff, IOE, (:>))
import qualified Effectful                         as Eff
import qualified Effectful.Error.Static            as EErr
import qualified Effectful.Reader.Static           as Reader
import           Effectful.Reader.Static           (Reader)
import qualified Effectful.State.Static.Local      as State

import           Test.Bolty.MockServer             (MockReply(..), defaultMockOpts, mkLoopbackConfig,
                                                    withMockBoltServerCustom)


-- ---------------------------------------------------------------------------
-- Compile-time API polymorphism checks (Bolty :> es without IOE, and Mtl)
-- ---------------------------------------------------------------------------

type DummyRow :: Type
newtype DummyRow = DummyRow Int64
  deriving stock (Eq, Show)

instance FromBolt DummyRow where
  rowDecoder = DummyRow <$> field "x" int64

-- Pure business logic using ONLY Bolty + State (no IOE :> es!)
_boltyPureBusinessLogic
  :: (Bolty :> es, State.State Int :> es)
  => Eff es (Either DecodeError DummyRow, Either DecodeError (Maybe DummyRow), Int)
_boltyPureBusinessLogic = withBoltTransaction $ do
  r1 <- queryOne @DummyRow "RETURN 1 AS x" mempty
  r2 <- queryMaybeWith (field "x" int64) "RETURN 2 AS x" mempty
  execute "CREATE (:Item)" mempty
  State.modify @Int (+ 1)
  n <- State.get @Int
  pure (r1, fmap (fmap DummyRow) r2, n)

_boltyAcceptsBoltM :: T.Text -> BoltM ResultSet
_boltyAcceptsBoltM cypher = queryResult cypher mempty

_boltyComposesWithExtraReader :: (Bolty :> es, Reader T.Text :> es) => Eff es (ResultSet, T.Text)
_boltyComposesWithExtraReader = do
  rs  <- queryResult "RETURN 1" mempty
  cfg <- Reader.ask @T.Text
  pure (rs, cfg)

_boltyPureTypeApps :: forall a es. (Bolty :> es, FromBolt a) => RowDecoder a -> Eff es ()
_boltyPureTypeApps dec = do
  _ <- Database.Bolty.query @a "RETURN 1" mempty
  _ <- queryWith @a dec "RETURN 1" mempty
  _ <- queryOne @a "RETURN 1" mempty
  _ <- queryOneWith @a dec "RETURN 1" mempty
  _ <- queryMaybe @a "RETURN 1" mempty
  _ <- queryMaybeWith @a dec "RETURN 1" mempty
  _ <- queryMeta @a "RETURN 1" mempty
  _ <- queryMetaWith @a dec "RETURN 1" mempty
  _ <- queryResultMeta "RETURN 1" mempty
  _ <- queryExplain "RETURN 1" mempty
  _ <- queryProfile @a "RETURN 1" mempty
  execute "RETURN 1" mempty
  _ <- askConnection
  _ <- withBoltTxMode @Int ReadAccess (pure 1)
  _ <- withBoltTransaction @Int (pure 1)
  _ <- withBoltReadTransaction @Int (pure 1)
  pure ()

_boltyTypeApps :: forall a es. (Bolty :> es, IOE :> es, FromBolt a) => RowDecoder a -> Eff es ()
_boltyTypeApps dec = do
  _boltyPureTypeApps @a dec
  _ <- withBoltConnection @Int (\_ -> pure 1)
  pure ()

_mtlAcceptsBoltMtl :: T.Text -> Mtl.BoltMtl ResultSet
_mtlAcceptsBoltMtl cypher = Mtl.queryResult cypher mempty

_mtlAcceptsCustomStack
  :: (Mtl.MonadReader Connection m, Mtl.MonadState Int m, MonadIO m, HasCallStack)
  => T.Text -> m (ResultSet, Int)
_mtlAcceptsCustomStack cypher = do
  rs <- Mtl.queryResult cypher mempty
  n  <- Mtl.get
  pure (rs, n)

_mtlComposesWithExceptT
  :: (Mtl.MonadReader Connection m, MonadIO m, HasCallStack)
  => T.Text -> Mtl.ExceptT String m ResultSet
_mtlComposesWithExceptT cypher = do
  rs <- Mtl.queryResult cypher mempty
  if V.null (RS.records rs) then Mtl.throwError "no rows" else pure rs

_mtlTypeApps
  :: forall a m.
     (Mtl.MonadReader Connection m, MonadIO m, MC.MonadMask m, FromBolt a, HasCallStack)
  => RowDecoder a -> m ()
_mtlTypeApps dec = do
  _ <- Mtl.query @a "RETURN 1" mempty
  _ <- Mtl.queryWith @a dec "RETURN 1" mempty
  _ <- Mtl.queryOne @a "RETURN 1" mempty
  _ <- Mtl.queryOneWith @a dec "RETURN 1" mempty
  _ <- Mtl.queryMaybe @a "RETURN 1" mempty
  _ <- Mtl.queryMaybeWith @a dec "RETURN 1" mempty
  _ <- Mtl.queryMeta @a "RETURN 1" mempty
  _ <- Mtl.queryMetaWith @a dec "RETURN 1" mempty
  _ <- Mtl.queryResultMeta "RETURN 1" mempty
  _ <- Mtl.queryExplain "RETURN 1" mempty
  _ <- Mtl.queryProfile @a "RETURN 1" mempty
  Mtl.execute "RETURN 1" mempty
  _ <- Mtl.askConnection
  _ <- Mtl.withBoltConnection @Int (\_ -> pure 1)
  _ <- Mtl.withTxModeMtl @Int ReadAccess (pure 1)
  _ <- Mtl.withTransactionMtl @Int (pure 1)
  _ <- Mtl.withReadTransactionMtl @Int (pure 1)
  _ <- Mtl.withTransaction @Int (\_ -> pure 1)
  _ <- Mtl.withReadTransaction @Int (\_ -> pure 1)
  _ <- Mtl.withTxMode @Int ReadAccess (\_ -> pure 1)
  _ <- Mtl.withRetryTransaction @Int defaultRetryConfig (\_ -> pure 1)
  _ <- Mtl.withRetryTransactionMode @Int ReadAccess defaultRetryConfig (\_ -> pure 1)
  pure ()


-- ---------------------------------------------------------------------------
-- Runtime specs
-- ---------------------------------------------------------------------------

effectsSpec :: TopSpec
effectsSpec = describe "Bolty effectful API, single-row queries, transactions & Mtl shim" $ do
  it "compile-time polymorphism checks (Bolty :> es without IOE and Mtl stacks)" $ do
    let _ = _boltyAcceptsBoltM            :: T.Text -> BoltM ResultSet
        _ = _boltyPureBusinessLogic       :: Eff '[Bolty, State.State Int, IOE] (Either DecodeError DummyRow, Either DecodeError (Maybe DummyRow), Int)
        _ = _boltyComposesWithExtraReader :: Eff '[Reader T.Text, Bolty, IOE] (ResultSet, T.Text)
        _ = _boltyTypeApps @DummyRow      :: RowDecoder DummyRow -> BoltM ()
        _ = _mtlAcceptsBoltMtl            :: T.Text -> Mtl.BoltMtl ResultSet
        _ = _mtlAcceptsCustomStack        :: T.Text -> Mtl.ReaderT Connection (Mtl.StateT Int IO) (ResultSet, Int)
        _ = _mtlComposesWithExceptT       :: T.Text -> Mtl.ExceptT String (Mtl.ReaderT Connection IO) ResultSet
        _ = _mtlTypeApps @DummyRow        :: RowDecoder DummyRow -> Mtl.BoltMtl ()
    True `shouldBe` True

  it "runBolty composes pure Bolty :> es logic (no IOE) with State, MonadMask, queryOne/queryMaybe, and transactions" $ liftIO $ do
    rowsRef <- newIORef ([] :: [V.Vector Bolt])
    let handler (0x10, _) = pure $ MockSend [RSuccess (H.singleton "fields" (PsList (V.singleton (PsString "x"))))]
        handler (0x3F, _) = do
          rs <- readIORef rowsRef
          pure $ MockSend (map RRecord rs <> [RSuccess H.empty])
        handler _ = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        -- 1. Pure Bolty :> es + State Int (without IOE) inside withBoltTransaction
        writeIORef rowsRef [V.singleton (BoltInteger 42), V.singleton (BoltInteger 99)]
        ((r1, r2, finalCount), st) <- Eff.runEff $ State.runState (10 :: Int) $ runBolty conn _boltyPureBusinessLogic
        r1 `shouldBe` Right (DummyRow 42)
        r2 `shouldBe` Right (Just (DummyRow 42))
        finalCount `shouldBe` 11
        st `shouldBe` 11

        -- 2. Empty result set: queryOne -> Left EmptyResultSet, queryMaybe -> Right Nothing
        writeIORef rowsRef []
        oneEmpty   <- runBolt conn $ queryOne @DummyRow "RETURN 1 AS x" mempty
        maybeEmpty <- runBolt conn $ queryMaybe @DummyRow "RETURN 1 AS x" mempty
        oneEmpty   `shouldBe` Left EmptyResultSet
        maybeEmpty `shouldBe` Right Nothing

        -- 3. Multi-row with bad row 1: queryOneWith / queryMaybeWith decode row 0 in O(1) and ignore row 1
        writeIORef rowsRef [V.singleton (BoltInteger 7), V.singleton (BoltString "not-an-int")]
        oneFirst   <- runBolt conn $ queryOneWith (field "x" int64) "RETURN x" mempty
        maybeFirst <- runBolt conn $ queryMaybeWith (field "x" int64) "RETURN x" mempty
        oneFirst   `shouldBe` Right 7
        maybeFirst `shouldBe` Right (Just 7)

        -- 4. MonadMask bracket works inside Eff '[Bolty, State Int, IOE]
        cleaned <- newIORef False
        (res, st2) <- Eff.runEff $ State.runState (10 :: Int) $ runBolty conn $ do
          State.modify @Int (+ 5)
          _ <- MC.try @_ @SomeException $
            MC.bracket (pure ()) (\() -> liftIO $ writeIORef cleaned True)
              (\() -> MC.throwM (userError "fail") :: Eff '[Bolty, State.State Int, IOE] ())
          n <- State.get @Int
          pure (n * 2)
        res `shouldBe` 30
        st2 `shouldBe` 15
        readIORef cleaned >>= (`shouldBe` True)

  it "withBoltTransaction commits, withBoltReadTransaction sends mode=\"r\", and both Error.throwError and runtime exceptions roll back" $ liftIO $ do
    tagsRef  <- newIORef ([] :: [(Word8, Maybe Ps)])
    let handler (tag, fs) = do
          let mMode = case (tag, fs V.!? 0) of
                (0x11, Just (PsDictionary m)) -> H.lookup "mode" m
                _                             -> Nothing
          atomicModifyIORef' tagsRef (\ts -> (ts <> [(tag, mMode)], ()))
          pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        -- Write transaction commit
        writeIORef tagsRef []
        val <- runBolt conn $ withBoltTransaction (pure (42 :: Int))
        val `shouldBe` 42
        readIORef tagsRef >>= (`shouldBe` [(0x11, Just (PsString "w")), (0x12, Nothing)])
        getState conn >>= (`shouldBe` CT.Ready)

        -- Read transaction sends mode="r"
        writeIORef tagsRef []
        rval <- runBolt conn $ withBoltReadTransaction (pure (9 :: Int))
        rval `shouldBe` 9
        readIORef tagsRef >>= (`shouldBe` [(0x11, Just (PsString "r")), (0x12, Nothing)])
        getState conn >>= (`shouldBe` CT.Ready)

        -- Effectful static Error abort (ExitCaseAbort) -> ROLLBACK
        writeIORef tagsRef []
        errRes <- Eff.runEff $ EErr.runErrorNoCallStack @T.Text $ runBolty conn $
          withBoltTransaction @Int (EErr.throwError ("app-error" :: T.Text))
        errRes `shouldBe` Left "app-error"
        readIORef tagsRef >>= (`shouldBe` [(0x11, Just (PsString "w")), (0x13, Nothing)])
        getState conn >>= (`shouldBe` CT.Ready)

        -- Runtime exception (ExitCaseException) -> ROLLBACK
        writeIORef tagsRef []
        excRes <- try @SomeException $ runBolt conn $
          withBoltTransaction @Int (MC.throwM (userError "boom-in-tx"))
        case excRes of
          Left e  -> show e `shouldBe` "user error (boom-in-tx)"
          Right _ -> expectationFailure "Expected runtime exception to propagate"
        readIORef tagsRef >>= (`shouldBe` [(0x11, Just (PsString "w")), (0x13, Nothing)])
        getState conn >>= (`shouldBe` CT.Ready)

  it "queryProfile succeeds when profile metadata is present and throws WrongMessageFormat when absent" $ liftIO $ do
    withProfileRef <- newIORef True
    let profDict = PsDictionary $ H.fromList
          [ ("operatorType", PsString "ProduceResults")
          , ("dbHits", PsInteger 3)
          , ("rows", PsInteger 1)
          ]
        handler (0x10, _) = pure $ MockSend [RSuccess (H.singleton "fields" (PsList (V.singleton (PsString "x"))))]
        handler (0x3F, _) = do
          wp <- readIORef withProfileRef
          let meta = if wp then H.singleton "profile" profDict else H.empty
          pure $ MockSend [RRecord (V.singleton (BoltInteger 11)), RSuccess meta]
        handler _ = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        (eRows, prof) <- runBolt conn $ queryProfile @DummyRow "RETURN 11 AS x" mempty
        eRows `shouldBe` Right (V.singleton (DummyRow 11))
        prDbHits prof `shouldBe` 3

        writeIORef withProfileRef False
        rMiss <- try @Error $ runBolt conn $ queryProfile @DummyRow "RETURN 11 AS x" mempty
        case rMiss of
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure $ "Expected WrongMessageFormat, got: " <> show other

  it "withRetryTransaction retries transient errors, exhausts properly, and fails fast on non-transient routing ClientErrors" $ liftIO $ do
    attemptsRef <- newIORef (0 :: Int)
    failCodeRef <- newIORef ("Neo.TransientError.Transaction.DeadlockDetected" :: T.Text)
    failCountRef <- newIORef (2 :: Int)
    beginModeRef <- newIORef (Nothing :: Maybe Ps)
    let handler (0x11, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> writeIORef beginModeRef (H.lookup "mode" m)
            _                     -> pure ()
          pure $ MockSend [RSuccess H.empty]
        handler (0x12, _) = do
          n <- atomicModifyIORef' attemptsRef (\c -> (c + 1, c + 1))
          fc <- readIORef failCountRef
          code <- readIORef failCodeRef
          if n <= fc
            then pure $ MockSend [RFailure (Resp.Failure code "mock commit fail")]
            else pure $ MockSend [RSuccess H.empty]
        handler _ = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        let rcfg = RetryConfig 3 5_000 20_000
        v <- withRetryTransaction rcfg conn (\_ -> pure (55 :: Int))
        v `shouldBe` 55
        readIORef attemptsRef >>= (`shouldBe` 3)

        -- Exhaust retries (maxRetries = 1 -> 2 attempts total, both fail) and verify ReadAccess mode="r"
        writeIORef attemptsRef 0
        writeIORef failCountRef 10
        writeIORef beginModeRef Nothing
        rEx <- try @Error $ withRetryTransactionMode ReadAccess (RetryConfig 1 5_000 20_000) conn (\_ -> pure ())
        case rEx of
          Left (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" _) -> pure ()
          other -> expectationFailure $ "Expected DeadlockDetected, got: " <> show other
        readIORef attemptsRef >>= (`shouldBe` 2)
        readIORef beginModeRef >>= (`shouldBe` Just (PsString "r"))

        -- Non-routed direct connection must NOT retry non-transient routing ClientErrors (NotALeader)
        writeIORef attemptsRef 0
        writeIORef failCodeRef "Neo.ClientError.Cluster.NotALeader"
        rFast <- try @Error $ withRetryTransaction (RetryConfig 5 50_000 200_000) conn (\_ -> pure ())
        case rFast of
          Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
          other -> expectationFailure $ "Expected NotALeader, got: " <> show other
        readIORef attemptsRef >>= (`shouldBe` 1)

  it "Database.Bolty.Mtl runs queries, queryOne/queryMaybe, MonadMask/MonadFail, and withTransactionMtl (commit, ReadAccess, ExceptT abort & exception rollback)" $ liftIO $ do
    tagsRef <- newIORef ([] :: [(Word8, Maybe Ps)])
    rowsRef <- newIORef ([V.singleton (BoltInteger 77)] :: [V.Vector Bolt])
    let handler (tag, fs) = do
          let mMode = case (tag, fs V.!? 0) of
                (0x11, Just (PsDictionary m)) -> H.lookup "mode" m
                _                             -> Nothing
          atomicModifyIORef' tagsRef (\ts -> (ts <> [(tag, mMode)], ()))
          case tag of
            0x10 -> pure $ MockSend [RSuccess (H.singleton "fields" (PsList (V.singleton (PsString "x"))))]
            0x3F -> do
              rs <- readIORef rowsRef
              pure $ MockSend (map RRecord rs <> [RSuccess H.empty])
            _ -> pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        -- MonadMask + MonadFail
        cleaned <- newIORef False
        caught <- Mtl.runBoltMtl conn $
          MC.try @Mtl.BoltMtl @SomeException $
            MC.bracket (pure ()) (\() -> liftIO $ writeIORef cleaned True) (\() -> fail "mtl-fail")
        case caught of
          Left e  -> show e `shouldBe` "user error (mtl-fail)"
          Right _ -> expectationFailure "Expected fail inside BoltMtl"
        readIORef cleaned >>= (`shouldBe` True)

        -- queryOneWith / queryMaybeWith inside BoltMtl
        rOne <- Mtl.runBoltMtl conn $ Mtl.queryOneWith (field "x" int64) "RETURN 77 AS x" mempty
        rOne `shouldBe` Right 77
        writeIORef rowsRef []
        rNone <- Mtl.runBoltMtl conn $ Mtl.queryMaybeWith (field "x" int64) "RETURN 77 AS x" mempty
        rNone `shouldBe` Right Nothing

        -- withReadTransactionMtl sends mode="r" and commits
        writeIORef tagsRef []
        rRead <- Mtl.runBoltMtl conn $ Mtl.withReadTransactionMtl (pure (5 :: Int))
        rRead `shouldBe` 5
        readIORef tagsRef >>= (`shouldBe` [(0x11, Just (PsString "r")), (0x12, Nothing)])
        getState conn >>= (`shouldBe` CT.Ready)

        -- withTransactionMtl inside ExceptT: normal return commits, throwError (ExitCaseAbort) rolls back
        writeIORef tagsRef []
        okRes <- Mtl.runReaderT
          (Mtl.runExceptT (Mtl.withTransactionMtl (pure (7 :: Int) :: Mtl.ExceptT String (Mtl.ReaderT Connection IO) Int)))
          conn
        okRes `shouldBe` Right 7
        readIORef tagsRef >>= (`shouldBe` [(0x11, Just (PsString "w")), (0x12, Nothing)])
        getState conn >>= (`shouldBe` CT.Ready)

        writeIORef tagsRef []
        abortRes <- Mtl.runReaderT
          (Mtl.runExceptT (Mtl.withTransactionMtl (Mtl.throwError "tx-abort" :: Mtl.ExceptT String (Mtl.ReaderT Connection IO) Int)))
          conn
        abortRes `shouldBe` Left "tx-abort"
        readIORef tagsRef >>= (`shouldBe` [(0x11, Just (PsString "w")), (0x13, Nothing)])
        getState conn >>= (`shouldBe` CT.Ready)

        -- withTransactionMtl runtime exception (ExitCaseException) -> ROLLBACK
        writeIORef tagsRef []
        excRes <- try @SomeException $ Mtl.runBoltMtl conn $
          Mtl.withTransactionMtl @Int (MC.throwM (userError "mtl-exc"))
        case excRes of
          Left e  -> show e `shouldBe` "user error (mtl-exc)"
          Right _ -> expectationFailure "Expected runtime exception to propagate"
        readIORef tagsRef >>= (`shouldBe` [(0x11, Just (PsString "w")), (0x13, Nothing)])
        getState conn >>= (`shouldBe` CT.Ready)
