module Test.Bolty.EffectsSpec
  ( effectsSpec
  ) where

import           Test.Sandwich                hiding (Failure, (:>))

import           Control.Exception            (SomeException, bracket, try)
import qualified Control.Monad.Catch          as MC
import qualified Control.Monad.Except         as Mtl (ExceptT, runExceptT, throwError)
import           Control.Monad.IO.Class       (MonadIO, liftIO)
import qualified Control.Monad.Reader         as Mtl (MonadReader, ReaderT(..))
import qualified Control.Monad.State.Strict   as Mtl (MonadState, StateT, get)
import qualified Data.HashMap.Strict          as HM
import           Data.Int                     (Int64)
import           Data.IORef                   (atomicModifyIORef', newIORef, readIORef, writeIORef)
import           Data.Kind                    (Type)
import           Data.PackStream.Ps           (Ps(..))
import qualified Data.Text                    as T
import qualified Data.Vector                  as V
import           Data.Word                    (Word8)
import           Effectful                    (Eff, IOE, (:>))
import qualified Effectful                    as Eff
import qualified Effectful.Error.Static       as EErr
import           Effectful.Reader.Static      (Reader)
import qualified Effectful.Reader.Static      as Reader
import qualified Effectful.State.Static.Local as State
import           GHC.Stack                    (HasCallStack)

import           Database.Bolty
import           Database.Bolty.Internal      (Failure(..), Response(..), ServerState(..), getState)
import qualified Database.Bolty.Mtl           as Mtl
import qualified Database.Bolty.ResultSet     as RS

import           Test.Bolty.MockServer        (MockReply(..), defaultMockOpts, mkLoopbackConfig,
                                               withMockBoltServerCustom)


-- ---------------------------------------------------------------------------
-- Compile-time API polymorphism checks (Bolty :> es without IOE, and Mtl)
-- ---------------------------------------------------------------------------

type DummyRow :: Type
newtype DummyRow = DummyRow Int64
  deriving stock (Eq, Show)

instance FromBolt DummyRow where
  rowDecoder = DummyRow <$> field "x" int64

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
  _ <- withBoltTxConfig @Int defaultTxConfig (pure 1)
  _ <- withBoltTxOutcome @Int defaultTxConfig (pure (1, CommitTx))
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
  _ <- Mtl.withTxConfigMtl @Int defaultTxConfig (pure 1)
  _ <- Mtl.withTxOutcomeMtl @Int defaultTxConfig (pure (1, CommitTx))
  _ <- Mtl.withTransactionMtl @Int (pure 1)
  _ <- Mtl.withReadTransactionMtl @Int (pure 1)
  _ <- Mtl.withTransaction @Int (\_ -> pure 1)
  _ <- Mtl.withReadTransaction @Int (\_ -> pure 1)
  _ <- Mtl.withTxMode @Int ReadAccess (\_ -> pure 1)
  _ <- Mtl.withTxConfig @Int defaultTxConfig (\_ -> pure 1)
  _ <- Mtl.withTxOutcome @Int defaultTxConfig (\_ -> pure (1, CommitTx))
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

  it "runBolty composes pure Bolty :> es logic with State, MonadMask, queryOne/queryMaybe, and queryMeta/queryResultMeta" $ liftIO $ do
    rowsRef <- newIORef ([] :: [V.Vector Bolt])
    let pullMeta = HM.fromList
          [ ("type", PsString "r")
          , ("t_last", PsInteger 5)
          , ("db", PsString "neo4j")
          , ("bookmark", PsString "bm-q")
          ]
        handler (0x10, _) = pure $ MockSend [RSuccess (HM.singleton "fields" (PsList (V.singleton (PsString "x"))))]
        handler (0x3F, _) = do
          rs <- readIORef rowsRef
          pure $ MockSend (map RRecord rs <> [RSuccess pullMeta])
        handler _ = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        writeIORef rowsRef [V.singleton (BoltInteger 42), V.singleton (BoltInteger 99)]
        ((r1, r2, finalCount), st) <- Eff.runEff $ State.runState (10 :: Int) $ runBolty conn _boltyPureBusinessLogic
        r1 `shouldBe` Right (DummyRow 42)
        r2 `shouldBe` Right (Just (DummyRow 42))
        finalCount `shouldBe` 11
        st `shouldBe` 11

        -- queryMeta and queryResultMeta return rows/ResultSet alongside parsed QueryMeta
        (eMetaRows, qMeta) <- runBolt conn $ queryMeta @DummyRow "RETURN x" mempty
        eMetaRows `shouldBe` Right (V.fromList [DummyRow 42, DummyRow 99])
        qMeta.type_    `shouldBe` "r"
        qMeta.t_last   `shouldBe` 5
        qMeta.db       `shouldBe` "neo4j"
        qMeta.bookmark `shouldBe` Just "bm-q"
        (rsMeta, qMeta2) <- runBolt conn $ queryResultMeta "RETURN x" mempty
        RS.fields rsMeta `shouldBe` V.singleton "x"
        V.length (RS.records rsMeta) `shouldBe` 2
        qMeta2.bookmark `shouldBe` Just "bm-q"

        -- Empty result set: valid field -> EmptyResultSet / Nothing; missing field -> MissingField!
        writeIORef rowsRef []
        oneEmpty   <- runBolt conn $ queryOne @DummyRow "RETURN 1 AS x" mempty
        maybeEmpty <- runBolt conn $ queryMaybe @DummyRow "RETURN 1 AS x" mempty
        oneTypo    <- runBolt conn $ queryOneWith (field "typo" int64) "RETURN 1 AS x" mempty
        maybeTypo  <- runBolt conn $ queryMaybeWith (field "typo" int64) "RETURN 1 AS x" mempty
        allTypo    <- runBolt conn $ queryWith (field "typo" int64) "RETURN 1 AS x" mempty
        oneEmpty   `shouldBe` Left EmptyResultSet
        maybeEmpty `shouldBe` Right Nothing
        oneTypo    `shouldBe` Left (MissingField "typo")
        maybeTypo  `shouldBe` Left (MissingField "typo")
        allTypo    `shouldBe` Left (MissingField "typo")

        -- Multi-row with bad row 1: queryOneWith / queryMaybeWith decode row 0 in O(1)
        writeIORef rowsRef [V.singleton (BoltInteger 7), V.singleton (BoltString "not-an-int")]
        oneFirst   <- runBolt conn $ queryOneWith (field "x" int64) "RETURN x" mempty
        maybeFirst <- runBolt conn $ queryMaybeWith (field "x" int64) "RETURN x" mempty
        oneFirst   `shouldBe` Right 7
        maybeFirst `shouldBe` Right (Just 7)

        -- MonadMask bracket works inside Eff '[Bolty, State Int, IOE]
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

  it "withBoltTransaction, withBoltTxConfig, and withBoltTxOutcome handle commit, rollback, metadata, aborts, RFailure vs wire drop, and InvalidState" $ liftIO $ do
    tagsRef      <- newIORef ([] :: [(Word8, Maybe (HM.HashMap T.Text Ps))])
    commitModeRef <- newIORef ("ok" :: String)
    let handler (tag, fs) = do
          let mDict = case (tag, fs V.!? 0) of
                (0x11, Just (PsDictionary m)) -> Just m
                _                             -> Nothing
          atomicModifyIORef' tagsRef (\ts -> (ts <> [(tag, mDict)], ()))
          case tag of
            0x10 -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.SyntaxError" "bad")]
            0x3F -> pure $ MockSend [RIgnored]
            0x12 -> do
              cm <- readIORef commitModeRef
              case cm of
                "rfai" -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Schema.ConstraintValidationFailed" "constraint")]
                "igno" -> pure $ MockSend [RIgnored]
                "drop" -> pure MockClose
                _      -> pure $ MockSend [RSuccess (HM.singleton "bookmark" (PsString "bm-ok"))]
            _ -> pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        -- Write transaction commit
        writeIORef tagsRef []
        val <- runBolt conn $ withBoltTransaction (pure (42 :: Int))
        val `shouldBe` 42
        readIORef tagsRef >>= \ts -> map fst ts `shouldBe` [0x11, 0x12]
        getState conn >>= (`shouldBe` Ready)

        -- withBoltTxConfig forwards full BEGIN metadata/timeout/db/bookmarks/imp_user/mode
        writeIORef tagsRef []
        let richCfg = defaultTxConfig
              { txMode      = ReadAccess
              , txTimeout   = Just 1500
              , txMetadata  = HM.singleton "op" (PsString "save")
              , txBookmarks = V.singleton "bm-prev"
              , txDatabase  = Just "analytics"
              , txImpUser   = Just "bob"
              }
        rval <- runBolt conn $ withBoltTxConfig richCfg (pure (9 :: Int))
        rval `shouldBe` 9
        readIORef tagsRef >>= \case
          [(0x11, Just m), (0x12, Nothing)] -> do
            HM.lookup "mode" m        `shouldBe` Just (PsString "r")
            HM.lookup "tx_timeout" m  `shouldBe` Just (PsInteger 1500)
            HM.lookup "tx_metadata" m `shouldBe` Just (PsDictionary (HM.singleton "op" (PsString "save")))
            HM.lookup "bookmarks" m   `shouldBe` Just (PsList (V.singleton (PsString "bm-prev")))
            HM.lookup "db" m          `shouldBe` Just (PsString "analytics")
            HM.lookup "imp_user" m    `shouldBe` Just (PsString "bob")
          other -> expectationFailure (show other)

        -- withBoltTxOutcome: CommitTx -> TxCommitted with bookmark; RollbackTx -> TxRolledBack
        writeIORef tagsRef []
        outCommit <- runBolt conn $ withBoltTxOutcome defaultTxConfig (pure (10 :: Int, CommitTx))
        case outCommit of
          TxCommitted 10 (Just "bm-ok") -> pure ()
          other -> expectationFailure (show other)
        readIORef tagsRef >>= \ts -> map fst ts `shouldBe` [0x11, 0x12]

        writeIORef tagsRef []
        outRb <- runBolt conn $ withBoltTxOutcome defaultTxConfig (pure (20 :: Int, RollbackTx))
        case outRb of
          TxRolledBack 20 -> pure ()
          other -> expectationFailure (show other)
        readIORef tagsRef >>= \ts -> map fst ts `shouldBe` [0x11, 0x13]
        getState conn >>= (`shouldBe` Ready)

        -- Effectful static Error abort (ExitCaseAbort) -> ROLLBACK
        writeIORef tagsRef []
        errRes <- Eff.runEff $ EErr.runErrorNoCallStack @T.Text $ runBolty conn $
          withBoltTransaction @Int (EErr.throwError ("app-error" :: T.Text))
        errRes `shouldBe` Left "app-error"
        readIORef tagsRef >>= \ts -> map fst ts `shouldBe` [0x11, 0x13]
        getState conn >>= (`shouldBe` Ready)

        -- Runtime exception (ExitCaseException) -> ROLLBACK
        writeIORef tagsRef []
        excRes <- try @SomeException $ runBolt conn $
          withBoltTransaction @Int (MC.throwM (userError "boom-in-tx"))
        case excRes of
          Left e  -> show e `shouldBe` "user error (boom-in-tx)"
          Right _ -> expectationFailure "Expected runtime exception to propagate"
        readIORef tagsRef >>= \ts -> map fst ts `shouldBe` [0x11, 0x13]
        getState conn >>= (`shouldBe` Ready)

        -- Explicit server RFailure on COMMIT -> propagates ResponseErrorFailure, keeps conn Ready!
        writeIORef commitModeRef "rfai"
        try @Error (runBolt conn $ withBoltTxOutcome defaultTxConfig (pure (25 :: Int, CommitTx))) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Schema.ConstraintValidationFailed" _) -> pure ()
          other -> expectationFailure $ "Expected ResponseErrorFailure, got: " <> show other
        getState conn >>= (`shouldBe` Ready)

        -- Explicit server RIgnored on COMMIT -> propagates ResponseErrorIgnored, keeps conn Ready!
        writeIORef commitModeRef "igno"
        try @Error (runBolt conn $ withBoltTxOutcome defaultTxConfig (pure (25 :: Int, CommitTx))) >>= \case
          Left ResponseErrorIgnored -> pure ()
          other -> expectationFailure $ "Expected ResponseErrorIgnored, got: " <> show other
        getState conn >>= (`shouldBe` Ready)

        -- Caught inner query failure leaving Failed + CommitTx -> propagates InvalidState, resets conn to Ready!
        writeIORef commitModeRef "ok"
        try @Error (runBolt conn $ withBoltTxOutcome defaultTxConfig $ do
            _ <- MC.try @BoltM @Error (execute "BAD" mempty)
            pure (26 :: Int, CommitTx)) >>= \case
          Left (InvalidState Failed "COMMIT") -> pure ()
          other -> expectationFailure $ "Expected InvalidState Failed COMMIT, got: " <> show other
        getState conn >>= (`shouldBe` Ready)

        -- Genuine ambiguous wire drop on COMMIT -> TxCommitUnconfirmed and marks Defunct
        writeIORef commitModeRef "drop"
        outUnc <- runBolt conn $ withBoltTxOutcome defaultTxConfig (pure (30 :: Int, CommitTx))
        case outUnc of
          TxCommitUnconfirmed 30 _ -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` Defunct)

  it "queryExplain, queryProfile, and queryProfileWith avoid double prefixes and work in Bolty and Mtl" $ liftIO $ do
    withProfileRef <- newIORef True
    seenCypherRef  <- newIORef ([] :: [T.Text])
    let planDict = PsDictionary $ HM.fromList [("operatorType", PsString "ProduceResults")]
        profDict = PsDictionary $ HM.fromList
          [ ("operatorType", PsString "ProduceResults")
          , ("dbHits", PsInteger 3)
          , ("rows", PsInteger 1)
          ]
        handler (0x10, fs) = do
          case fs V.!? 0 of
            Just (PsString q) -> atomicModifyIORef' seenCypherRef (\xs -> (xs <> [q], ()))
            _                 -> pure ()
          pure $ MockSend [RSuccess (HM.singleton "fields" (PsList (V.singleton (PsString "x"))))]
        handler (0x3F, _) = do
          wp <- readIORef withProfileRef
          let meta = if wp
                then HM.fromList [("profile", profDict), ("plan", planDict)]
                else HM.empty
          pure $ MockSend [RRecord (V.singleton (BoltInteger 11)), RSuccess meta]
        handler _ = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        (eRows, prof) <- runBolt conn $ queryProfile @DummyRow "RETURN 11 AS x" mempty
        eRows `shouldBe` Right (V.singleton (DummyRow 11))
        prDbHits prof `shouldBe` 3

        (eRowsW, profW) <- runBolt conn $ queryProfileWith (field "x" int64) "  profile\nRETURN 11 AS x" mempty
        eRowsW `shouldBe` Right (V.singleton 11)
        prDbHits profW `shouldBe` 3

        (eRowsM, profM) <- Mtl.runBoltMtl conn $ Mtl.queryProfileWith (field "x" int64) "PROFILE RETURN 11 AS x" mempty
        eRowsM `shouldBe` Right (V.singleton 11)
        prDbHits profM `shouldBe` 3

        mPlan1 <- runBolt conn $ queryExplain "RETURN 11 AS x" mempty
        (pnOperatorType <$> mPlan1) `shouldBe` Just "ProduceResults"
        mPlan2 <- Mtl.runBoltMtl conn $ Mtl.queryExplain "  explain RETURN 11 AS x" mempty
        (pnOperatorType <$> mPlan2) `shouldBe` Just "ProduceResults"

        readIORef seenCypherRef >>= (`shouldBe`
          [ "PROFILE RETURN 11 AS x"
          , "  profile\nRETURN 11 AS x"
          , "PROFILE RETURN 11 AS x"
          , "EXPLAIN RETURN 11 AS x"
          , "  explain RETURN 11 AS x"
          ])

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
            Just (PsDictionary m) -> writeIORef beginModeRef (HM.lookup "mode" m)
            _                     -> pure ()
          pure $ MockSend [RSuccess HM.empty]
        handler (0x12, _) = do
          n <- atomicModifyIORef' attemptsRef (\c -> (c + 1, c + 1))
          fc <- readIORef failCountRef
          code <- readIORef failCodeRef
          if n <= fc
            then pure $ MockSend [RFailure (Failure code "mock commit fail")]
            else pure $ MockSend [RSuccess HM.empty]
        handler _ = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        let rcfg = RetryConfig 3 5_000 20_000
        v <- withRetryTransaction rcfg conn (\_ -> pure (55 :: Int))
        v `shouldBe` 55
        readIORef attemptsRef >>= (`shouldBe` 3)

        writeIORef attemptsRef 0
        writeIORef failCountRef 10
        writeIORef beginModeRef Nothing
        rEx <- try @Error $ withRetryTransactionMode ReadAccess (RetryConfig 1 5_000 20_000) conn (\_ -> pure ())
        case rEx of
          Left (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" _) -> pure ()
          other -> expectationFailure $ "Expected DeadlockDetected, got: " <> show other
        readIORef attemptsRef >>= (`shouldBe` 2)
        readIORef beginModeRef >>= (`shouldBe` Just (PsString "r"))

        writeIORef attemptsRef 0
        writeIORef failCodeRef "Neo.ClientError.Cluster.NotALeader"
        rFast <- try @Error $ withRetryTransaction (RetryConfig 5 50_000 200_000) conn (\_ -> pure ())
        case rFast of
          Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
          other -> expectationFailure $ "Expected NotALeader, got: " <> show other
        readIORef attemptsRef >>= (`shouldBe` 1)

  it "Database.Bolty.Mtl runs queries, queryMeta/queryResultMeta, withTransactionMtl, withTxConfigMtl, withTxOutcome, and withTxOutcomeMtl" $ liftIO $ do
    tagsRef <- newIORef ([] :: [(Word8, Maybe (HM.HashMap T.Text Ps))])
    rowsRef <- newIORef ([V.singleton (BoltInteger 77)] :: [V.Vector Bolt])
    failCommitRef <- newIORef False
    let pullMeta = HM.fromList
          [ ("type", PsString "r")
          , ("t_last", PsInteger 9)
          , ("db", PsString "analytics")
          , ("bookmark", PsString "bm-mtl-q")
          ]
        handler (tag, fs) = do
          let mDict = case (tag, fs V.!? 0) of
                (0x11, Just (PsDictionary m)) -> Just m
                _                             -> Nothing
          atomicModifyIORef' tagsRef (\ts -> (ts <> [(tag, mDict)], ()))
          case tag of
            0x10 -> pure $ MockSend [RSuccess (HM.singleton "fields" (PsList (V.singleton (PsString "x"))))]
            0x3F -> do
              rs <- readIORef rowsRef
              pure $ MockSend (map RRecord rs <> [RSuccess pullMeta])
            0x12 -> do
              fc <- readIORef failCommitRef
              if fc
                then pure MockClose
                else pure $ MockSend [RSuccess (HM.singleton "bookmark" (PsString "bm-mtl"))]
            _ -> pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        cleaned <- newIORef False
        caught <- Mtl.runBoltMtl conn $
          MC.try @Mtl.BoltMtl @SomeException $
            MC.bracket (pure ()) (\() -> liftIO $ writeIORef cleaned True) (\() -> fail "mtl-fail")
        case caught of
          Left e  -> show e `shouldBe` "user error (mtl-fail)"
          Right _ -> expectationFailure "Expected fail inside BoltMtl"
        readIORef cleaned >>= (`shouldBe` True)

        rOne <- Mtl.runBoltMtl conn $ Mtl.queryOneWith (field "x" int64) "RETURN 77 AS x" mempty
        rOne `shouldBe` Right 77
        (eMtlMeta, mtlMeta) <- Mtl.runBoltMtl conn $ Mtl.queryMeta @DummyRow "RETURN 77 AS x" mempty
        eMtlMeta `shouldBe` Right (V.singleton (DummyRow 77))
        mtlMeta.type_    `shouldBe` "r"
        mtlMeta.t_last   `shouldBe` 9
        mtlMeta.db       `shouldBe` "analytics"
        mtlMeta.bookmark `shouldBe` Just "bm-mtl-q"
        (rsMtlMeta, mtlMeta2) <- Mtl.runBoltMtl conn $ Mtl.queryResultMeta "RETURN 77 AS x" mempty
        RS.fields rsMtlMeta `shouldBe` V.singleton "x"
        V.length (RS.records rsMtlMeta) `shouldBe` 1
        mtlMeta2.bookmark `shouldBe` Just "bm-mtl-q"

        writeIORef rowsRef []
        rNone <- Mtl.runBoltMtl conn $ Mtl.queryMaybeWith (field "x" int64) "RETURN 77 AS x" mempty
        rNone `shouldBe` Right Nothing
        rTypo <- Mtl.runBoltMtl conn $ Mtl.queryMaybeWith (field "typo" int64) "RETURN 77 AS x" mempty
        rTypo `shouldBe` Left (MissingField "typo")

        let tagModes = map (\(t, md) -> (t, md >>= HM.lookup "mode"))
        writeIORef tagsRef []
        rRead <- Mtl.runBoltMtl conn $ Mtl.withReadTransactionMtl (pure (5 :: Int))
        rRead `shouldBe` 5
        readIORef tagsRef >>= (\ts -> tagModes ts `shouldBe` [(0x11, Just (PsString "r")), (0x12, Nothing)])
        getState conn >>= (`shouldBe` Ready)

        -- withTxConfigMtl forwards full custom TxConfig fields on BEGIN
        writeIORef tagsRef []
        let customMtlTx = defaultTxConfig
              { txMode      = ReadAccess
              , txTimeout   = Just 2500
              , txMetadata  = HM.singleton "src" (PsString "mtl")
              , txDatabase  = Just "analytics"
              , txImpUser   = Just "carol"
              }
        rCustom <- Mtl.runBoltMtl conn $ Mtl.withTxConfigMtl customMtlTx (pure (6 :: Int))
        rCustom `shouldBe` 6
        readIORef tagsRef >>= \case
          [(0x11, Just m), (0x12, Nothing)] -> do
            HM.lookup "mode" m        `shouldBe` Just (PsString "r")
            HM.lookup "tx_timeout" m  `shouldBe` Just (PsInteger 2500)
            HM.lookup "tx_metadata" m `shouldBe` Just (PsDictionary (HM.singleton "src" (PsString "mtl")))
            HM.lookup "db" m          `shouldBe` Just (PsString "analytics")
            HM.lookup "imp_user" m    `shouldBe` Just (PsString "carol")
          other -> expectationFailure (show other)

        writeIORef tagsRef []
        okRes <- Mtl.runReaderT
          (Mtl.runExceptT (Mtl.withTransactionMtl (pure (7 :: Int) :: Mtl.ExceptT String (Mtl.ReaderT Connection IO) Int)))
          conn
        okRes `shouldBe` Right 7
        readIORef tagsRef >>= (\ts -> tagModes ts `shouldBe` [(0x11, Just (PsString "w")), (0x12, Nothing)])

        writeIORef tagsRef []
        abortRes <- Mtl.runReaderT
          (Mtl.runExceptT (Mtl.withTransactionMtl (Mtl.throwError "tx-abort" :: Mtl.ExceptT String (Mtl.ReaderT Connection IO) Int)))
          conn
        abortRes `shouldBe` Left "tx-abort"
        readIORef tagsRef >>= (\ts -> tagModes ts `shouldBe` [(0x11, Just (PsString "w")), (0x13, Nothing)])

        -- IO-callback Mtl.withTxOutcome shim
        writeIORef tagsRef []
        outIoShim <- Mtl.runBoltMtl conn $ Mtl.withTxOutcome defaultTxConfig (\_ -> pure (11 :: Int, CommitTx))
        case outIoShim of
          TxCommitted 11 (Just "bm-mtl") -> pure ()
          other -> expectationFailure (show other)
        readIORef tagsRef >>= (\ts -> tagModes ts `shouldBe` [(0x11, Just (PsString "w")), (0x12, Nothing)])

        writeIORef tagsRef []
        outMtlRb <- Mtl.runBoltMtl conn $ Mtl.withTxOutcomeMtl defaultTxConfig (pure (8 :: Int, RollbackTx))
        case outMtlRb of
          TxRolledBack 8 -> pure ()
          other -> expectationFailure (show other)
        readIORef tagsRef >>= (\ts -> tagModes ts `shouldBe` [(0x11, Just (PsString "w")), (0x13, Nothing)])

        writeIORef tagsRef []
        outMtlOk <- Mtl.runBoltMtl conn $ Mtl.withTxOutcomeMtl defaultTxConfig (pure (9 :: Int, CommitTx))
        case outMtlOk of
          TxCommitted 9 (Just "bm-mtl") -> pure ()
          other -> expectationFailure (show other)

        writeIORef failCommitRef True
        outMtlUnc <- Mtl.runBoltMtl conn $ Mtl.withTxOutcomeMtl defaultTxConfig (pure (10 :: Int, CommitTx))
        case outMtlUnc of
          TxCommitUnconfirmed 10 _ -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` Defunct)
