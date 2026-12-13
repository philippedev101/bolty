module Integration.ObservabilityTxSpec
  ( loggingTestSuite
  , notificationTestSuite
  , statsTestSuite
  , txOutcomeTestSuite
  ) where

import           Test.Sandwich

import           Control.Exception                 (SomeException, bracket, fromException, try)
import           Control.Monad                     (void)
import           Control.Monad.IO.Class            (liftIO)
import           Data.Default                      (def)
import qualified Data.HashMap.Strict               as H
import           Data.IORef                        (modifyIORef', newIORef, readIORef, writeIORef)
import qualified Data.Text                         as T
import qualified Data.Vector                       as V
import qualified Validation                        as Val

import           Data.PackStream.Ps                (Ps(..))
import           Database.Bolty
import           Database.Bolty.Internal           (SuccessPull(..), queryIO, queryIO', queryPIO)
import           Database.Bolty.Logging            (QueryErrorLog(..), QueryLog(..))
import           Database.Bolty.Notification       (Notification(..))
import           Database.Bolty.Stats              (QueryStats(..), hasAnyUpdates)

import           Integration.Harness               (mkGetConfig, mkWithConn, neo4j5Config,
                                                    withCleanLabel, withClosedPort)


setQueryLogger :: Maybe (QueryLog -> QueryMeta -> IO ()) -> Config -> Config
setQueryLogger ql Config{..} = Config { queryLogger = ql, .. }


loggingTestSuite :: TopSpec
loggingTestSuite = describe "Query logging" $ do
  it "queryLogger fires with cypher, row count, params, positive client time, and non-negative server timing" $ do
    logRef <- liftIO $ newIORef (Nothing :: Maybe QueryLog)
    cfg <- liftIO neo4j5Config
    let cfgWithLogger = setQueryLogger (Just (\ql _meta -> writeIORef logRef (Just ql))) cfg
    vc <- liftIO $ mkGetConfig (pure cfgWithLogger)
    liftIO $ bracket (connect vc) close $ \pipe -> do
      _ <- queryIO pipe "UNWIND range(1, 5) AS n RETURN n"
      readIORef logRef >>= \case
        Nothing -> expectationFailure "Logger should have been called"
        Just ql -> do
          qlCypher ql `shouldBe` "UNWIND range(1, 5) AS n RETURN n"
          qlRowCount ql `shouldBe` 5
          (qlClientTime ql > 0) `shouldBe` True
          (qlServerFirst ql >= 0) `shouldBe` True
          (qlServerLast ql >= 0) `shouldBe` True
      _ <- queryPIO pipe "RETURN $x AS n" (H.singleton "x" (PsInteger 42))
      readIORef logRef >>= \case
        Nothing -> expectationFailure "Logger should have been called for parameterized query"
        Just ql -> do
          qlCypher ql `shouldBe` "RETURN $x AS n"
          H.member "x" (qlParameters ql) `shouldBe` True

  it "queryErrorLogger fires on invalid Cypher and not on success" $ do
    errRef <- liftIO $ newIORef ([] :: [QueryErrorLog])
    cfg <- liftIO neo4j5Config
    vc <- liftIO $ mkGetConfig (pure cfg { queryErrorLogger = Just (\qel -> modifyIORef' errRef (qel :)) })
    (afterOk, badRes) <- liftIO $ bracket (connect vc) close $ \pipe -> do
      _ <- queryPIO pipe "RETURN 1 AS ok" H.empty
      afterOk' <- readIORef errRef
      badRes' <- try @SomeException $
        queryPIO pipe "INVALID CYPHER SYNTAX" (H.singleton "k" (PsInteger 7))
      pure (afterOk', badRes')
    length afterOk `shouldBe` 0
    case badRes of
      Right _ -> expectationFailure "Expected invalid Cypher to throw"
      Left _  -> pure ()
    errs <- liftIO $ readIORef errRef
    case errs of
      [qel] -> do
        qelCypher qel `shouldBe` "INVALID CYPHER SYNTAX"
        H.member "k" (qelParameters qel) `shouldBe` True
        (qelClientTime qel > 0) `shouldBe` True
      other -> expectationFailure $ "Expected 1 QueryErrorLog, got " <> show (length other)


notificationTestSuite :: TopSpec
notificationTestSuite = describe "Notifications" $ do
  it "notificationHandler and parsedNotifications capture cartesian product warning and stay empty for simple query" $ do
    notifsRef <- liftIO $ newIORef ([] :: [Notification])
    cfg <- liftIO neo4j5Config
    vc <- liftIO $ mkGetConfig (pure cfg { notificationHandler = Just (\n -> modifyIORef' notifsRef (n :)) })
    liftIO $ bracket (connect vc) close $ \pipe -> do
      _ <- queryIO pipe "RETURN 1 AS n"
      readIORef notifsRef >>= (`shouldBe` [])
      res <- queryIO' pipe "MATCH (a), (b) RETURN count(*)"
      (V.length (parsedNotifications (infos res)) > 0) `shouldBe` True
    notifs <- liftIO $ readIORef notifsRef
    any (T.isInfixOf "CartesianProduct" . nCode) notifs `shouldBe` True


statsTestSuite :: TopSpec
statsTestSuite = do
  let wp :: (Connection -> IO a) -> IO a
      wp = mkWithConn neo4j5Config

  describe "Query statistics" $ do
    it "CREATE reports nodesCreated, propertiesSet, and hasAnyUpdates; read-only query reports Nothing" $ liftIO $ do
      rRead <- wp $ \p -> queryIO' p "RETURN 1 AS n"
      parsedStats (infos rRead) `shouldBe` Nothing

      withCleanLabel neo4j5Config "TestStats" $ \lbl -> do
        rCreate <- wp $ \p -> queryIO' p ("CREATE (n:" <> lbl <> " {a: 1, b: 2}) RETURN n")
        case parsedStats (infos rCreate) of
          Nothing -> expectationFailure "Expected stats for CREATE"
          Just qs -> do
            nodesCreated qs `shouldBe` 1
            (propertiesSet qs > 0) `shouldBe` True
            hasAnyUpdates qs `shouldBe` True


txOutcomeTestSuite :: TopSpec
txOutcomeTestSuite = do
  let wp :: (Connection -> IO a) -> IO a
      wp = mkWithConn neo4j5Config
      countNodes lbl = wp $ \p -> do
        r <- queryIO p ("MATCH (n:" <> lbl <> ") RETURN count(n) AS c")
        case asInt (V.head $ V.head r) of
          Just n  -> pure n
          Nothing -> error "expected an int"

  describe "TxConfig & TxOutcome (real Neo4j)" $ do
    it "withTxOutcome commits on CommitTx and rolls back cleanly on RollbackTx" $ liftIO $
      withCleanLabel neo4j5Config "BoltyTxOutcomeTest" $ \lbl -> do
        -- Commit path with TxConfig metadata and timeout
        let cfg = defaultTxConfig
              { txTimeout = Just 5000
              , txMetadata = H.singleton "app" (PsString "bolty-integration")
              }
        outCommit <- wp $ \conn -> withTxOutcome cfg conn $ \txConn -> do
          (_, meta) <- runBolt txConn $
            queryResultMeta ("CREATE (:" <> lbl <> " {a: 1}) RETURN 1 AS x") H.empty
          pure (maybe False hasAnyUpdates (parsedStats meta), CommitTx)
        case outCommit of
          TxCommitted True bm -> (bm /= Nothing) `shouldBe` True
          other -> expectationFailure $ "expected TxCommitted True with bookmark, got " <> show other
        countNodes lbl >>= (`shouldBe` 1)

        -- Rollback path (dry-run pattern)
        outRollback <- wp $ \conn -> withTxOutcome defaultTxConfig conn $ \txConn -> do
          (_, meta) <- runBolt txConn $
            queryResultMeta ("CREATE (:" <> lbl <> " {a: 99}) RETURN 1 AS x") H.empty
          pure (parsedStats meta, RollbackTx)
        case outRollback of
          TxRolledBack (Just qs) -> nodesCreated qs `shouldBe` 1
          other -> expectationFailure $ "expected TxRolledBack (Just qs), got " <> show other
        countNodes lbl >>= (`shouldBe` 1)

    it "withTxConfig ReadAccess rejects writes on Neo4j 5+" $ liftIO $
      withCleanLabel neo4j5Config "BoltyTxReadTest" $ \lbl -> do
        let readCfg = defaultTxConfig { txMode = ReadAccess }
        r <- try @SomeException $ wp $ \conn -> withTxConfig readCfg conn $ \txConn ->
          void $ queryIO txConn ("CREATE (:" <> lbl <> " {tag: 'nope'})")
        case r of
          Left e
            | Just (ResponseErrorFailure code _) <- fromException @Error e
            , T.isInfixOf "AccessMode" code -> pure ()
            | otherwise -> expectationFailure $ "expected AccessMode failure, got " <> show e
          Right _ -> expectationFailure "expected write in ReadAccess transaction to fail"
        countNodes lbl >>= (`shouldBe` 0)

    it "withBoltTxOutcome and withPoolTxOutcome work live and propagate pool failures" $ liftIO $
      withCleanLabel neo4j5Config "BoltyTxPoolOutcomeTest" $ \lbl -> do
        cfg <- mkGetConfig neo4j5Config
        bracket (createPool cfg defaultPoolConfig) destroyPool $ \pool -> do
          o1 <- withPoolTxOutcome defaultTxConfig pool $ \txConn -> do
            res <- runBolt txConn $ queryOneWith (field "x" int64) ("CREATE (:" <> lbl <> " {a: 1}) RETURN 7 AS x") H.empty
            pure (res, CommitTx)
          case o1 of
            TxCommitted (Right 7) _ -> pure ()
            other -> expectationFailure $ "expected TxCommitted (Right 7), got " <> show other

          o2 <- withConnection pool $ \conn ->
            runBolt conn $ withBoltTxOutcome defaultTxConfig $ do
              execute ("CREATE (:" <> lbl <> " {a: 2})") H.empty
              pure ("dry-run" :: T.Text, RollbackTx)
          case o2 of
            TxRolledBack "dry-run" -> pure ()
            other -> expectationFailure $ "expected TxRolledBack \"dry-run\", got " <> show other
        countNodes lbl >>= (`shouldBe` 1)

        resDead <- try @SomeException $ withClosedPort $ \closedPort -> do
          let badCfg = def { host = "127.0.0.1", port = closedPort, scheme = None, use_tls = False }
          case validateConfig badCfg of
            Val.Failure e  -> fail (show e)
            Val.Success vc -> bracket (createPool vc defaultPoolConfig) destroyPool $ \pool ->
              withPoolTxOutcome (defaultTxConfig { txMode = ReadAccess }) pool $ \_ ->
                pure ((), CommitTx)
        case resDead of
          Left _  -> pure ()
          Right _ -> expectationFailure "expected broken pool to throw"
