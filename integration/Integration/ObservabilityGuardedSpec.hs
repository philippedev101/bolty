module Integration.ObservabilityGuardedSpec
  ( loggingTestSuite
  , notificationTestSuite
  , statsTestSuite
  , guardedTestSuite
  ) where

import           Test.Sandwich

import           Control.Exception                 (SomeException, bracket, fromException, try)
import           Control.Monad                     (void)
import           Control.Monad.IO.Class            (liftIO)
import           Data.Default                      (def)
import qualified Data.HashMap.Lazy                 as H
import           Data.IORef                        (modifyIORef', newIORef, readIORef, writeIORef)
import qualified Data.Text                         as T
import qualified Data.Vector                       as V
import qualified Validation                        as Val

import           Data.PackStream.Ps                (Ps(..))
import           Database.Bolty
import           Database.Bolty.Connection         (queryIO, queryIO', queryPIO)
import           Database.Bolty.Guarded            (ReadOutcome(..), WriteOutcome(..),
                                                    describeReadOutcome, describeWriteOutcome,
                                                    withConfirmedWriteTransaction,
                                                    withConfirmedWriteTransaction',
                                                    withReadOnlyTransaction,
                                                    withReadOnlyTransaction')
import           Database.Bolty.Logging            (QueryErrorLog(..), QueryLog(..))
import           Database.Bolty.Message.Response   (SuccessPull(..))
import           Database.Bolty.Notification       (Notification(..))
import           Database.Bolty.Stats              (QueryStats(..))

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
    it "CREATE reports nodesCreated and propertiesSet; read-only query reports Nothing" $ liftIO $ do
      rRead <- wp $ \p -> queryIO' p "RETURN 1 AS n"
      parsedStats (infos rRead) `shouldBe` Nothing

      withCleanLabel neo4j5Config "TestStats" $ \lbl -> do
        rCreate <- wp $ \p -> queryIO' p ("CREATE (n:" <> lbl <> " {a: 1, b: 2}) RETURN n")
        case parsedStats (infos rCreate) of
          Nothing -> expectationFailure "Expected stats for CREATE"
          Just qs -> do
            nodesCreated qs `shouldBe` 1
            (propertiesSet qs > 0) `shouldBe` True


assertReadDidNotCommit :: Either SomeException ReadOutcome -> IO ()
assertReadDidNotCommit outcome = case outcome of
  Right (ReadAbortedByWrite _) -> pure ()
  Left e
    | Just (ResponseErrorFailure code _) <- fromException @Error e
    , T.isInfixOf "AccessMode" code -> pure ()
    | otherwise -> expectationFailure $
        "expected ReadAbortedByWrite or AccessMode ResponseErrorFailure, got " <> show e
  Right other -> expectationFailure $
    "expected ReadAbortedByWrite or AccessMode ResponseErrorFailure, got " <> T.unpack (describeReadOutcome other)


guardedTestSuite :: TopSpec
guardedTestSuite = do
  let wp :: (Connection -> IO a) -> IO a
      wp = mkWithConn neo4j5Config
      countNodes lbl = wp $ \p -> do
        r <- queryIO p ("MATCH (n:" <> lbl <> ") RETURN count(n) AS c")
        case asInt (V.head $ V.head r) of
          Just n  -> pure n
          Nothing -> error "expected an int"

  describe "Database.Bolty.Guarded (real Neo4j)" $ do
    it "withReadOnlyTransaction returns ReadOK for read-only Cypher and blocks CREATE/DELETE" $ liftIO $
      withCleanLabel neo4j5Config "BoltyGuardedReadTest" $ \lbl -> do
        outcome <- wp $ \conn -> withReadOnlyTransaction conn "RETURN 1 AS x" H.empty
        case outcome of
          Right (ReadOK _ _) -> pure ()
          other -> expectationFailure $ either show (T.unpack . describeReadOutcome) other

        oCreate <- wp $ \conn ->
          withReadOnlyTransaction conn ("CREATE (:" <> lbl <> " {tag: 'nope'}) RETURN 1") H.empty
        assertReadDidNotCommit oCreate
        countNodes lbl >>= (`shouldBe` 0)

        wp $ \p -> void $ queryIO p ("CREATE (:" <> lbl <> " {a: 1})")
        oDel <- wp $ \conn ->
          withReadOnlyTransaction conn ("MATCH (n:" <> lbl <> ") DELETE n RETURN count(n)") H.empty
        assertReadDidNotCommit oDel
        countNodes lbl >>= (`shouldBe` 1)

    it "withConfirmedWriteTransaction commits on match (including confirm=0) and rolls back on mismatch" $ liftIO $
      withCleanLabel neo4j5Config "BoltyGuardedWriteTest" $ \lbl -> do
        -- CREATE (:X {a:1}) reports affected = node + property + label = 3
        oOk <- wp $ \conn ->
          withConfirmedWriteTransaction conn ("CREATE (:" <> lbl <> " {a: 1})") H.empty 3
        case oOk of
          Right (WriteCommitted _ _) -> pure ()
          other -> expectationFailure $ either show (T.unpack . describeWriteOutcome) other
        countNodes lbl >>= (`shouldBe` 1)

        oMis <- wp $ \conn ->
          withConfirmedWriteTransaction conn ("CREATE (:" <> lbl <> " {a: 99})") H.empty 99
        case oMis of
          Right (WriteAbortedMismatch 99 3 _) -> pure ()
          other -> expectationFailure $ either show (T.unpack . describeWriteOutcome) other
        countNodes lbl >>= (`shouldBe` 1)

        oZero <- wp $ \conn ->
          withConfirmedWriteTransaction conn ("MATCH (n:" <> lbl <> "Nonexistent) DETACH DELETE n") H.empty 0
        case oZero of
          Right (WriteCommitted _ _) -> pure ()
          other -> expectationFailure $ either show (T.unpack . describeWriteOutcome) other

    it "pool variants succeed on live pool and capture pool acquire failures in Left" $ liftIO $
      withCleanLabel neo4j5Config "BoltyGuardedPoolTest" $ \lbl -> do
        cfg <- mkGetConfig neo4j5Config
        bracket (createPool cfg defaultPoolConfig) destroyPool $ \pool -> do
          oRead <- withReadOnlyTransaction' pool "RETURN 1 AS x" H.empty
          case oRead of
            Right (ReadOK _ _) -> pure ()
            other -> expectationFailure $ either show (T.unpack . describeReadOutcome) other
          oWrite <- withConfirmedWriteTransaction' pool ("CREATE (:" <> lbl <> " {a: 1})") H.empty 3
          case oWrite of
            Right (WriteCommitted _ _) -> pure ()
            other -> expectationFailure $ either show (T.unpack . describeWriteOutcome) other
        countNodes lbl >>= (`shouldBe` 1)

        oDead <- withClosedPort $ \closedPort -> do
          let badCfg = def { host = "127.0.0.1", port = closedPort, scheme = None, use_tls = False }
          case validateConfig badCfg of
            Val.Failure e  -> fail (show e)
            Val.Success vc -> bracket (createPool vc defaultPoolConfig) destroyPool $ \pool ->
              withReadOnlyTransaction' pool "RETURN 1" H.empty
        case oDead of
          Left _  -> pure ()
          Right r -> expectationFailure $ "expected Left from broken pool, got " <> T.unpack (describeReadOutcome r)
