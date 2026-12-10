module Integration.RoutingSessionSpec
  ( routingTestSuite
  , sessionTestSuite
  , routingSessionTests
  , failoverTests
  , routingEdgeCaseTests
  ) where

import           Test.Sandwich

import           Control.Exception      (SomeException, bracket, try)
import           Control.Monad          (void)
import           Control.Monad.IO.Class (liftIO)
import           Data.IORef             (newIORef, readIORef, writeIORef)
import qualified Data.Text              as T
import qualified Data.Vector            as V
import qualified Validation             as Val

import           Database.Bolty
import           Database.Bolty.Connection (queryIO)
import           Database.Bolty.Logging    (QueryErrorLog(..))

import           Integration.Harness    (mkGetConfig, mkWithConn, neo4j5Config, withCleanLabel,
                                         withClosedPort)


routingTestSuite :: String -> IO Config -> TopSpec
routingTestSuite label mkBaseConfig = do
  let mkRoutingConfig = do
        cfg <- mkBaseConfig
        pure cfg { routing = Routing }
      getRoutingConf = mkGetConfig mkRoutingConfig
      wrp f = mkWithConn mkRoutingConfig f
      clean = withCleanLabel mkBaseConfig

  describe (label ++ " - Routing") $ do
    it "fetches routing table with host:port addresses for all roles" $ do
      result <- liftIO $ wrp $ \p -> getRoutingTable p Nothing
      (ttl result > 0) `shouldBe` True
      (V.length (writers result) > 0) `shouldBe` True
      (V.length (readers result) > 0) `shouldBe` True
      (V.length (routers result) > 0) `shouldBe` True
      V.forM_ (writers result <> readers result <> routers result) $ \addr ->
        T.isInfixOf ":" addr `shouldBe` True

    it "withRoutingConnection and withRoutingTransaction execute reads and writes" $ liftIO $ do
      cfg <- getRoutingConf
      bracket (createRoutingPool cfg defaultRoutingPoolConfig) destroyRoutingPool $ \rp -> do
        r1 <- withRoutingConnection rp ReadAccess $ \p -> queryIO p "RETURN 1 AS n"
        asInt (V.head $ V.head r1) `shouldBe` Just 1

        clean "TestRoutingWrite" $ \lbl -> do
          withRoutingConnection rp WriteAccess $ \p -> void $ queryIO p ("CREATE (n:" <> lbl <> " {value: 1})")
          r2 <- withRoutingConnection rp ReadAccess $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN n.value AS v")
          asInt (V.head $ V.head r2) `shouldBe` Just 1

        clean "TestRoutingTx" $ \lbl -> do
          withRoutingTransaction rp WriteAccess $ \conn -> void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 42})")
          r3 <- withRoutingConnection rp ReadAccess $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN n.value AS v")
          asInt (V.head $ V.head r3) `shouldBe` Just 42

    it "routingPoolCounters tracks acquisitions and propagates queryErrorLogger" $ do
      errRef <- liftIO $ newIORef (Nothing :: Maybe QueryErrorLog)
      baseCfg <- liftIO mkRoutingConfig
      vc <- liftIO $ mkGetConfig (pure baseCfg { queryErrorLogger = Just (writeIORef errRef . Just) })
      (c0, c1, logged) <- liftIO $ bracket (createRoutingPool vc defaultRoutingPoolConfig) destroyRoutingPool $ \rp -> do
        c0' <- routingPoolCounters rp
        _ <- withRoutingConnection rp ReadAccess $ \p -> queryIO p "RETURN 1 AS n"
        c1' <- routingPoolCounters rp
        _ <- try @SomeException $ withRoutingConnection rp ReadAccess $ \p -> queryIO p "THIS IS NOT VALID CYPHER"
        logged' <- readIORef errRef
        pure (c0', c1', logged')
      pcTotalAcqs c0 `shouldBe` 0
      pcTotalAcqs c1 `shouldBe` 1
      case logged of
        Nothing  -> expectationFailure "Expected queryErrorLogger to fire through RoutingPool"
        Just qel -> qelCypher qel `shouldBe` "THIS IS NOT VALID CYPHER"


sessionTestSuite :: String -> IO Config -> TopSpec
sessionTestSuite label mkConfig = do
  let getConf = mkGetConfig mkConfig
      clean   = withCleanLabel mkConfig

  describe (label ++ " - Sessions") $ do
    it "writeTransaction commits, readTransaction reads, and writeTransaction rolls back on error" $ liftIO $ do
      cfg <- getConf
      bracket (createPool cfg defaultPoolConfig) destroyPool $ \pool -> do
        session <- createSession pool defaultSessionConfig
        clean "TestSessionWrite" $ \lbl -> do
          rW <- writeTransaction session $ \conn -> queryIO conn ("CREATE (n:" <> lbl <> " {value: 1}) RETURN n.value AS v")
          asInt (V.head $ V.head rW) `shouldBe` Just 1

        rR <- readTransaction session $ \conn -> queryIO conn "RETURN 42 AS n"
        asInt (V.head $ V.head rR) `shouldBe` Just 42

        clean "TestSessionRB" $ \lbl -> do
          withConnection pool $ \p -> void $ queryIO p ("CREATE (n:" <> lbl <> " {value: 1})")
          rErr :: Either SomeException () <- try $ writeTransaction session $ \conn -> do
            _ <- queryIO conn ("MATCH (n:" <> lbl <> ") DELETE n")
            _ <- queryIO conn "THIS IS NOT VALID CYPHER"
            pure ()
          case rErr of
            Left _  -> pure ()
            Right _ -> expectationFailure "Expected transaction to fail"
          cnt <- withConnection pool $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN count(n) AS c")
          asInt (V.head $ V.head cnt) `shouldBe` Just 1

    it "bookmarks update on each writeTransaction and chain across sessions" $ liftIO $ clean "TestSessionBM" $ \lbl -> do
      cfg <- getConf
      bracket (createPool cfg defaultPoolConfig) destroyPool $ \pool -> do
        session1 <- createSession pool defaultSessionConfig
        getLastBookmarks session1 >>= (`shouldBe` [])
        writeTransaction session1 $ \conn -> void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 1})")
        bms1 <- getLastBookmarks session1
        length bms1 `shouldBe` 1

        writeTransaction session1 $ \conn -> void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 2})")
        bms2 <- getLastBookmarks session1
        length bms2 `shouldBe` 1
        (bms1 /= bms2) `shouldBe` True

        session2 <- createSession pool (defaultSessionConfig { sessionBookmarks = bms2 })
        cnt <- readTransaction session2 $ \conn -> queryIO conn ("MATCH (n:" <> lbl <> ") RETURN count(n) AS c")
        asInt (V.head $ V.head cnt) `shouldBe` Just 2


routingSessionTests :: TopSpec
routingSessionTests = do
  let getRoutingConf = mkGetConfig (do cfg <- neo4j5Config; pure cfg { routing = Routing })

  describe "Routing sessions" $ do
    it "createRoutingSession writes, reads, and produces bookmarks" $ liftIO $ withCleanLabel neo4j5Config "TestRoutingSession" $ \lbl -> do
      cfg <- getRoutingConf
      bracket (createRoutingPool cfg defaultRoutingPoolConfig) destroyRoutingPool $ \rp -> do
        session <- createRoutingSession rp defaultSessionConfig
        getLastBookmarks session >>= (`shouldBe` [])
        writeTransaction session $ \conn -> void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 1})")
        bms <- getLastBookmarks session
        length bms `shouldBe` 1
        result <- readTransaction session $ \conn -> queryIO conn ("MATCH (n:" <> lbl <> ") RETURN n.value AS v")
        asInt (V.head $ V.head result) `shouldBe` Just 1


failoverTests :: TopSpec
failoverTests = do
  let getRoutingConf = mkGetConfig (do cfg <- neo4j5Config; pure cfg { routing = Routing })

  describe "Failover" $ do
    it "withRoutingConnection, withRoutingTransaction, and routing sessions recover after repeated cache invalidations" $ liftIO $ do
      cfg <- getRoutingConf
      bracket (createRoutingPool cfg defaultRoutingPoolConfig) destroyRoutingPool $ \rp -> do
        r1 <- withRoutingConnection rp ReadAccess $ \p -> queryIO p "RETURN 1 AS n"
        asInt (V.head $ V.head r1) `shouldBe` Just 1
        invalidateRoutingTable rp
        invalidateRoutingTable rp
        r2 <- withRoutingConnection rp ReadAccess $ \p -> queryIO p "RETURN 2 AS n"
        asInt (V.head $ V.head r2) `shouldBe` Just 2

        withCleanLabel neo4j5Config "TestFailoverTx" $ \lbl -> do
          invalidateRoutingTable rp
          withRoutingTransaction rp WriteAccess $ \conn -> void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 1})")
          r3 <- withRoutingConnection rp ReadAccess $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN n.value AS v")
          asInt (V.head $ V.head r3) `shouldBe` Just 1

        withCleanLabel neo4j5Config "TestFailoverSess" $ \lbl -> do
          session <- createRoutingSession rp defaultSessionConfig
          invalidateRoutingTable rp
          writeTransaction session $ \conn -> void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 1})")
          r4 <- readTransaction session $ \conn -> queryIO conn ("MATCH (n:" <> lbl <> ") RETURN n.value AS v")
          asInt (V.head $ V.head r4) `shouldBe` Just 1


routingEdgeCaseTests :: TopSpec
routingEdgeCaseTests = do
  let wp5 = mkWithConn neo4j5Config
      getRoutingConf5 = mkGetConfig (do cfg <- neo4j5Config; pure cfg { routing = Routing })

  describe "Routing edge cases" $ do
    it "getRoutingTable works without routing flag in HELLO and destroyRoutingPool is idempotent" $ liftIO $ do
      result <- wp5 $ \p -> getRoutingTable p Nothing
      (ttl result > 0) `shouldBe` True
      cfg <- getRoutingConf5
      bracket (createRoutingPool cfg defaultRoutingPoolConfig) destroyRoutingPool $ \rp ->
        destroyRoutingPool rp

    it "createRoutingPool to unreachable loopback port fails" $ liftIO $ withClosedPort $ \closedPort -> do
      cfg <- neo4j5Config
      let badCfg = cfg { host = "127.0.0.1", port = closedPort, scheme = None, timeout = 500 }
      case validateConfig badCfg of
        Val.Failure _ -> expectationFailure "Config should validate"
        Val.Success vc -> do
          result :: Either SomeException RoutingPool <- try $ createRoutingPool vc defaultRoutingPoolConfig
          case result of
            Left _   -> pure ()
            Right rp -> destroyRoutingPool rp >> expectationFailure "Expected failure"
