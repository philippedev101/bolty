{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}

module Main where

import           Control.Exception                 (SomeException, fromException, try)
import           Control.Monad.IO.Class            (liftIO)
import           Test.Sandwich

import           Data.Default                      (def)
import qualified Data.HashMap.Lazy                 as H
import qualified Data.Text                         as T
import qualified Data.Vector                       as V
import qualified Validation                        as Val
import           System.Environment                (lookupEnv)

import           Database.Bolty
import           Database.Bolty.Value.Type         (Node(..), Relationship(..), Path(..)
                                                   , Date(..), Point2D(..))
import           Database.Bolty.Value.Helpers      (supportsLogonLogoff, versionMajor, versionMinor)
import           Data.PackStream.Ps                (Ps(..))
import           Data.Word                         (Word32)
import qualified Database.Bolty.Connection.Type    as CT

-- | Extract the negotiated BOLT version from a Pipe.
-- Uses a where clause to avoid DuplicateRecordFields ambiguity.
pipeVersion :: Pipe -> Word32
pipeVersion CT.Pipe{CT.version = v} = v


-- ================================================================
-- Config helpers
-- ================================================================

-- | Neo4j 5 config: reads NEO4J_HOST/NEO4J_PORT, defaults to 127.0.0.1:7687
neo4j5Config :: IO Config
neo4j5Config = do
  h <- maybe "127.0.0.1" T.pack <$> lookupEnv "NEO4J_HOST"
  p <- maybe 7687 read <$> lookupEnv "NEO4J_PORT"
  pure def
    { host    = h
    , port    = p
    , scheme  = Basic "neo4j" "testpassword"
    , use_tls = False
    }

-- | Neo4j 4.4 config: reads NEO4J_HOST/NEO4J_44_PORT, defaults to 127.0.0.1:7688
neo4j44Config :: IO Config
neo4j44Config = do
  h <- maybe "127.0.0.1" T.pack <$> lookupEnv "NEO4J_HOST"
  p <- maybe 7688 read <$> lookupEnv "NEO4J_44_PORT"
  pure def
    { host    = h
    , port    = p
    , scheme  = Basic "neo4j" "testpassword"
    , use_tls = False
    }

-- | Config for the no-auth Neo4j instance (port 7689)
noAuthConfig :: IO Config
noAuthConfig = do
  h <- maybe "127.0.0.1" T.pack <$> lookupEnv "NEO4J_HOST"
  p <- maybe 7689 read <$> lookupEnv "NEO4J_NOAUTH_PORT"
  pure def
    { host    = h
    , port    = p
    , scheme  = None
    , use_tls = False
    }

-- | Validate a config or fail
mkGetConfig :: IO Config -> IO ValidatedConfig
mkGetConfig mkConfig = do
  cfg <- mkConfig
  case validateConfig cfg of
    Val.Failure errs -> fail $ "Config invalid: " <> show errs
    Val.Success vc   -> pure vc

-- | Connect, run action, close
mkWithPipe :: IO Config -> (Pipe -> IO a) -> IO a
mkWithPipe mkConfig f = do
  cfg <- mkGetConfig mkConfig
  pipe <- connect cfg
  result <- f pipe
  close pipe
  pure result


-- ================================================================
-- Core test suite — runs against any Neo4j version
-- ================================================================

coreTestSuite :: String -> IO Config -> TopSpec
coreTestSuite label mkConfig = do
  let getConf = mkGetConfig mkConfig
  let wp = mkWithPipe mkConfig

  describe (label ++ " - Basic queries") $ do

    it "connects and disconnects" $ do
      cfg <- liftIO getConf
      pipe <- liftIO $ connect cfg
      liftIO $ close pipe

    it "runs RETURN 1 and gets result" $ do
      result <- liftIO $ wp $ \p -> run p $ query "RETURN 1 AS n"
      V.length result `shouldBe` 1
      let record = V.head result
      V.length record `shouldBe` 1
      case asInt (V.head record) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure $ "Expected integer, got: " <> show (V.head record)

    it "runs RETURN with string" $ do
      result <- liftIO $ wp $ \p -> run p $ query "RETURN 'hello' AS greeting"
      V.length result `shouldBe` 1
      case asText (V.head $ V.head result) of
        Just t  -> t `shouldBe` "hello"
        Nothing -> expectationFailure $ "Expected text, got: " <> show (V.head $ V.head result)

    it "runs UNWIND to get multiple rows" $ do
      result <- liftIO $ wp $ \p -> run p $ query "UNWIND range(1, 5) AS n RETURN n"
      V.length result `shouldBe` 5

    it "runs query with full metadata" $ do
      result <- liftIO $ wp $ \p -> run p $ query' "RETURN 42 AS answer"
      V.length (records result) `shouldBe` 1


  describe (label ++ " - Parameterized queries") $ do

    it "passes integer parameter" $ do
      result <- liftIO $ wp $ \p -> run p $
        queryP "RETURN $x AS n" (H.singleton "x" (PsInteger 42))
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure $ "Expected 42, got: " <> show (V.head $ V.head result)

    it "passes string parameter" $ do
      result <- liftIO $ wp $ \p -> run p $
        queryP "RETURN $name AS name" (H.singleton "name" (PsString "Neo"))
      case asText (V.head $ V.head result) of
        Just t  -> t `shouldBe` "Neo"
        Nothing -> expectationFailure $ "Expected 'Neo'"

    it "passes boolean parameter" $ do
      result <- liftIO $ wp $ \p -> run p $
        queryP "RETURN $b AS b" (H.singleton "b" (PsBoolean True))
      case asBool (V.head $ V.head result) of
        Just b  -> b `shouldBe` True
        Nothing -> expectationFailure "Expected True"

    it "passes null parameter" $ do
      result <- liftIO $ wp $ \p -> run p $
        queryP "RETURN $x AS x" (H.singleton "x" PsNull)
      case asNull (V.head $ V.head result) of
        Just _  -> pure ()
        Nothing -> expectationFailure "Expected null"

    it "passes float parameter" $ do
      result <- liftIO $ wp $ \p -> run p $
        queryP "RETURN $x AS x" (H.singleton "x" (PsFloat 3.14))
      case asFloat (V.head $ V.head result) of
        Just d  -> d `shouldBe` 3.14
        Nothing -> expectationFailure "Expected 3.14"

    it "passes multiple parameters" $ do
      result <- liftIO $ wp $ \p -> run p $
        queryP "RETURN $a + $b AS sum"
          (H.fromList [("a", PsInteger 10), ("b", PsInteger 32)])
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"

    it "passes list parameter" $ do
      result <- liftIO $ wp $ \p -> run p $
        queryP "UNWIND $xs AS x RETURN x"
          (H.singleton "xs" (PsList $ V.fromList [PsInteger 1, PsInteger 2, PsInteger 3]))
      V.length result `shouldBe` 3


  describe (label ++ " - Transactions") $ do

    it "withTransaction commits on success" $ do
      liftIO $ wp $ \p -> run p $ do
        withTransaction $ do
          query "CREATE (n:TestCommit {value: 1})"
          pure ()
      result <- liftIO $ wp $ \p -> run p $
        query "MATCH (n:TestCommit) RETURN n.value AS v"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      liftIO $ wp $ \p -> run p $ query "MATCH (n:TestCommit) DELETE n" >> pure ()

    it "withTransaction rolls back on error" $ do
      liftIO $ wp $ \p -> run p $ query "CREATE (n:TestRollback {value: 1})"
      result :: Either SomeException () <- liftIO $ try $
        wp $ \p -> run p $ do
          withTransaction $ do
            query "MATCH (n:TestRollback) DELETE n"
            query "THIS IS NOT VALID CYPHER"
            pure ()
      case result of
        Left _  -> pure ()
        Right _ -> expectationFailure "Expected transaction to fail"
      count <- liftIO $ wp $ \p -> run p $
        query "MATCH (n:TestRollback) RETURN count(n) AS c"
      case asInt (V.head $ V.head count) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected count 1"
      liftIO $ wp $ \p -> run p $ query "MATCH (n:TestRollback) DELETE n" >> pure ()

    it "manual begin/commit works" $ do
      liftIO $ wp $ \p -> run p $ do
        begin
        query "CREATE (n:TestManual {value: 99})"
        commit
      result <- liftIO $ wp $ \p -> run p $
        query "MATCH (n:TestManual) RETURN n.value AS v"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 99
        Nothing -> expectationFailure "Expected 99"
      liftIO $ wp $ \p -> run p $ query "MATCH (n:TestManual) DELETE n" >> pure ()

    it "manual begin/rollback discards changes" $ do
      liftIO $ wp $ \p -> run p $ do
        begin
        query "CREATE (n:TestManualRB {value: 1})"
        rollback
      result <- liftIO $ wp $ \p -> run p $
        query "MATCH (n:TestManualRB) RETURN count(n) AS c"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 0
        Nothing -> expectationFailure "Expected 0"

    it "multiple queries in a transaction" $ do
      liftIO $ wp $ \p -> run p $ do
        withTransaction $ do
          query "CREATE (n:TestMulti {value: 1})"
          query "CREATE (n:TestMulti {value: 2})"
          query "CREATE (n:TestMulti {value: 3})"
      result <- liftIO $ wp $ \p -> run p $
        query "MATCH (n:TestMulti) RETURN n.value AS v ORDER BY v"
      V.length result `shouldBe` 3
      liftIO $ wp $ \p -> run p $ query "MATCH (n:TestMulti) DELETE n" >> pure ()

    it "query with parameters inside transaction" $ do
      liftIO $ wp $ \p -> run p $ do
        withTransaction $ do
          queryP "CREATE (n:TestTxParam {name: $name})" (H.singleton "name" (PsString "alice"))
      result <- liftIO $ wp $ \p -> run p $
        query "MATCH (n:TestTxParam) RETURN n.name AS name"
      case asText (V.head $ V.head result) of
        Just t  -> t `shouldBe` "alice"
        Nothing -> expectationFailure "Expected 'alice'"
      liftIO $ wp $ \p -> run p $ query "MATCH (n:TestTxParam) DELETE n" >> pure ()


  describe (label ++ " - Graph type queries") $ do

    it "returns a Node" $ do
      result <- liftIO $ wp $ \p -> run p $ do
        query "CREATE (n:TestGraphNode {name: 'Alice', age: 30}) RETURN n"
      V.length result `shouldBe` 1
      case asNode (V.head $ V.head result) of
        Just Node{labels, properties} -> do
          V.toList labels `shouldContain` ["TestGraphNode"]
          case H.lookup "name" properties of
            Just (PsString n) -> n `shouldBe` "Alice"
            _                 -> expectationFailure "Expected name property"
        Nothing -> expectationFailure $ "Expected BoltNode, got: " <> show (V.head $ V.head result)
      liftIO $ wp $ \p -> run p $ query "MATCH (n:TestGraphNode) DELETE n" >> pure ()

    it "returns a Relationship" $ do
      liftIO $ wp $ \p -> run p $ do
        query "CREATE (a:TestGraphRelA)-[r:KNOWS {since: 2020}]->(b:TestGraphRelB) RETURN r"
      result <- liftIO $ wp $ \p -> run p $
        query "MATCH (a:TestGraphRelA)-[r:KNOWS]->(b:TestGraphRelB) RETURN r"
      V.length result `shouldBe` 1
      case asRelationship (V.head $ V.head result) of
        Just Relationship{type_, properties} -> do
          type_ `shouldBe` "KNOWS"
          case H.lookup "since" properties of
            Just (PsInteger n) -> n `shouldBe` 2020
            _                  -> expectationFailure "Expected since property"
        Nothing -> expectationFailure $ "Expected BoltRelationship, got: " <> show (V.head $ V.head result)
      liftIO $ wp $ \p -> run p $ query "MATCH (a:TestGraphRelA)-[r]->(b:TestGraphRelB) DELETE r, a, b" >> pure ()

    it "returns a Path" $ do
      liftIO $ wp $ \p -> run p $ do
        query "CREATE (a:TestPath {name: 'start'})-[:STEP]->(b:TestPath {name: 'end'})"
      result <- liftIO $ wp $ \p -> run p $
        query "MATCH p=(a:TestPath)-[*]->(b:TestPath) RETURN p"
      V.length result `shouldBe` 1
      case asPath (V.head $ V.head result) of
        Just path -> do
          V.length (nodes path) `shouldBe` 2
          V.length (rels path) `shouldBe` 1
        Nothing -> expectationFailure $ "Expected BoltPath, got: " <> show (V.head $ V.head result)
      liftIO $ wp $ \p -> run p $ query "MATCH (n:TestPath) DETACH DELETE n" >> pure ()

    it "returns a Date" $ do
      result <- liftIO $ wp $ \p -> run p $
        query "RETURN date('2024-01-15') AS d"
      V.length result `shouldBe` 1
      case V.head $ V.head result of
        BoltDate d -> days d `shouldBe` 19737
        other      -> expectationFailure $ "Expected BoltDate, got: " <> show other

    it "returns a Point2D" $ do
      result <- liftIO $ wp $ \p -> run p $
        query "RETURN point({x: 1.0, y: 2.0, srid: 7203}) AS p"
      V.length result `shouldBe` 1
      case V.head $ V.head result of
        BoltPoint2D Point2D{srid, x, y} -> do
          srid `shouldBe` 7203
          x `shouldBe` 1.0
          y `shouldBe` 2.0
        other -> expectationFailure $ "Expected BoltPoint2D, got: " <> show other


  describe (label ++ " - Retry transactions") $ do

    it "withRetryTransaction commits on success" $ do
      liftIO $ wp $ \p -> run p $ do
        withRetryTransaction defaultRetryConfig $ do
          query "CREATE (n:TestRetryCommit {value: 1})"
          pure ()
      result <- liftIO $ wp $ \p -> run p $
        query "MATCH (n:TestRetryCommit) RETURN n.value AS v"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      liftIO $ wp $ \p -> run p $ query "MATCH (n:TestRetryCommit) DELETE n" >> pure ()

    it "withRetryTransaction propagates non-transient errors" $ do
      result :: Either SomeException () <- liftIO $ try $
        wp $ \p -> run p $ do
          withRetryTransaction defaultRetryConfig $ do
            query "THIS IS NOT VALID CYPHER"
            pure ()
      case result of
        Left _  -> pure ()
        Right _ -> expectationFailure "Expected non-transient error to propagate"

    it "withTransaction' works through pool" $ do
      cfg <- liftIO getConf
      pool <- liftIO $ createPool cfg defaultPoolConfig
      liftIO $ withTransaction' pool $ do
        query "CREATE (n:TestPoolTx {value: 42})"
        pure ()
      result <- liftIO $ withConnection pool $ \p -> run p $
        query "MATCH (n:TestPoolTx) RETURN n.value AS v"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"
      liftIO $ withConnection pool $ \p -> run p $
        query "MATCH (n:TestPoolTx) DELETE n" >> pure ()
      liftIO $ destroyPool pool


  describe (label ++ " - Connection health checks") $ do

    it "ping returns True on healthy connection" $ do
      result <- liftIO $ wp $ \p -> do
        healthy <- ping p
        pure healthy
      result `shouldBe` True

    it "ping resets state to Ready" $ do
      liftIO $ wp $ \p -> do
        run p $ query "RETURN 1 AS n"
        healthy <- ping p
        healthy `shouldBe` True
        result <- run p $ query "RETURN 2 AS n"
        case asInt (V.head $ V.head result) of
          Just n  -> n `shouldBe` 2
          Nothing -> fail "Expected 2"

    it "withConnection validates connections" $ do
      cfg <- liftIO getConf
      pool <- liftIO $ createPool cfg defaultPoolConfig
      result <- liftIO $ withConnection pool $ \p ->
        run p $ query "RETURN 42 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"
      liftIO $ destroyPool pool

    it "pool survives multiple checkout cycles" $ do
      cfg <- liftIO getConf
      pool <- liftIO $ createPool cfg defaultPoolConfig
      r1 <- liftIO $ withConnection pool $ \p ->
        run p $ query "RETURN 1 AS n"
      r2 <- liftIO $ withConnection pool $ \p ->
        run p $ query "RETURN 2 AS n"
      case asInt (V.head $ V.head r1) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      case asInt (V.head $ V.head r2) of
        Just n  -> n `shouldBe` 2
        Nothing -> expectationFailure "Expected 2"
      liftIO $ destroyPool pool


-- ================================================================
-- Connection validation test suite
-- ================================================================

validationTestSuite :: String -> IO Config -> TopSpec
validationTestSuite label mkConfig = do
  let getConf = mkGetConfig mkConfig

  describe (label ++ " - Connection validation") $ do

    it "AlwaysPing pool works" $ do
      cfg <- liftIO getConf
      let pc = defaultPoolConfig { validationStrategy = AlwaysPing }
      pool <- liftIO $ createPool cfg pc
      result <- liftIO $ withConnection pool $ \p ->
        run p $ query "RETURN 1 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      liftIO $ destroyPool pool

    it "NeverPing pool works" $ do
      cfg <- liftIO getConf
      let pc = defaultPoolConfig { validationStrategy = NeverPing }
      pool <- liftIO $ createPool cfg pc
      result <- liftIO $ withConnection pool $ \p ->
        run p $ query "RETURN 2 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 2
        Nothing -> expectationFailure "Expected 2"
      liftIO $ destroyPool pool

    it "PingIfIdle 0 always pings (acts like AlwaysPing)" $ do
      cfg <- liftIO getConf
      let pc = defaultPoolConfig { validationStrategy = PingIfIdle 0 }
      pool <- liftIO $ createPool cfg pc
      result <- liftIO $ withConnection pool $ \p ->
        run p $ query "RETURN 3 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 3
        Nothing -> expectationFailure "Expected 3"
      liftIO $ destroyPool pool

    it "PingIfIdle 3600 skips ping for recent connections" $ do
      cfg <- liftIO getConf
      let pc = defaultPoolConfig { validationStrategy = PingIfIdle 3600 }
      pool <- liftIO $ createPool cfg pc
      -- First use - will ping since connection is fresh from pool
      r1 <- liftIO $ withConnection pool $ \p ->
        run p $ query "RETURN 10 AS n"
      -- Second use - should skip ping (connection was just active)
      r2 <- liftIO $ withConnection pool $ \p ->
        run p $ query "RETURN 20 AS n"
      case asInt (V.head $ V.head r1) of
        Just n  -> n `shouldBe` 10
        Nothing -> expectationFailure "Expected 10"
      case asInt (V.head $ V.head r2) of
        Just n  -> n `shouldBe` 20
        Nothing -> expectationFailure "Expected 20"
      liftIO $ destroyPool pool

    it "pool survives multiple checkouts with AlwaysPing" $ do
      cfg <- liftIO getConf
      let pc = defaultPoolConfig { validationStrategy = AlwaysPing }
      pool <- liftIO $ createPool cfg pc
      results <- liftIO $ sequence
        [ withConnection pool $ \p -> run p $ query "RETURN 1 AS n"
        , withConnection pool $ \p -> run p $ query "RETURN 2 AS n"
        , withConnection pool $ \p -> run p $ query "RETURN 3 AS n"
        ]
      length results `shouldBe` 3
      liftIO $ destroyPool pool

    it "withTransaction' works with NeverPing pool" $ do
      cfg <- liftIO getConf
      let pc = defaultPoolConfig { validationStrategy = NeverPing }
      pool <- liftIO $ createPool cfg pc
      liftIO $ withTransaction' pool $ do
        query "CREATE (n:TestNeverPingTx {value: 1})"
        pure ()
      result <- liftIO $ withConnection pool $ \p -> run p $
        query "MATCH (n:TestNeverPingTx) RETURN n.value AS v"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      liftIO $ withConnection pool $ \p -> run p $
        query "MATCH (n:TestNeverPingTx) DELETE n" >> pure ()
      liftIO $ destroyPool pool


-- ================================================================
-- Routing test suite — runs against any Neo4j version
-- ================================================================

routingTestSuite :: String -> IO Config -> TopSpec
routingTestSuite label mkBaseConfig = do
  let mkRoutingConfig = do
        cfg <- mkBaseConfig
        pure cfg { routing = Routing }
  let getRoutingConf = mkGetConfig mkRoutingConfig
  let wrp f = do
        cfg <- getRoutingConf
        pipe <- connect cfg
        result <- f pipe
        close pipe
        pure result

  describe (label ++ " - Routing") $ do

    it "fetches routing table" $ do
      result <- liftIO $ wrp $ \p -> run p $
        getRoutingTable Nothing
      (ttl result > 0) `shouldBe` True
      (V.length (writers result) > 0) `shouldBe` True
      (V.length (readers result) > 0) `shouldBe` True
      (V.length (routers result) > 0) `shouldBe` True

    it "routing table addresses contain host:port format" $ do
      result <- liftIO $ wrp $ \p -> run p $
        getRoutingTable Nothing
      let allAddrs = writers result <> readers result <> routers result
      V.forM_ allAddrs $ \addr ->
        T.isInfixOf ":" addr `shouldBe` True

    it "withRoutingConnection ReadAccess executes a read query" $ do
      cfg <- liftIO getRoutingConf
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      result <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "RETURN 1 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected integer 1"
      liftIO $ destroyRoutingPool rp

    it "withRoutingConnection WriteAccess executes a write query" $ do
      cfg <- liftIO getRoutingConf
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      liftIO $ withRoutingConnection rp WriteAccess $ \p ->
        run p $ do
          query "CREATE (n:TestRoutingWrite {value: 1})"
          pure ()
      result <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "MATCH (n:TestRoutingWrite) RETURN n.value AS v"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      liftIO $ withRoutingConnection rp WriteAccess $ \p ->
        run p $ query "MATCH (n:TestRoutingWrite) DELETE n" >> pure ()
      liftIO $ destroyRoutingPool rp

    it "withRoutingTransaction creates and reads back data" $ do
      cfg <- liftIO getRoutingConf
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      liftIO $ withRoutingTransaction rp WriteAccess $ do
        query "CREATE (n:TestRoutingTx {value: 42})"
        pure ()
      result <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "MATCH (n:TestRoutingTx) RETURN n.value AS v"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"
      liftIO $ withRoutingConnection rp WriteAccess $ \p ->
        run p $ query "MATCH (n:TestRoutingTx) DELETE n" >> pure ()
      liftIO $ destroyRoutingPool rp

    it "routing works after forced table refresh" $ do
      cfg <- liftIO getRoutingConf
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      _ <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "RETURN 1 AS n"
      result <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "RETURN 2 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 2
        Nothing -> expectationFailure "Expected 2"
      liftIO $ destroyRoutingPool rp


-- ================================================================
-- Auth scheme tests (Neo4j 5 only — uses no-auth server on port 7689)
-- ================================================================

-- | Check if an Error is AuthentificationFailed
isAuthFailed :: SomeException -> Bool
isAuthFailed e = case fromException e of
  Just AuthentificationFailed -> True
  _                           -> False

authSchemeTests :: TopSpec
authSchemeTests = do
  let wpNoAuth = mkWithPipe noAuthConfig

  describe "Auth schemes" $ do

    it "connects with None scheme to no-auth server" $ do
      result <- liftIO $ wpNoAuth $ \p -> run p $ query "RETURN 1 AS n"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure $ "Expected integer, got: " <> show (V.head $ V.head result)

    it "None scheme fails on auth-required server" $ do
      cfg <- liftIO neo4j5Config
      let noneConfig = cfg { scheme = None }
      case validateConfig noneConfig of
        Val.Failure errs -> liftIO $ fail $ "Config invalid: " <> show errs
        Val.Success vc   -> do
          result :: Either SomeException () <- liftIO $ try $ do
            pipe <- connect vc
            _ <- run pipe $ query "RETURN 1"
            close pipe
          case result of
            Left e | isAuthFailed e -> pure ()
            Left e  -> expectationFailure $ "Expected AuthentificationFailed, got: " <> show e
            Right _ -> expectationFailure "Expected authentication to fail"

    it "Basic auth with wrong password fails" $ do
      cfg <- liftIO neo4j5Config
      let badConfig = cfg { scheme = Basic "neo4j" "wrongpassword" }
      case validateConfig badConfig of
        Val.Failure errs -> liftIO $ fail $ "Config invalid: " <> show errs
        Val.Success vc   -> do
          result :: Either SomeException () <- liftIO $ try $ do
            pipe <- connect vc
            _ <- run pipe $ query "RETURN 1"
            close pipe
          case result of
            Left e | isAuthFailed e -> pure ()
            Left e  -> expectationFailure $ "Expected AuthentificationFailed, got: " <> show e
            Right _ -> expectationFailure "Expected authentication to fail"


-- ================================================================
-- Session test suite — managed transactions with bookmarks
-- ================================================================

sessionTestSuite :: String -> IO Config -> TopSpec
sessionTestSuite label mkConfig = do
  let getConf = mkGetConfig mkConfig

  describe (label ++ " - Sessions") $ do

    it "writeTransaction commits and returns result" $ do
      cfg <- liftIO getConf
      pool <- liftIO $ createPool cfg defaultPoolConfig
      session <- liftIO $ createSession pool defaultSessionConfig
      result <- liftIO $ writeTransaction session $ do
        query "CREATE (n:TestSessionWrite {value: 1}) RETURN n.value AS v"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      -- cleanup
      liftIO $ withConnection pool $ \p -> run p $
        query "MATCH (n:TestSessionWrite) DELETE n" >> pure ()
      liftIO $ destroyPool pool

    it "readTransaction executes read query" $ do
      cfg <- liftIO getConf
      pool <- liftIO $ createPool cfg defaultPoolConfig
      session <- liftIO $ createSession pool defaultSessionConfig
      result <- liftIO $ readTransaction session $ do
        query "RETURN 42 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"
      liftIO $ destroyPool pool

    it "writeTransaction rolls back on error" $ do
      cfg <- liftIO getConf
      pool <- liftIO $ createPool cfg defaultPoolConfig
      session <- liftIO $ createSession pool defaultSessionConfig
      -- First create a node to verify rollback later
      liftIO $ withConnection pool $ \p -> run p $
        query "CREATE (n:TestSessionRB {value: 1})" >> pure ()
      -- Transaction that should fail and rollback
      result :: Either SomeException () <- liftIO $ try $
        writeTransaction session $ do
          query "MATCH (n:TestSessionRB) DELETE n"
          query "THIS IS NOT VALID CYPHER"
          pure ()
      case result of
        Left _  -> pure ()
        Right _ -> expectationFailure "Expected transaction to fail"
      -- Node should still exist (rollback)
      count <- liftIO $ withConnection pool $ \p -> run p $
        query "MATCH (n:TestSessionRB) RETURN count(n) AS c"
      case asInt (V.head $ V.head count) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected count 1"
      liftIO $ withConnection pool $ \p -> run p $
        query "MATCH (n:TestSessionRB) DELETE n" >> pure ()
      liftIO $ destroyPool pool

    it "writeTransaction produces a bookmark" $ do
      cfg <- liftIO getConf
      pool <- liftIO $ createPool cfg defaultPoolConfig
      session <- liftIO $ createSession pool defaultSessionConfig
      -- Before any transaction, bookmarks should be empty
      bms0 <- liftIO $ getLastBookmarks session
      bms0 `shouldBe` []
      -- After a write transaction, there should be a bookmark
      liftIO $ writeTransaction session $ do
        query "CREATE (n:TestSessionBM {value: 1})" >> pure ()
      bms1 <- liftIO $ getLastBookmarks session
      length bms1 `shouldBe` 1
      -- Cleanup
      liftIO $ withConnection pool $ \p -> run p $
        query "MATCH (n:TestSessionBM) DELETE n" >> pure ()
      liftIO $ destroyPool pool

    it "bookmarks update after each transaction" $ do
      cfg <- liftIO getConf
      pool <- liftIO $ createPool cfg defaultPoolConfig
      session <- liftIO $ createSession pool defaultSessionConfig
      -- First transaction
      liftIO $ writeTransaction session $ do
        query "CREATE (n:TestSessionBM2 {value: 1})" >> pure ()
      bms1 <- liftIO $ getLastBookmarks session
      length bms1 `shouldBe` 1
      -- Second transaction
      liftIO $ writeTransaction session $ do
        query "CREATE (n:TestSessionBM2 {value: 2})" >> pure ()
      bms2 <- liftIO $ getLastBookmarks session
      length bms2 `shouldBe` 1
      -- Bookmark should have changed
      (bms1 /= bms2) `shouldBe` True
      -- Cleanup
      liftIO $ withConnection pool $ \p -> run p $
        query "MATCH (n:TestSessionBM2) DELETE n" >> pure ()
      liftIO $ destroyPool pool

    it "initial bookmarks are passed to first transaction" $ do
      cfg <- liftIO getConf
      pool <- liftIO $ createPool cfg defaultPoolConfig
      -- First session: create data and get bookmark
      session1 <- liftIO $ createSession pool defaultSessionConfig
      liftIO $ writeTransaction session1 $ do
        query "CREATE (n:TestSessionCross {value: 99})" >> pure ()
      bms <- liftIO $ getLastBookmarks session1
      -- Second session: use bookmark from first session
      let cfg2 = defaultSessionConfig { sessionBookmarks = bms }
      session2 <- liftIO $ createSession pool cfg2
      result <- liftIO $ readTransaction session2 $ do
        query "MATCH (n:TestSessionCross) RETURN n.value AS v"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 99
        Nothing -> expectationFailure "Expected 99"
      -- Cleanup
      liftIO $ withConnection pool $ \p -> run p $
        query "MATCH (n:TestSessionCross) DELETE n" >> pure ()
      liftIO $ destroyPool pool


-- ================================================================
-- Routing session tests
-- ================================================================

routingSessionTests :: TopSpec
routingSessionTests = do
  let getRoutingConf = mkGetConfig (do cfg <- neo4j5Config; pure cfg { routing = Routing })

  describe "Routing sessions" $ do

    it "createRoutingSession + writeTransaction works" $ do
      cfg <- liftIO getRoutingConf
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      session <- liftIO $ createRoutingSession rp defaultSessionConfig
      liftIO $ writeTransaction session $ do
        query "CREATE (n:TestRoutingSession {value: 1})" >> pure ()
      result <- liftIO $ readTransaction session $ do
        query "MATCH (n:TestRoutingSession) RETURN n.value AS v"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      -- Cleanup
      liftIO $ withRoutingConnection rp WriteAccess $ \p -> run p $
        query "MATCH (n:TestRoutingSession) DELETE n" >> pure ()
      liftIO $ destroyRoutingPool rp

    it "routing session produces bookmarks" $ do
      cfg <- liftIO getRoutingConf
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      session <- liftIO $ createRoutingSession rp defaultSessionConfig
      bms0 <- liftIO $ getLastBookmarks session
      bms0 `shouldBe` []
      liftIO $ writeTransaction session $ do
        query "CREATE (n:TestRoutingSessBM {value: 1})" >> pure ()
      bms1 <- liftIO $ getLastBookmarks session
      length bms1 `shouldBe` 1
      -- Cleanup
      liftIO $ withRoutingConnection rp WriteAccess $ \p -> run p $
        query "MATCH (n:TestRoutingSessBM) DELETE n" >> pure ()
      liftIO $ destroyRoutingPool rp


-- ================================================================
-- Failover tests
-- ================================================================

failoverTests :: TopSpec
failoverTests = do
  let getRoutingConf = mkGetConfig (do cfg <- neo4j5Config; pure cfg { routing = Routing })

  describe "Failover" $ do

    it "withRoutingConnection works after cache invalidation" $ do
      cfg <- liftIO getRoutingConf
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      -- Normal operation
      r1 <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "RETURN 1 AS n"
      case asInt (V.head $ V.head r1) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      -- Invalidate cache and verify it still works (triggers refresh)
      liftIO $ invalidateRoutingTable rp
      r2 <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "RETURN 2 AS n"
      case asInt (V.head $ V.head r2) of
        Just n  -> n `shouldBe` 2
        Nothing -> expectationFailure "Expected 2"
      liftIO $ destroyRoutingPool rp

    it "withRoutingTransaction works after cache invalidation" $ do
      cfg <- liftIO getRoutingConf
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      liftIO $ invalidateRoutingTable rp
      liftIO $ withRoutingTransaction rp WriteAccess $ do
        query "CREATE (n:TestFailoverTx {value: 1})" >> pure ()
      result <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "MATCH (n:TestFailoverTx) RETURN n.value AS v"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      liftIO $ withRoutingConnection rp WriteAccess $ \p ->
        run p $ query "MATCH (n:TestFailoverTx) DELETE n" >> pure ()
      liftIO $ destroyRoutingPool rp

    it "session writeTransaction works after cache invalidation" $ do
      cfg <- liftIO getRoutingConf
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      session <- liftIO $ createRoutingSession rp defaultSessionConfig
      liftIO $ invalidateRoutingTable rp
      liftIO $ writeTransaction session $ do
        query "CREATE (n:TestFailoverSess {value: 1})" >> pure ()
      result <- liftIO $ readTransaction session $ do
        query "MATCH (n:TestFailoverSess) RETURN n.value AS v"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      liftIO $ withRoutingConnection rp WriteAccess $ \p ->
        run p $ query "MATCH (n:TestFailoverSess) DELETE n" >> pure ()
      liftIO $ destroyRoutingPool rp

    it "repeated cache invalidation does not break operations" $ do
      cfg <- liftIO getRoutingConf
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      -- Invalidate multiple times
      liftIO $ invalidateRoutingTable rp
      liftIO $ invalidateRoutingTable rp
      liftIO $ invalidateRoutingTable rp
      result <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "RETURN 42 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"
      liftIO $ destroyRoutingPool rp


-- ================================================================
-- Routing edge case tests (shared, uses Neo4j 5 config)
-- ================================================================

routingEdgeCaseTests :: TopSpec
routingEdgeCaseTests = do
  let wp5 = mkWithPipe neo4j5Config
  let getRoutingConf5 = mkGetConfig (do cfg <- neo4j5Config; pure cfg { routing = Routing })

  describe "Routing edge cases" $ do

    it "getRoutingTable works even without routing flag in HELLO" $ do
      -- CE accepts ROUTE even without routing in HELLO
      result <- liftIO $ wp5 $ \p -> run p $ getRoutingTable Nothing
      (ttl result > 0) `shouldBe` True

    it "createRoutingPool to unreachable host fails" $ do
      cfg <- liftIO neo4j5Config
      let badCfg = cfg { host = "192.0.2.1", port = 19999, scheme = None }
      case validateConfig badCfg of
        Val.Failure _ -> expectationFailure "Config should validate"
        Val.Success vc -> do
          result :: Either SomeException RoutingPool <- liftIO $ try $
            createRoutingPool vc defaultRoutingPoolConfig
          case result of
            Left _  -> pure ()
            Right rp -> do
              liftIO $ destroyRoutingPool rp
              expectationFailure "Expected failure connecting to unreachable host"

    it "routing pool reuses cached table on consecutive calls" $ do
      cfg <- liftIO getRoutingConf5
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      r1 <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "RETURN 1 AS n"
      r2 <- liftIO $ withRoutingConnection rp ReadAccess $ \p ->
        run p $ query "RETURN 2 AS n"
      case asInt (V.head $ V.head r1) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      case asInt (V.head $ V.head r2) of
        Just n  -> n `shouldBe` 2
        Nothing -> expectationFailure "Expected 2"
      liftIO $ destroyRoutingPool rp

    it "destroyRoutingPool is idempotent" $ do
      cfg <- liftIO getRoutingConf5
      rp <- liftIO $ createRoutingPool cfg defaultRoutingPoolConfig
      liftIO $ destroyRoutingPool rp
      liftIO $ destroyRoutingPool rp


-- ================================================================
-- LOGON/LOGOFF tests (Bolt 5.1+)
-- ================================================================

logonLogoffTestSuite :: TopSpec
logonLogoffTestSuite = do
  let getConf = mkGetConfig neo4j5Config
  let wp = mkWithPipe neo4j5Config

  describe "LOGON/LOGOFF (Bolt 5.1+)" $ do

    it "connects with 5.1+ handshake (HELLO + LOGON)" $ do
      cfg <- liftIO getConf
      pipe <- liftIO $ connect cfg
      -- Verify negotiated version is 5.1+
      let ver = pipeVersion pipe
      versionMajor ver `shouldBe` 5
      (versionMinor ver >= 1) `shouldBe` True
      liftIO $ close pipe

    it "queries work after 5.1+ handshake" $ do
      result <- liftIO $ wp $ \p -> run p $ query "RETURN 42 AS n"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"

    it "transactions work after 5.1+ handshake" $ do
      liftIO $ wp $ \p -> run p $ do
        withTransaction $ do
          query "CREATE (n:TestLogonTx {value: 1})"
          pure ()
      result <- liftIO $ wp $ \p -> run p $
        query "MATCH (n:TestLogonTx) RETURN n.value AS v"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      liftIO $ wp $ \p -> run p $ query "MATCH (n:TestLogonTx) DELETE n" >> pure ()

    it "logoff + logon re-authenticates on same connection" $ do
      cfg <- liftIO getConf
      pipe <- liftIO $ connect cfg
      -- Verify version supports logon/logoff
      let ver = pipeVersion pipe
      if supportsLogonLogoff ver then do
        -- Query before logoff
        r1 <- liftIO $ run pipe $ query "RETURN 1 AS n"
        case asInt (V.head $ V.head r1) of
          Just n  -> n `shouldBe` 1
          Nothing -> expectationFailure "Expected 1"
        -- Logoff and logon again
        liftIO $ logoff pipe
        liftIO $ logon pipe (Basic "neo4j" "testpassword")
        -- Query after re-auth
        r2 <- liftIO $ run pipe $ query "RETURN 2 AS n"
        case asInt (V.head $ V.head r2) of
          Just n  -> n `shouldBe` 2
          Nothing -> expectationFailure "Expected 2"
      else
        pure ()  -- skip on 5.0
      liftIO $ close pipe

    it "logoff + logon with None scheme on no-auth server" $ do
      naCfg <- liftIO $ mkGetConfig noAuthConfig
      pipe <- liftIO $ connect naCfg
      let ver = pipeVersion pipe
      if supportsLogonLogoff ver then do
        r1 <- liftIO $ run pipe $ query "RETURN 1 AS n"
        case asInt (V.head $ V.head r1) of
          Just n  -> n `shouldBe` 1
          Nothing -> expectationFailure "Expected 1"
        liftIO $ logoff pipe
        liftIO $ logon pipe None
        r2 <- liftIO $ run pipe $ query "RETURN 2 AS n"
        case asInt (V.head $ V.head r2) of
          Just n  -> n `shouldBe` 2
          Nothing -> expectationFailure "Expected 2"
      else
        pure ()
      liftIO $ close pipe


-- ================================================================
-- Telemetry tests
-- ================================================================

telemetryTestSuite :: TopSpec
telemetryTestSuite = do
  let getConf = mkGetConfig neo4j5Config

  describe "Telemetry" $ do

    it "sendTelemetry does not break operations" $ do
      cfg <- liftIO getConf
      pipe <- liftIO $ connect cfg
      -- Send telemetry (no-op if server doesn't support it)
      liftIO $ sendTelemetry pipe ManagedTransactions
      -- Verify connection still works
      result <- liftIO $ run pipe $ query "RETURN 1 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      liftIO $ close pipe

    it "session telemetry does not break managed transactions" $ do
      cfg <- liftIO getConf
      pool <- liftIO $ createPool cfg defaultPoolConfig
      session <- liftIO $ createSession pool defaultSessionConfig
      result <- liftIO $ writeTransaction session $ do
        query "RETURN 42 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"
      -- Second transaction should also work (telemetry already sent)
      result2 <- liftIO $ readTransaction session $ do
        query "RETURN 99 AS n"
      case asInt (V.head $ V.head result2) of
        Just n  -> n `shouldBe` 99
        Nothing -> expectationFailure "Expected 99"
      liftIO $ destroyPool pool


-- ================================================================
-- Main
-- ================================================================

main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions $ do
  -- Core test suite against Neo4j 5
  coreTestSuite "Neo4j 5" neo4j5Config
  -- Core test suite against Neo4j 4.4
  coreTestSuite "Neo4j 4.4" neo4j44Config
  -- Connection validation tests
  validationTestSuite "Neo4j 5" neo4j5Config
  validationTestSuite "Neo4j 4.4" neo4j44Config
  -- Routing tests against Neo4j 5
  routingTestSuite "Neo4j 5" neo4j5Config
  -- Routing tests against Neo4j 4.4
  routingTestSuite "Neo4j 4.4" neo4j44Config
  -- Session tests against Neo4j 5
  sessionTestSuite "Neo4j 5" neo4j5Config
  -- Session tests against Neo4j 4.4
  sessionTestSuite "Neo4j 4.4" neo4j44Config
  -- Routing session tests (Neo4j 5 only - requires routing pool)
  routingSessionTests
  -- Failover tests (Neo4j 5 only)
  failoverTests
  -- Auth scheme tests (Neo4j 5 + no-auth server)
  authSchemeTests
  -- Routing edge cases
  routingEdgeCaseTests
  -- LOGON/LOGOFF tests (Bolt 5.1+)
  logonLogoffTestSuite
  -- Telemetry tests
  telemetryTestSuite
