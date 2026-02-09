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
import           Data.PackStream.Ps                (Ps(..))


-- | Neo4j test config: reads NEO4J_HOST and NEO4J_PORT from environment,
-- defaults to 127.0.0.1:7687 with basic auth neo4j/testpassword, no TLS
testConfig :: IO Config
testConfig = do
  h <- maybe "127.0.0.1" T.pack <$> lookupEnv "NEO4J_HOST"
  p <- maybe 7687 read <$> lookupEnv "NEO4J_PORT"
  pure def
    { host    = h
    , port    = p
    , scheme  = Basic "neo4j" "testpassword"
    , use_tls = False
    }


-- | Helper to get a validated config or fail the test
getConfig :: IO ValidatedConfig
getConfig = do
  cfg <- testConfig
  case validateConfig cfg of
    Val.Failure errs -> fail $ "Config invalid: " <> show errs
    Val.Success vc   -> pure vc


-- | Helper: connect, run action, close
withPipe :: (Pipe -> IO a) -> IO a
withPipe f = do
  cfg <- getConfig
  pipe <- connect cfg
  result <- f pipe
  close pipe
  pure result


integrationTests :: TopSpec
integrationTests = do

  describe "Basic queries" $ do

    it "connects and disconnects" $ do
      cfg <- liftIO getConfig
      pipe <- liftIO $ connect cfg
      liftIO $ close pipe

    it "runs RETURN 1 and gets result" $ do
      result <- liftIO $ withPipe $ \p -> run p $ query "RETURN 1 AS n"
      V.length result `shouldBe` 1
      let record = V.head result
      V.length record `shouldBe` 1
      case asInt (V.head record) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure $ "Expected integer, got: " <> show (V.head record)

    it "runs RETURN with string" $ do
      result <- liftIO $ withPipe $ \p -> run p $ query "RETURN 'hello' AS greeting"
      V.length result `shouldBe` 1
      case asText (V.head $ V.head result) of
        Just t  -> t `shouldBe` "hello"
        Nothing -> expectationFailure $ "Expected text, got: " <> show (V.head $ V.head result)

    it "runs UNWIND to get multiple rows" $ do
      result <- liftIO $ withPipe $ \p -> run p $ query "UNWIND range(1, 5) AS n RETURN n"
      V.length result `shouldBe` 5

    it "runs query with full metadata" $ do
      result <- liftIO $ withPipe $ \p -> run p $ query' "RETURN 42 AS answer"
      V.length (records result) `shouldBe` 1


  describe "Parameterized queries" $ do

    it "passes integer parameter" $ do
      result <- liftIO $ withPipe $ \p -> run p $
        queryP "RETURN $x AS n" (H.singleton "x" (PsInteger 42))
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure $ "Expected 42, got: " <> show (V.head $ V.head result)

    it "passes string parameter" $ do
      result <- liftIO $ withPipe $ \p -> run p $
        queryP "RETURN $name AS name" (H.singleton "name" (PsString "Neo"))
      case asText (V.head $ V.head result) of
        Just t  -> t `shouldBe` "Neo"
        Nothing -> expectationFailure $ "Expected 'Neo'"

    it "passes boolean parameter" $ do
      result <- liftIO $ withPipe $ \p -> run p $
        queryP "RETURN $b AS b" (H.singleton "b" (PsBoolean True))
      case asBool (V.head $ V.head result) of
        Just b  -> b `shouldBe` True
        Nothing -> expectationFailure "Expected True"

    it "passes null parameter" $ do
      result <- liftIO $ withPipe $ \p -> run p $
        queryP "RETURN $x AS x" (H.singleton "x" PsNull)
      case asNull (V.head $ V.head result) of
        Just _  -> pure ()
        Nothing -> expectationFailure "Expected null"

    it "passes float parameter" $ do
      result <- liftIO $ withPipe $ \p -> run p $
        queryP "RETURN $x AS x" (H.singleton "x" (PsFloat 3.14))
      case asFloat (V.head $ V.head result) of
        Just d  -> d `shouldBe` 3.14
        Nothing -> expectationFailure "Expected 3.14"

    it "passes multiple parameters" $ do
      result <- liftIO $ withPipe $ \p -> run p $
        queryP "RETURN $a + $b AS sum"
          (H.fromList [("a", PsInteger 10), ("b", PsInteger 32)])
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"

    it "passes list parameter" $ do
      result <- liftIO $ withPipe $ \p -> run p $
        queryP "UNWIND $xs AS x RETURN x"
          (H.singleton "xs" (PsList $ V.fromList [PsInteger 1, PsInteger 2, PsInteger 3]))
      V.length result `shouldBe` 3


  describe "Transactions" $ do

    it "withTransaction commits on success" $ do
      liftIO $ withPipe $ \p -> run p $ do
        withTransaction $ do
          query "CREATE (n:TestCommit {value: 1})"
          pure ()
      -- Verify the node was committed
      result <- liftIO $ withPipe $ \p -> run p $
        query "MATCH (n:TestCommit) RETURN n.value AS v"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      -- Cleanup
      liftIO $ withPipe $ \p -> run p $ query "MATCH (n:TestCommit) DELETE n" >> pure ()

    it "withTransaction rolls back on error" $ do
      -- Create a node first
      liftIO $ withPipe $ \p -> run p $ query "CREATE (n:TestRollback {value: 1})"
      -- Try a transaction that will fail (intentional error query)
      result :: Either SomeException () <- liftIO $ try $
        withPipe $ \p -> run p $ do
          withTransaction $ do
            query "MATCH (n:TestRollback) DELETE n"
            -- Force an error with invalid Cypher
            query "THIS IS NOT VALID CYPHER"
            pure ()
      case result of
        Left _  -> pure ()  -- expected failure
        Right _ -> expectationFailure "Expected transaction to fail"
      -- Verify the node still exists (transaction was rolled back)
      count <- liftIO $ withPipe $ \p -> run p $
        query "MATCH (n:TestRollback) RETURN count(n) AS c"
      case asInt (V.head $ V.head count) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected count 1"
      -- Cleanup
      liftIO $ withPipe $ \p -> run p $ query "MATCH (n:TestRollback) DELETE n" >> pure ()

    it "manual begin/commit works" $ do
      liftIO $ withPipe $ \p -> run p $ do
        begin
        query "CREATE (n:TestManual {value: 99})"
        commit
      result <- liftIO $ withPipe $ \p -> run p $
        query "MATCH (n:TestManual) RETURN n.value AS v"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 99
        Nothing -> expectationFailure "Expected 99"
      liftIO $ withPipe $ \p -> run p $ query "MATCH (n:TestManual) DELETE n" >> pure ()

    it "manual begin/rollback discards changes" $ do
      liftIO $ withPipe $ \p -> run p $ do
        begin
        query "CREATE (n:TestManualRB {value: 1})"
        rollback
      result <- liftIO $ withPipe $ \p -> run p $
        query "MATCH (n:TestManualRB) RETURN count(n) AS c"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 0
        Nothing -> expectationFailure "Expected 0"

    it "multiple queries in a transaction" $ do
      liftIO $ withPipe $ \p -> run p $ do
        withTransaction $ do
          query "CREATE (n:TestMulti {value: 1})"
          query "CREATE (n:TestMulti {value: 2})"
          query "CREATE (n:TestMulti {value: 3})"
      result <- liftIO $ withPipe $ \p -> run p $
        query "MATCH (n:TestMulti) RETURN n.value AS v ORDER BY v"
      V.length result `shouldBe` 3
      liftIO $ withPipe $ \p -> run p $ query "MATCH (n:TestMulti) DELETE n" >> pure ()

    it "query with parameters inside transaction" $ do
      liftIO $ withPipe $ \p -> run p $ do
        withTransaction $ do
          queryP "CREATE (n:TestTxParam {name: $name})" (H.singleton "name" (PsString "alice"))
      result <- liftIO $ withPipe $ \p -> run p $
        query "MATCH (n:TestTxParam) RETURN n.name AS name"
      case asText (V.head $ V.head result) of
        Just t  -> t `shouldBe` "alice"
        Nothing -> expectationFailure "Expected 'alice'"
      liftIO $ withPipe $ \p -> run p $ query "MATCH (n:TestTxParam) DELETE n" >> pure ()


graphTypeTests :: TopSpec
graphTypeTests = do

  describe "Graph type queries" $ do

    it "returns a Node" $ do
      result <- liftIO $ withPipe $ \p -> run p $ do
        query "CREATE (n:TestGraphNode {name: 'Alice', age: 30}) RETURN n"
      V.length result `shouldBe` 1
      case asNode (V.head $ V.head result) of
        Just Node{labels, properties, element_id} -> do
          V.toList labels `shouldContain` ["TestGraphNode"]
          case H.lookup "name" properties of
            Just (PsString n) -> n `shouldBe` "Alice"
            _                 -> expectationFailure "Expected name property"
          element_id `shouldNotBe` ""
        Nothing -> expectationFailure $ "Expected BoltNode, got: " <> show (V.head $ V.head result)
      -- Cleanup
      liftIO $ withPipe $ \p -> run p $ query "MATCH (n:TestGraphNode) DELETE n" >> pure ()

    it "returns a Relationship" $ do
      liftIO $ withPipe $ \p -> run p $ do
        query "CREATE (a:TestGraphRelA)-[r:KNOWS {since: 2020}]->(b:TestGraphRelB) RETURN r"
      result <- liftIO $ withPipe $ \p -> run p $
        query "MATCH (a:TestGraphRelA)-[r:KNOWS]->(b:TestGraphRelB) RETURN r"
      V.length result `shouldBe` 1
      case asRelationship (V.head $ V.head result) of
        Just Relationship{type_, properties} -> do
          type_ `shouldBe` "KNOWS"
          case H.lookup "since" properties of
            Just (PsInteger n) -> n `shouldBe` 2020
            _                  -> expectationFailure "Expected since property"
        Nothing -> expectationFailure $ "Expected BoltRelationship, got: " <> show (V.head $ V.head result)
      -- Cleanup
      liftIO $ withPipe $ \p -> run p $ query "MATCH (a:TestGraphRelA)-[r]->(b:TestGraphRelB) DELETE r, a, b" >> pure ()

    it "returns a Path" $ do
      liftIO $ withPipe $ \p -> run p $ do
        query "CREATE (a:TestPath {name: 'start'})-[:STEP]->(b:TestPath {name: 'end'})"
      result <- liftIO $ withPipe $ \p -> run p $
        query "MATCH p=(a:TestPath)-[*]->(b:TestPath) RETURN p"
      V.length result `shouldBe` 1
      case asPath (V.head $ V.head result) of
        Just path -> do
          V.length (nodes path) `shouldBe` 2
          V.length (rels path) `shouldBe` 1
        Nothing -> expectationFailure $ "Expected BoltPath, got: " <> show (V.head $ V.head result)
      -- Cleanup
      liftIO $ withPipe $ \p -> run p $ query "MATCH (n:TestPath) DETACH DELETE n" >> pure ()

    it "returns a Date" $ do
      result <- liftIO $ withPipe $ \p -> run p $
        query "RETURN date('2024-01-15') AS d"
      V.length result `shouldBe` 1
      case V.head $ V.head result of
        BoltDate d -> days d `shouldBe` 19737
        other      -> expectationFailure $ "Expected BoltDate, got: " <> show other

    it "returns a Point2D" $ do
      result <- liftIO $ withPipe $ \p -> run p $
        query "RETURN point({x: 1.0, y: 2.0, srid: 7203}) AS p"
      V.length result `shouldBe` 1
      case V.head $ V.head result of
        BoltPoint2D Point2D{srid, x, y} -> do
          srid `shouldBe` 7203
          x `shouldBe` 1.0
          y `shouldBe` 2.0
        other -> expectationFailure $ "Expected BoltPoint2D, got: " <> show other


retryTransactionTests :: TopSpec
retryTransactionTests = do

  describe "Retry transactions" $ do

    it "withRetryTransaction commits on success" $ do
      liftIO $ withPipe $ \p -> run p $ do
        withRetryTransaction defaultRetryConfig $ do
          query "CREATE (n:TestRetryCommit {value: 1})"
          pure ()
      result <- liftIO $ withPipe $ \p -> run p $
        query "MATCH (n:TestRetryCommit) RETURN n.value AS v"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure "Expected 1"
      liftIO $ withPipe $ \p -> run p $ query "MATCH (n:TestRetryCommit) DELETE n" >> pure ()

    it "withRetryTransaction propagates non-transient errors" $ do
      result :: Either SomeException () <- liftIO $ try $
        withPipe $ \p -> run p $ do
          withRetryTransaction defaultRetryConfig $ do
            query "THIS IS NOT VALID CYPHER"
            pure ()
      case result of
        Left _  -> pure ()
        Right _ -> expectationFailure "Expected non-transient error to propagate"

    it "withTransaction' works through pool" $ do
      cfg <- liftIO getConfig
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


healthCheckTests :: TopSpec
healthCheckTests = do

  describe "Connection health checks" $ do

    it "ping returns True on healthy connection" $ do
      result <- liftIO $ withPipe $ \p -> do
        healthy <- ping p
        pure healthy
      result `shouldBe` True

    it "ping resets state to Ready" $ do
      liftIO $ withPipe $ \p -> do
        -- Run a query to move state to Streaming/Ready
        run p $ query "RETURN 1 AS n"
        -- Ping should reset to Ready
        healthy <- ping p
        healthy `shouldBe` True
        -- Should be able to run another query after ping
        result <- run p $ query "RETURN 2 AS n"
        case asInt (V.head $ V.head result) of
          Just n  -> n `shouldBe` 2
          Nothing -> fail "Expected 2"

    it "withConnection validates connections" $ do
      cfg <- liftIO getConfig
      pool <- liftIO $ createPool cfg defaultPoolConfig
      result <- liftIO $ withConnection pool $ \p ->
        run p $ query "RETURN 42 AS n"
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 42
        Nothing -> expectationFailure "Expected 42"
      liftIO $ destroyPool pool

    it "pool survives multiple checkout cycles" $ do
      cfg <- liftIO getConfig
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


-- | Config for the no-auth Neo4j instance (NEO4J_NOAUTH_PORT, default 7689)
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


getNoAuthConfig :: IO ValidatedConfig
getNoAuthConfig = do
  cfg <- noAuthConfig
  case validateConfig cfg of
    Val.Failure errs -> fail $ "Config invalid: " <> show errs
    Val.Success vc   -> pure vc


withNoAuthPipe :: (Pipe -> IO a) -> IO a
withNoAuthPipe f = do
  cfg <- getNoAuthConfig
  pipe <- connect cfg
  result <- f pipe
  close pipe
  pure result


-- | Check if an Error is AuthentificationFailed
isAuthFailed :: SomeException -> Bool
isAuthFailed e = case fromException e of
  Just AuthentificationFailed -> True
  _                           -> False


authSchemeTests :: TopSpec
authSchemeTests = do

  describe "Auth schemes" $ do

    it "connects with None scheme to no-auth server" $ do
      result <- liftIO $ withNoAuthPipe $ \p -> run p $ query "RETURN 1 AS n"
      V.length result `shouldBe` 1
      case asInt (V.head $ V.head result) of
        Just n  -> n `shouldBe` 1
        Nothing -> expectationFailure $ "Expected integer, got: " <> show (V.head $ V.head result)

    it "None scheme fails on auth-required server" $ do
      cfg <- liftIO testConfig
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
      cfg <- liftIO testConfig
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


main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions $ do
  integrationTests
  graphTypeTests
  retryTransactionTests
  healthCheckTests
  authSchemeTests
