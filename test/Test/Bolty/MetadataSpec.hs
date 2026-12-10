module Test.Bolty.MetadataSpec
  ( metadataSpec
  ) where

import           Test.Sandwich

import           Control.Concurrent                (threadDelay)
import           Control.Exception                 (AsyncException(..), SomeException, fromException,
                                                    throwIO, toException, try)
import           Control.Monad.IO.Class            (liftIO)
import qualified Data.HashMap.Lazy                 as H
import           Data.IORef                        (modifyIORef, newIORef, readIORef, writeIORef)
import qualified Data.Text                         as T
import qualified Data.Vector                       as V

import           Data.PackStream.Ps                (Ps(..))
import           Database.Bolty.Connection         (fireErrorLoggerTo, withErrorLogger)
import           Database.Bolty.Connection.Pipe    (trySync)
import           Database.Bolty.Guarded            (ReadOutcome(..), WriteOutcome(..),
                                                    describeReadOutcome, describeWriteOutcome,
                                                    totalAffected)
import           Database.Bolty.Logging            (QueryErrorLog(..))
import           Database.Bolty.Message.Response   (QueryMeta(..))
import qualified Database.Bolty.Message.Response   as Resp
import           Database.Bolty.Notification       (Notification(..), Position(..), Severity(..),
                                                    parseNotifications)
import           Database.Bolty.Plan               (PlanNode(..), ProfileNode(..), parsePlan,
                                                    parseProfile, renderPlan)
import qualified Database.Bolty.ResultSet          as RS
import           Database.Bolty.Stats              (QueryStats(..), formatStatsLine, parseStats)


zeroStats :: QueryStats
zeroStats = QueryStats 0 0 0 0 0 0 0 0 0 0 0 False False 0

leafPlan :: T.Text -> Double -> [T.Text] -> PlanNode
leafPlan op est idents = PlanNode
  { pnOperatorType  = op
  , pnArguments     = H.empty
  , pnIdentifiers   = V.fromList idents
  , pnEstimatedRows = est
  , pnChildren      = V.empty
  }

emptyResultSet :: RS.ResultSet
emptyResultSet = RS.ResultSet V.empty V.empty

emptyMeta :: QueryMeta
emptyMeta = QueryMeta
  { Resp.bookmark = Nothing
  , Resp.t_last = 0
  , Resp.type_ = "r"
  , Resp.stats = Nothing
  , Resp.parsedStats = Nothing
  , Resp.plan = Nothing
  , Resp.profile = Nothing
  , Resp.notifications = Nothing
  , Resp.parsedNotifications = V.empty
  , Resp.parsedPlan = Nothing
  , Resp.parsedProfile = Nothing
  , Resp.db = "neo4j"
  }


metadataSpec :: TopSpec
metadataSpec = do
  notificationTests
  statsTests
  planAndProfileTests
  loggingHelperTests
  guardedHelperTests


notificationTests :: TopSpec
notificationTests = describe "Notification parsing" $ do
  it "handles Nothing, empty list, non-list, and skips malformed entries" $ do
    V.length (parseNotifications Nothing) `shouldBe` 0
    V.length (parseNotifications (Just (PsList V.empty))) `shouldBe` 0
    V.length (parseNotifications (Just (PsString "bad"))) `shouldBe` 0
    let good = PsDictionary $ H.fromList
          [ ("code", PsString "Neo.Test.Code")
          , ("title", PsString "Test")
          , ("description", PsString "Test desc")
          ]
        bad = PsString "not a notification"
    let res = parseNotifications (Just (PsList (V.fromList [good, bad, good])))
    V.length res `shouldBe` 2
    nCategory (V.head res) `shouldBe` ""
    nPosition (V.head res) `shouldBe` Nothing

  it "parses full WARNING notification with position and INFORMATION without position" $ do
    let warnPs = PsDictionary $ H.fromList
          [ ("code", PsString "Neo.ClientNotification.Statement.CartesianProduct")
          , ("title", PsString "Cartesian product warning")
          , ("description", PsString "This query builds a cartesian product")
          , ("severity", PsString "WARNING")
          , ("category", PsString "PERFORMANCE")
          , ("position", PsDictionary $ H.fromList
              [ ("offset", PsInteger 0), ("line", PsInteger 1), ("column", PsInteger 1) ])
          ]
        infoPs = PsDictionary $ H.fromList
          [ ("code", PsString "Neo.ClientNotification.Statement.FeatureDeprecationWarning")
          , ("title", PsString "Deprecated")
          , ("description", PsString "Use newer syntax")
          , ("severity", PsString "INFORMATION")
          , ("category", PsString "DEPRECATION")
          ]
    let res = parseNotifications (Just (PsList (V.fromList [warnPs, infoPs])))
    V.length res `shouldBe` 2
    let n0 = res V.! 0
        n1 = res V.! 1
    nCode n0 `shouldBe` "Neo.ClientNotification.Statement.CartesianProduct"
    nSeverity n0 `shouldBe` SevWarning
    nCategory n0 `shouldBe` "PERFORMANCE"
    nPosition n0 `shouldBe` Just (Position 0 1 1)
    nSeverity n1 `shouldBe` SevInformation
    nPosition n1 `shouldBe` Nothing


statsTests :: TopSpec
statsTests = describe "QueryStats, totalAffected & formatStatsLine" $ do
  it "parseStats handles Nothing, non-dict, empty, full, and implicit containsUpdates/containsSystemUpdates" $ do
    parseStats Nothing `shouldBe` Nothing
    parseStats (Just (PsString "bad")) `shouldBe` Nothing
    case parseStats (Just (PsDictionary H.empty)) of
      Just qs -> (nodesCreated qs, containsUpdates qs) `shouldBe` (0, False)
      Nothing -> expectationFailure "Expected Just QueryStats"
    let fullPs = PsDictionary $ H.fromList
          [ ("nodes-created", PsInteger 2), ("nodes-deleted", PsInteger 1)
          , ("relationships-created", PsInteger 3), ("properties-set", PsInteger 5)
          , ("labels-added", PsInteger 2), ("contains-updates", PsBoolean True)
          , ("contains-system-updates", PsBoolean False), ("system-updates", PsInteger 0)
          ]
    case parseStats (Just fullPs) of
      Just qs -> do
        nodesCreated qs `shouldBe` 2
        nodesDeleted qs `shouldBe` 1
        relationshipsCreated qs `shouldBe` 3
        propertiesSet qs `shouldBe` 5
        labelsAdded qs `shouldBe` 2
        containsUpdates qs `shouldBe` True
      Nothing -> expectationFailure "Expected Just QueryStats"
    case parseStats (Just (PsDictionary (H.singleton "nodes-created" (PsInteger 1)))) of
      Just qs -> containsUpdates qs `shouldBe` True
      Nothing -> expectationFailure "Expected Just QueryStats"
    case parseStats (Just (PsDictionary (H.singleton "system-updates" (PsInteger 1)))) of
      Just qs -> containsSystemUpdates qs `shouldBe` True
      Nothing -> expectationFailure "Expected Just QueryStats"

  it "totalAffected sums data/schema counters and ignores systemUpdates" $ do
    totalAffected Nothing `shouldBe` 0
    totalAffected (Just zeroStats) `shouldBe` 0
    totalAffected (Just zeroStats { nodesCreated = 1, propertiesSet = 1, labelsAdded = 1 }) `shouldBe` 3
    totalAffected (Just zeroStats { nodesCreated = 5, nodesDeleted = 5 }) `shouldBe` 10
    totalAffected (Just zeroStats { constraintsAdded = 1, indexesAdded = 2, indexesRemoved = 1 }) `shouldBe` 4
    totalAffected (Just zeroStats { containsUpdates = True, systemUpdates = 99 }) `shouldBe` 0

  it "formatStatsLine renders all counters cleanly" $ do
    formatStatsLine zeroStats `shouldBe`
      "Stats: +nodes=0 -nodes=0 +rels=0 -rels=0 props=0 \
      \+labels=0 -labels=0 +idx=0 -idx=0 +constr=0 -constr=0"
    let allOnes = QueryStats 1 1 1 1 1 1 1 1 1 1 1 False False 0
    formatStatsLine allOnes `shouldBe`
      "Stats: +nodes=1 -nodes=1 +rels=1 -rels=1 props=1 \
      \+labels=1 -labels=1 +idx=1 -idx=1 +constr=1 -constr=1"


planAndProfileTests :: TopSpec
planAndProfileTests = describe "Plan & Profile parsing and rendering" $ do
  it "parsePlan handles missing/bad inputs, defaults, nested children, and skips malformed children" $ do
    parsePlan Nothing `shouldBe` Nothing
    parsePlan (Just (PsString "bad")) `shouldBe` Nothing
    parsePlan (Just (PsDictionary (H.singleton "estimatedRows" (PsFloat 1.0)))) `shouldBe` Nothing
    let child = PsDictionary $ H.fromList
          [ ("operatorType", PsString "AllNodesScan@neo4j"), ("estimatedRows", PsFloat 100.0) ]
        root = PsDictionary $ H.fromList
          [ ("operatorType", PsString "ProduceResults@neo4j")
          , ("args", PsDictionary $ H.fromList
              [ ("runtime", PsString "SLOTTED")
              , ("EstimatedRows", PsFloat 12.5)
              ])
          , ("identifiers", PsList (V.singleton (PsString "n")))
          , ("children", PsList (V.fromList [child, PsString "bad"]))
          ]
    case parsePlan (Just root) of
      Nothing -> expectationFailure "Expected Just PlanNode"
      Just pn -> do
        pnOperatorType pn `shouldBe` "ProduceResults@neo4j"
        H.size (pnArguments pn) `shouldBe` 2
        pnIdentifiers pn `shouldBe` V.singleton "n"
        pnEstimatedRows pn `shouldBe` 12.5
        V.length (pnChildren pn) `shouldBe` 1
        pnOperatorType (V.head (pnChildren pn)) `shouldBe` "AllNodesScan@neo4j"
        pnEstimatedRows (V.head (pnChildren pn)) `shouldBe` 100.0

  it "renderPlan formats leaves, vars, indentation, and child trees in order" $ do
    renderPlan 0 (leafPlan "AllNodesScan" 100.0 []) `shouldBe` "+ AllNodesScan  (~100.0 rows)\n"
    renderPlan 2 (leafPlan "Limit" 1.0 []) `shouldBe` "    + Limit  (~1.0 rows)\n"
    let c1 = leafPlan "L" 1.0 []
        c2 = leafPlan "R" 2.0 ["n"]
        parent = (leafPlan "Join" 3.0 ["n", "x"]) { pnChildren = V.fromList [c1, c2] }
    renderPlan 0 parent `shouldBe`
      "+ Join  (~3.0 rows)\n\
      \    vars: n, x\n\
      \  + L  (~1.0 rows)\n\
      \  + R  (~2.0 rows)\n\
      \      vars: n\n"

  it "parseProfile parses full, integer estimatedRows, defaults, and nested children" $ do
    parseProfile Nothing `shouldBe` Nothing
    parseProfile (Just (PsDictionary (H.singleton "dbHits" (PsInteger 5)))) `shouldBe` Nothing
    let child = PsDictionary $ H.fromList
          [ ("operatorType", PsString "Scan"), ("dbHits", PsInteger 101), ("estimatedRows", PsInteger 42) ]
        root = PsDictionary $ H.fromList
          [ ("operatorType", PsString "ProduceResults")
          , ("args", PsDictionary (H.singleton "EstimatedRows" (PsFloat 7.5)))
          , ("dbHits", PsInteger 42), ("rows", PsInteger 10)
          , ("pageCacheHits", PsInteger 5), ("pageCacheMisses", PsInteger 2)
          , ("time", PsInteger 1234), ("children", PsList (V.singleton child))
          ]
    case parseProfile (Just root) of
      Nothing -> expectationFailure "Expected Just ProfileNode"
      Just pr -> do
        prDbHits pr `shouldBe` 42
        prRows pr `shouldBe` 10
        prPageCacheHits pr `shouldBe` 5
        prPageCacheMisses pr `shouldBe` 2
        prTime pr `shouldBe` 1234
        prEstimatedRows pr `shouldBe` 7.5
        V.length (prChildren pr) `shouldBe` 1
        prEstimatedRows (V.head (prChildren pr)) `shouldBe` 42.0


loggingHelperTests :: TopSpec
loggingHelperTests = describe "Error logger & trySync wrappers" $ do
  it "withErrorLogger fires with cypher/params/duration on sync failure, skips on success, and propagates async exceptions" $ liftIO $ do
    v <- withErrorLogger Nothing "RETURN 1" H.empty (pure (42 :: Int))
    v `shouldBe` 42

    -- Success path with Just logger must NOT fire callback
    ref <- newIORef (Nothing :: Maybe QueryErrorLog)
    v2 <- withErrorLogger (Just (writeIORef ref . Just)) "RETURN 1" H.empty (pure (43 :: Int))
    v2 `shouldBe` 43
    readIORef ref >>= (\m -> null m `shouldBe` True)

    r1 <- try @SomeException $
      withErrorLogger (Just (writeIORef ref . Just)) "MATCH (n) RETURN n" (H.singleton "k" (PsInteger 1)) $ do
        threadDelay 2_000
        throwIO (userError "kaboom") :: IO Int
    case r1 of
      Left e -> show e `shouldBe` "user error (kaboom)"
      Right _ -> expectationFailure "Expected rethrow"
    logged <- readIORef ref
    case logged of
      Nothing -> expectationFailure "Expected callback to fire"
      Just qel -> do
        qelCypher qel `shouldBe` "MATCH (n) RETURN n"
        H.lookup "k" (qelParameters qel) `shouldBe` Just (PsInteger 1)
        (qelClientTime qel > 0) `shouldBe` True

    -- Sync error inside callback is swallowed; original exception rethrows
    r2 <- try @SomeException $
      withErrorLogger (Just (\_ -> throwIO (userError "cb-boom"))) "RETURN 1" H.empty
        (throwIO (userError "orig") :: IO Int)
    case r2 of
      Left e -> show e `shouldBe` "user error (orig)"
      Right _ -> expectationFailure "Expected original error"

    -- Async exception from action does NOT fire logger and propagates
    countRef <- newIORef (0 :: Int)
    r3 <- try @SomeException $
      withErrorLogger (Just (\_ -> modifyIORef countRef succ)) "RETURN 1" H.empty
        (throwIO UserInterrupt :: IO Int)
    case r3 of
      Left e | Just UserInterrupt <- fromException e -> pure ()
      other -> expectationFailure $ "Expected UserInterrupt, got: " <> show other
    n <- readIORef countRef
    n `shouldBe` 0

    -- Async exception from callback propagates
    r4 <- try @SomeException $
      withErrorLogger (Just (\_ -> throwIO UserInterrupt)) "RETURN 1" H.empty
        (throwIO (userError "orig") :: IO Int)
    case r4 of
      Left e | Just UserInterrupt <- fromException e -> pure ()
      other -> expectationFailure $ "Expected UserInterrupt from logger, got: " <> show other

  it "fireErrorLoggerTo and trySync handle sync vs async exceptions cleanly" $ liftIO $ do
    fireErrorLoggerTo Nothing "RETURN 1" H.empty (toException (userError "x")) 1_000_000
    ref <- newIORef Nothing
    fireErrorLoggerTo (Just (writeIORef ref . Just)) "RETURN 2" H.empty (toException (userError "err")) 2_500_000
    logged <- readIORef ref
    fmap qelClientTime logged `shouldBe` Just 2.5
    fireErrorLoggerTo (Just (\_ -> throwIO (userError "sync-cb"))) "RETURN 3" H.empty (toException (userError "err")) 1_000_000
    rAsync <- try @SomeException $
      fireErrorLoggerTo (Just (\_ -> throwIO UserInterrupt)) "RETURN 4" H.empty (toException (userError "err")) 1_000_000
    case rAsync of
      Left e | Just UserInterrupt <- fromException e -> pure ()
      other -> expectationFailure $ "Expected UserInterrupt, got: " <> show other

    syncRes <- trySync (throwIO (userError "sync") :: IO Int)
    case syncRes of
      Left e -> show e `shouldBe` "user error (sync)"
      Right _ -> expectationFailure "Expected Left"
    asyncRes <- try @SomeException $ trySync (throwIO UserInterrupt :: IO Int)
    case asyncRes of
      Left e | Just UserInterrupt <- fromException e -> pure ()
      other -> expectationFailure $ "Expected UserInterrupt, got: " <> show other


guardedHelperTests :: TopSpec
guardedHelperTests = describe "Database.Bolty.Guarded outcome helpers" $ do
  it "describeReadOutcome and describeWriteOutcome format all outcomes" $ do
    describeReadOutcome (ReadOK emptyResultSet emptyMeta) `shouldBe` "ReadOK"
    describeReadOutcome (ReadAbortedByWrite zeroStats) `shouldBe`
      "ReadAbortedByWrite (Stats: +nodes=0 -nodes=0 +rels=0 -rels=0 props=0 \
      \+labels=0 -labels=0 +idx=0 -idx=0 +constr=0 -constr=0)"
    describeWriteOutcome (WriteCommitted emptyResultSet emptyMeta) `shouldBe` "WriteCommitted"
    describeWriteOutcome (WriteAbortedMismatch 5 3 Nothing) `shouldBe`
      "WriteAbortedMismatch expected=5 actual=3"
    describeWriteOutcome (WriteAbortedMismatch 5 3 (Just zeroStats)) `shouldBe`
      "WriteAbortedMismatch expected=5 actual=3 (Stats: +nodes=0 -nodes=0 +rels=0 -rels=0 props=0 \
      \+labels=0 -labels=0 +idx=0 -idx=0 +constr=0 -constr=0)"
