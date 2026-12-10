module Integration.CoreSpec
  ( coreTestSuite
  , validationTestSuite
  , temporalTestSuite
  , packstreamWireTestSuite
  ) where

import           Test.Sandwich

import           Control.Exception                 (SomeException, bracket, fromException, try)
import           Control.Monad                     (forM_, void, when)
import           Control.Monad.IO.Class            (liftIO)
import qualified Data.ByteString                   as BS
import qualified Data.HashMap.Lazy                 as H
import           Data.Int                          (Int64)
import qualified Data.Text                         as T
import qualified Data.Vector                       as V

import           Data.PackStream.Integer           (toPSInteger)
import           Data.PackStream.Ps                (PackStream(..), Ps(..))
import           Database.Bolty
import           Database.Bolty.Connection         (queryIO, queryIO', queryPIO)
import           Database.Bolty.Decode             (DecodeError(..))
import           Database.Bolty.Message.Response   (SuccessPull(..))
import qualified Database.Bolty.Message.Response   as Resp
import           Database.Bolty.Stats              (QueryStats(..))
import           Database.Bolty.Value.Type         (Date(..), DateTime(..), DateTimeZoneId(..),
                                                    Duration(..), LocalDateTime(..), LocalTime(..),
                                                    Node(..), Path(..), Point2D(..), Point3D(..),
                                                    Relationship(..), Time(..))

import           Integration.Harness               (PersonResult(..), mkGetConfig, mkWithConn,
                                                    withCleanLabel)


coreTestSuite :: String -> IO Config -> TopSpec
coreTestSuite label mkConfig = do
  let getConf = mkGetConfig mkConfig
      wp :: (Connection -> IO a) -> IO a
      wp = mkWithConn mkConfig
      clean = withCleanLabel mkConfig

  describe (label ++ " - Basic queries") $ do
    it "connects and disconnects" $ do
      cfg <- liftIO getConf
      liftIO $ bracket (connect cfg) close (\_ -> pure ())

    it "runs RETURN 1 and gets result" $ do
      result <- liftIO $ wp $ \p -> queryIO p "RETURN 1 AS n"
      V.length result `shouldBe` 1
      let record = V.head result
      V.length record `shouldBe` 1
      asInt (V.head record) `shouldBe` Just 1

    it "runs RETURN with string" $ do
      result <- liftIO $ wp $ \p -> queryIO p "RETURN 'hello' AS greeting"
      V.length result `shouldBe` 1
      asText (V.head $ V.head result) `shouldBe` Just "hello"

    it "runs UNWIND to get multiple rows" $ do
      result <- liftIO $ wp $ \p -> queryIO p "UNWIND range(1, 5) AS n RETURN n"
      V.length result `shouldBe` 5

    it "runs query with full metadata" $ do
      result <- liftIO $ wp $ \p -> queryIO' p "RETURN 42 AS answer"
      V.length (Resp.records result) `shouldBe` 1

  describe (label ++ " - Parameterized queries") $ do
    it "passes integer, string, boolean, null, float, multiple, and list parameters" $ do
      rInt <- liftIO $ wp $ \p -> queryPIO p "RETURN $x AS n" (H.singleton "x" (PsInteger 42))
      asInt (V.head $ V.head rInt) `shouldBe` Just 42

      rStr <- liftIO $ wp $ \p -> queryPIO p "RETURN $name AS name" (H.singleton "name" (PsString "Neo"))
      asText (V.head $ V.head rStr) `shouldBe` Just "Neo"

      rBool <- liftIO $ wp $ \p -> queryPIO p "RETURN $b AS b" (H.singleton "b" (PsBoolean True))
      asBool (V.head $ V.head rBool) `shouldBe` Just True

      rNull <- liftIO $ wp $ \p -> queryPIO p "RETURN $x AS x" (H.singleton "x" PsNull)
      asNull (V.head $ V.head rNull) `shouldBe` Just ()

      rFlt <- liftIO $ wp $ \p -> queryPIO p "RETURN $x AS x" (H.singleton "x" (PsFloat 3.14))
      asFloat (V.head $ V.head rFlt) `shouldBe` Just 3.14

      rSum <- liftIO $ wp $ \p -> queryPIO p "RETURN $a + $b AS sum" (H.fromList [("a", PsInteger 10), ("b", PsInteger 32)])
      asInt (V.head $ V.head rSum) `shouldBe` Just 42

      rList <- liftIO $ wp $ \p -> queryPIO p "UNWIND $xs AS x RETURN x"
        (H.singleton "xs" (PsList $ V.fromList [PsInteger 1, PsInteger 2, PsInteger 3]))
      V.length rList `shouldBe` 3

  describe (label ++ " - Transactions") $ do
    it "withTransaction commits on success" $ liftIO $ clean "TestCommit" $ \lbl -> do
      wp $ \p -> withTransaction p $ \conn ->
        void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 1})")
      result <- wp $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN n.value AS v")
      V.length result `shouldBe` 1
      asInt (V.head $ V.head result) `shouldBe` Just 1

    it "withTransaction rolls back on error" $ liftIO $ clean "TestRollback" $ \lbl -> do
      wp $ \p -> void $ queryIO p ("CREATE (n:" <> lbl <> " {value: 1})")
      result :: Either SomeException () <- try $ wp $ \p ->
        withTransaction p $ \conn -> do
          _ <- queryIO conn ("MATCH (n:" <> lbl <> ") DELETE n")
          _ <- queryIO conn "THIS IS NOT VALID CYPHER"
          pure ()
      case result of
        Left _  -> pure ()
        Right _ -> expectationFailure "Expected transaction to fail"
      count <- wp $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN count(n) AS c")
      asInt (V.head $ V.head count) `shouldBe` Just 1

    it "multiple queries and parameters inside a transaction" $ liftIO $ clean "TestMulti" $ \lbl -> do
      wp $ \p -> withTransaction p $ \conn -> do
        _ <- queryIO conn ("CREATE (n:" <> lbl <> " {value: 1})")
        _ <- queryIO conn ("CREATE (n:" <> lbl <> " {value: 2})")
        _ <- queryPIO conn ("CREATE (n:" <> lbl <> " {value: $v})") (H.singleton "v" (PsInteger 3))
        pure ()
      result <- wp $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN n.value AS v ORDER BY v")
      V.length result `shouldBe` 3

    it "withReadTransaction runs reads and rejects writes upfront" $ liftIO $ clean "TestReadTxReject" $ \lbl -> do
      result <- wp $ \p -> withReadTransaction p $ \conn -> queryIO conn "RETURN 42 AS n"
      asInt (V.head $ V.head result) `shouldBe` Just 42
      r :: Either SomeException () <- try $ wp $ \p ->
        withReadTransaction p $ \conn -> void $ queryIO conn ("CREATE (:" <> lbl <> " {tag: 'nope'})")
      case r of
        Left e
          | Just (ResponseErrorFailure code _) <- fromException @Error e
          , T.isInfixOf "AccessMode" code -> pure ()
          | otherwise -> expectationFailure $ "Expected AccessMode ResponseErrorFailure, got: " <> show e
        Right _ -> expectationFailure "Expected an AccessMode error from server"
      count <- wp $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN count(n) AS c")
      asInt (V.head $ V.head count) `shouldBe` Just 0

  describe (label ++ " - Graph, temporal & spatial types") $ do
    it "returns Node, Relationship, Path, Date, Point2D, and Point3D" $ liftIO $ do
      clean "TestGraphNode" $ \lbl -> do
        rNode <- wp $ \p -> queryIO p ("CREATE (n:" <> lbl <> " {name: 'Alice', age: 30}) RETURN n")
        case asNode (V.head $ V.head rNode) of
          Just Node{labels, properties} -> do
            V.toList labels `shouldContain` [lbl]
            H.lookup "name" properties `shouldBe` Just (PsString "Alice")
          Nothing -> expectationFailure "Expected BoltNode"

      clean "TestGraphRelA" $ \lblA -> clean "TestGraphRelB" $ \lblB -> do
        void $ wp $ \p -> queryIO p ("CREATE (a:" <> lblA <> ")-[r:KNOWS {since: 2020}]->(b:" <> lblB <> ") RETURN r")
        rRel <- wp $ \p -> queryIO p ("MATCH (a:" <> lblA <> ")-[r:KNOWS]->(b:" <> lblB <> ") RETURN r")
        case asRelationship (V.head $ V.head rRel) of
          Just Relationship{type_, properties} -> do
            type_ `shouldBe` "KNOWS"
            H.lookup "since" properties `shouldBe` Just (PsInteger 2020)
          Nothing -> expectationFailure "Expected BoltRelationship"

      clean "TestPath" $ \lbl -> do
        void $ wp $ \p -> queryIO p ("CREATE (a:" <> lbl <> " {name: 'start'})-[:STEP]->(b:" <> lbl <> " {name: 'end'})")
        rPath <- wp $ \p -> queryIO p ("MATCH p=(a:" <> lbl <> ")-[*]->(b:" <> lbl <> ") RETURN p")
        case asPath (V.head $ V.head rPath) of
          Just path -> (V.length (nodes path), V.length (rels path)) `shouldBe` (2, 1)
          Nothing   -> expectationFailure "Expected BoltPath"

      rDate <- wp $ \p -> queryIO p "RETURN date('2024-01-15') AS d"
      case V.head $ V.head rDate of
        BoltDate (Date dys) -> dys `shouldBe` 19737
        other -> expectationFailure $ "Expected BoltDate, got: " <> show other

      rP2 <- wp $ \p -> queryIO p "RETURN point({x: 1.0, y: 2.0, srid: 7203}) AS p"
      case V.head $ V.head rP2 of
        BoltPoint2D Point2D{srid, x, y} -> (srid, x, y) `shouldBe` (7203, 1.0, 2.0)
        other -> expectationFailure $ "Expected BoltPoint2D, got: " <> show other

      rP3 <- wp $ \p -> queryIO p "RETURN point({x: 1.0, y: 2.0, z: 3.0}) AS p"
      case V.head $ V.head rP3 of
        BoltPoint3D _ -> pure ()
        other -> expectationFailure $ "Expected BoltPoint3D, got: " <> show other

  describe (label ++ " - Retry transactions & health checks") $ do
    it "withRetryTransaction commits, propagates non-transient errors, and withTransaction' works through pool" $ liftIO $ do
      clean "TestRetryCommit" $ \lbl -> do
        wp $ \p -> withRetryTransaction defaultRetryConfig p $ \conn ->
          void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 1})")
        result <- wp $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN n.value AS v")
        asInt (V.head $ V.head result) `shouldBe` Just 1

      rBad :: Either SomeException () <- try $ wp $ \p ->
        withRetryTransaction defaultRetryConfig p $ \conn -> void $ queryIO conn "THIS IS NOT VALID CYPHER"
      case rBad of
        Left _  -> pure ()
        Right _ -> expectationFailure "Expected non-transient error to propagate"

      clean "TestPoolTx" $ \lbl -> do
        cfg <- getConf
        bracket (createPool cfg defaultPoolConfig) destroyPool $ \pool -> do
          withTransaction' pool $ \conn -> void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 42})")
          rPool <- withConnection pool $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN n.value AS v")
          asInt (V.head $ V.head rPool) `shouldBe` Just 42

    it "ping resets state to Ready and pool survives multiple checkouts" $ liftIO $ do
      wp $ \p -> do
        _ <- queryIO p "RETURN 1 AS n"
        ping p >>= (`shouldBe` True)
        r <- queryIO p "RETURN 2 AS n"
        asInt (V.head $ V.head r) `shouldBe` Just 2
      cfg <- getConf
      bracket (createPool cfg defaultPoolConfig) destroyPool $ \pool -> do
        r1 <- withConnection pool $ \p -> queryIO p "RETURN 1 AS n"
        r2 <- withConnection pool $ \p -> queryIO p "RETURN 2 AS n"
        (asInt (V.head $ V.head r1), asInt (V.head $ V.head r2)) `shouldBe` (Just 1, Just 2)

  describe (label ++ " - Pipelining error recovery") $ do
    it "auto-commit and parameterized errors recover cleanly across consecutive failures" $ liftIO $ do
      cfg <- getConf
      bracket (connect cfg) close $ \pipe -> do
        let expectQueryErr q p =
              try @SomeException (queryPIO pipe q p) >>= \case
                Left _  -> pure ()
                Right _ -> expectationFailure ("Expected query error for: " <> T.unpack q)
        expectQueryErr "BAD QUERY 1" H.empty
        expectQueryErr "BAD QUERY 2" H.empty
        expectQueryErr "BAD $p" (H.singleton "p" (PsInteger 1))
        r <- queryPIO pipe "RETURN $x AS n" (H.singleton "x" (PsInteger 99))
        asInt (V.head $ V.head r) `shouldBe` Just 99

    it "transaction error recovers and catching an error inside withTransaction cannot silently auto-commit" $ liftIO $
      clean "TestNoSilentAutoCommit" $ \lbl -> do
        cfg <- getConf
        bracket (connect cfg) close $ \pipe -> do
          res :: Either SomeException () <- try $
            withTransaction pipe $ \conn -> do
              _ :: Either SomeException (V.Vector Record) <- try $ queryIO conn "INVALID CYPHER IN TX"
              _ <- queryIO conn ("CREATE (n:" <> lbl <> " {v: 1})")
              pure ()
          case res of
            Left _  -> pure ()
            Right _ -> expectationFailure "Expected failed transaction not to commit"
          count <- queryIO pipe ("MATCH (n:" <> lbl <> ") RETURN count(n) AS c")
          asInt (V.head (V.head count)) `shouldBe` Just 0
          withTransaction pipe $ \conn -> do
            r <- queryIO conn "RETURN 'recovered' AS s"
            asText (V.head $ V.head r) `shouldBe` Just "recovered"


validationTestSuite :: String -> IO Config -> TopSpec
validationTestSuite label mkConfig = do
  let getConf = mkGetConfig mkConfig
      clean   = withCleanLabel mkConfig

  describe (label ++ " - Connection validation") $ do
    it "AlwaysPing, NeverPing, PingIfIdle 0, and PingIfIdle 3600 pools all work" $ liftIO $ do
      cfg <- getConf
      forM_ [AlwaysPing, NeverPing, PingIfIdle 0, PingIfIdle 3600] $ \strat ->
        bracket (createPool cfg (defaultPoolConfig { validationStrategy = strat })) destroyPool $ \pool -> do
          r1 <- withConnection pool $ \p -> queryIO p "RETURN 10 AS n"
          r2 <- withConnection pool $ \p -> queryIO p "RETURN 20 AS n"
          (asInt (V.head $ V.head r1), asInt (V.head $ V.head r2)) `shouldBe` (Just 10, Just 20)

    it "withTransaction' works with NeverPing pool" $ liftIO $ clean "TestNeverPingTx" $ \lbl -> do
      cfg <- getConf
      bracket (createPool cfg (defaultPoolConfig { validationStrategy = NeverPing })) destroyPool $ \pool -> do
        withTransaction' pool $ \conn -> void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 1})")
        result <- withConnection pool $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN n.value AS v")
        asInt (V.head $ V.head result) `shouldBe` Just 1


temporalTestSuite :: String -> IO Config -> TopSpec
temporalTestSuite label mkConfig = do
  let wp :: (Connection -> IO a) -> IO a
      wp = mkWithConn mkConfig

  describe (label ++ " - Temporal types") $ do
    it "returns DateTime, LocalDateTime, Time, LocalTime, Duration, and DateTimeZoneId" $ do
      rDt <- liftIO $ wp $ \p -> queryIO p "RETURN datetime('2024-01-15T12:30:00Z') AS dt"
      case V.head $ V.head rDt of
        BoltDateTime DateTime{seconds, nanoseconds} -> ((seconds > 0), nanoseconds) `shouldBe` (True, 0)
        other -> expectationFailure (show other)

      rLdt <- liftIO $ wp $ \p -> queryIO p "RETURN localdatetime('2024-01-15T12:30:00') AS ldt"
      case V.head $ V.head rLdt of
        BoltLocalDateTime LocalDateTime{seconds, nanoseconds} -> ((seconds > 0), nanoseconds) `shouldBe` (True, 0)
        other -> expectationFailure (show other)

      rT <- liftIO $ wp $ \p -> queryIO p "RETURN time('12:30:00+01:00') AS t"
      case V.head $ V.head rT of
        BoltTime Time{nanoseconds, tz_offset_seconds} -> ((nanoseconds > 0), tz_offset_seconds) `shouldBe` (True, 3600)
        other -> expectationFailure (show other)

      rLt <- liftIO $ wp $ \p -> queryIO p "RETURN localtime('12:30:00') AS lt"
      case V.head $ V.head rLt of
        BoltLocalTime LocalTime{nanoseconds} -> (nanoseconds > 0) `shouldBe` True
        other -> expectationFailure (show other)

      rDur <- liftIO $ wp $ \p -> queryIO p "RETURN duration('P1Y2M3DT4H') AS d"
      case V.head $ V.head rDur of
        BoltDuration _ -> pure ()
        other -> expectationFailure (show other)

      rDtz <- liftIO $ wp $ \p -> queryIO p "RETURN datetime({year: 2024, month: 1, day: 15, hour: 12, timezone: 'Europe/Paris'}) AS dtz"
      case V.head $ V.head rDtz of
        BoltDateTimeZoneId DateTimeZoneId{tz_id} -> tz_id `shouldBe` "Europe/Paris"
        other -> expectationFailure (show other)


packstreamWireTestSuite :: String -> IO Config -> TopSpec
packstreamWireTestSuite label mkConfig = do
  let wp :: (Connection -> IO a) -> IO a
      wp = mkWithConn mkConfig
      clean = withCleanLabel mkConfig

  describe (label ++ " - PackStream wire tiers & multi-chunk Bolt") $ do
    it "round-trips STRING_SHORT/8/16/32 (>= 65,536 bytes) and multi-byte UTF-8 STRING_32" $ do
      let sizes = [0, 15, 16, 255, 256, 65535, 65536, 100000, 200000]
      liftIO $ wp $ \conn ->
        forM_ sizes $ \sz -> do
          let s = T.replicate sz "x"
          res <- queryPIO conn "RETURN $s AS s, size($s) AS len" (H.singleton "s" (PsString s))
          let rec = V.head res
          asText (rec V.! 0) `shouldBe` Just s
          asInt  (rec V.! 1) `shouldBe` Just (toPSInteger sz)
      let emoji = T.replicate 20000 "\x1F600"
      rEmoji <- liftIO $ wp $ \conn -> queryPIO conn "RETURN $s AS s" (H.singleton "s" (PsString emoji))
      asText (V.head (V.head rEmoji)) `shouldBe` Just emoji

    it "executes a Cypher statement >= 65,536 bytes (STRING_32 + multi-chunk RUN)" $ do
      let padding = T.replicate 70000 " "
          cypher = "RETURN 'large-cypher-ok' AS msg /*" <> padding <> "*/"
      res <- liftIO $ wp $ \conn -> withTransaction conn $ \txConn -> queryIO txConn cypher
      asText (V.head (V.head res)) `shouldBe` Just "large-cypher-ok"

    it "round-trips BYTES, LIST, and DICTIONARY tiers (including > 65,535 wire bytes)" $ do
      liftIO $ wp $ \conn -> do
        forM_ [0, 1, 255, 256, 65535, 65536, 150000 :: Int] $ \sz -> do
          let bs = BS.pack [fromIntegral (i `mod` 251) | i <- [0 .. sz - 1]]
          res <- queryPIO conn "RETURN $b AS b" (H.singleton "b" (PsBytes bs))
          asBytes (V.head (V.head res)) `shouldBe` Just bs

        forM_ [0, 15, 16, 255, 256, 5000, 65536 :: Int] $ \sz -> do
          let xs = V.generate sz (\i -> PsInteger (toPSInteger i))
          res <- queryPIO conn "RETURN size($xs) AS len, $xs AS echoed" (H.singleton "xs" (PsList xs))
          let rec = V.head res
          asInt (rec V.! 0) `shouldBe` Just (toPSInteger sz)
          case asList (rec V.! 1) of
            Just ys -> do
              V.length ys `shouldBe` sz
              when (sz > 0) $ do
                asInt (V.head ys) `shouldBe` Just 0
                asInt (V.last ys) `shouldBe` Just (toPSInteger (sz - 1))
            Nothing -> expectationFailure "Expected BoltList"

        forM_ [0, 15, 16, 255, 256, 1000 :: Int] $ \sz -> do
          let m = H.fromList [(T.pack ("k_" <> show i), PsString (T.replicate 80 "v")) | i <- [0 .. sz - 1]]
          res <- queryPIO conn "RETURN size(keys($m)) AS cnt, $m AS echoed" (H.singleton "m" (PsDictionary m))
          let rec = V.head res
          asInt (rec V.! 0) `shouldBe` Just (toPSInteger sz)
          case asDict (rec V.! 1) of
            Just dm -> H.size dm `shouldBe` sz
            Nothing -> expectationFailure "Expected BoltDictionary"

    it "round-trips integer boundaries, float extremes, and temporal/spatial parameters" $ do
      let intVals :: [Int64]
          intVals = [ minBound, -2147483649, -2147483648, -32769, -32768, -129, -128
                    , -17, -16, -1, 0, 1, 127, 128, 32767, 32768, 2147483647, 2147483648, maxBound ]
          fltVals :: [Double]
          fltVals = [0.0, -1.5, 3.141592653589793, 1e100, -1e-100, 1e308]
      liftIO $ wp $ \conn -> do
        forM_ intVals $ \n -> do
          res <- queryPIO conn "RETURN $n AS n" (H.singleton "n" (PsInteger (toPSInteger n)))
          asInt (V.head (V.head res)) `shouldBe` Just (toPSInteger n)
        forM_ fltVals $ \d -> do
          res <- queryPIO conn "RETURN $d AS d" (H.singleton "d" (PsFloat d))
          asFloat (V.head (V.head res)) `shouldBe` Just d

        let d   = Date 19737
            lt  = LocalTime 45000123456789
            t   = Time 45000000000000 3600
            dt  = DateTime 1705321800 123456789 3600
            dtz = DateTimeZoneId 1705321800 500000000 "Europe/Paris"
            ldt = LocalDateTime 1705321800 987654321
            dur = Duration 14 10 3600 123456
            p2  = Point2D 7203 1.5 2.5
            p3  = Point3D 9157 1.0 2.0 3.0
            params = H.fromList
              [ ("d", toPs d), ("lt", toPs lt), ("t", toPs t), ("dt", toPs dt)
              , ("dtz", toPs dtz), ("ldt", toPs ldt), ("dur", toPs dur), ("p2", toPs p2), ("p3", toPs p3)
              ]
        res <- runBolt conn $ queryWith
          ( (,,,,,,,,)
              <$> field "d"   day
              <*> field "lt"  timeOfDay
              <*> field "t"   timeOfDay
              <*> field "dt"  utcTime
              <*> field "dtz" utcTime
              <*> field "ldt" utcTime
              <*> field "dur" (Decode $ \case BoltDuration x -> Right x; _ -> Left (TypeMismatch "Duration" "other"))
              <*> field "p2"  (Decode $ \case BoltPoint2D x  -> Right x; _ -> Left (TypeMismatch "Point2D" "other"))
              <*> field "p3"  (Decode $ \case BoltPoint3D x  -> Right x; _ -> Left (TypeMismatch "Point3D" "other"))
          )
          "RETURN $d AS d, $lt AS lt, $t AS t, $dt AS dt, $dtz AS dtz, $ldt AS ldt, $dur AS dur, $p2 AS p2, $p3 AS p3"
          params
        case res of
          Left e -> expectationFailure $ "Decode failed: " <> show e
          Right rows -> do
            let (d', lt', t', dt', dtz', ldt', dur', p2', p3') = V.head rows
            show d'   `shouldBe` "2024-01-15"
            show lt'  `shouldBe` "12:30:00.123456789"
            show t'   `shouldBe` "12:30:00"
            show dt'  `shouldBe` "2024-01-15 12:30:00.123456789 UTC"
            show dtz' `shouldBe` "2024-01-15 12:30:00.5 UTC"
            show ldt' `shouldBe` "2024-01-15 12:30:00.987654321 UTC"
            (dur', p2', p3') `shouldBe` (dur, p2, p3)

    it "live CREATE reports parsedStats.containsUpdates == True and EXPLAIN/PROFILE parse cleanly" $ liftIO $ do
      clean "TestContainsUpdates" $ \lbl -> do
        res <- wp $ \conn -> queryIO' conn ("CREATE (n:" <> lbl <> " {k: 1}) RETURN n")
        case parsedStats (infos res) of
          Nothing -> expectationFailure "Expected stats for CREATE"
          Just qs -> (nodesCreated qs, containsUpdates qs) `shouldBe` (1, True)

      (mPlan, (eRows, prof)) <- wp $ \conn -> runBolt conn $ do
        p <- queryExplain "RETURN 'Alice' AS name, 30 AS age" mempty
        pr <- queryProfile @PersonResult "RETURN 'Alice' AS name, 30 AS age" mempty
        pure (p, pr)
      case mPlan of
        Just pn -> do
          T.null (pnOperatorType pn) `shouldBe` False
          (pnEstimatedRows pn > 0) `shouldBe` True
        Nothing -> expectationFailure "Expected Just PlanNode from queryExplain"
      eRows `shouldBe` Right (V.singleton (PersonResult "Alice" 30))
      T.null (prOperatorType prof) `shouldBe` False
      (prEstimatedRows prof > 0) `shouldBe` True
