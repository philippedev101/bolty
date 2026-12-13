module Test.Bolty.PoolRoutingSpec
  ( poolRoutingSpec
  ) where

import           Test.Sandwich

import           Control.Exception       (AsyncException(..), IOException, SomeException,
                                          fromException, throwIO, toException, try)
import           Control.Monad.IO.Class  (liftIO)
import           Data.Default            (def)
import qualified Data.HashMap.Strict     as HM
import           Data.IORef              (modifyIORef, newIORef, readIORef, writeIORef)
import           Data.PackStream         (PackStreamError(UnexpectedEOF), Ps(..))
import qualified Data.Text               as T
import qualified Data.Vector             as V
import qualified Validation              as Val

import           Database.Bolty
import           Database.Bolty.Internal (PreBeginUnavailable(..), parseRoutingTable)
import           Database.Bolty.Pool     (catchConnectFailure, clampInitialDelay,
                                          computeMaxLifetimeNs, firePoolEventTo, isConnectionError,
                                          nextRetryDelay)
import           Database.Bolty.Routing  (computeExpiresAtNs, isTableFresh, parseAddress,
                                          seedAddress)
import           Database.Bolty.Session  (getBookmarks, newBookmarkManager, updateBookmark)


poolRoutingSpec :: TopSpec
poolRoutingSpec = do
  poolConfigAndEventsTests
  retryAndErrorTests
  routingPureTests
  bookmarkAndSessionConfigTests


poolConfigAndEventsTests :: TopSpec
poolConfigAndEventsTests = describe "Pool config, lifetime math & event wrappers" $ do
  it "defaultPoolConfig has expected defaults" $ do
    let pc = defaultPoolConfig
    maxConnections pc     `shouldBe` 10
    idleTimeout pc        `shouldBe` 60
    maxPingRetries pc     `shouldBe` 1
    fetchSize pc          `shouldBe` 1000
    maxLifetime pc        `shouldBe` 3600
    validationStrategy pc `shouldBe` PingIfIdle 30
    case poolEventLogger pc of
      Nothing -> pure ()
      Just _  -> expectationFailure "Expected poolEventLogger Nothing"

  it "computeMaxLifetimeNs caps by 2 * serverHint, disables <= 0 / NaN / Inf, and clamps huge finite values" $ do
    computeMaxLifetimeNs 3600 Nothing       `shouldBe` 3_600_000_000_000
    computeMaxLifetimeNs 3600 (Just 1800)   `shouldBe` 3_600_000_000_000
    computeMaxLifetimeNs 3600 (Just 600)    `shouldBe` 1_200_000_000_000
    computeMaxLifetimeNs 3600 (Just 7200)   `shouldBe` 3_600_000_000_000
    computeMaxLifetimeNs 300  (Just 7200)   `shouldBe`   300_000_000_000
    computeMaxLifetimeNs 300  (Just 0)      `shouldBe`   300_000_000_000
    computeMaxLifetimeNs 300  (Just (-10))  `shouldBe`   300_000_000_000
    computeMaxLifetimeNs 0          Nothing `shouldBe` 0
    computeMaxLifetimeNs (-5)       Nothing `shouldBe` 0
    computeMaxLifetimeNs (0 / 0)    Nothing `shouldBe` 0
    computeMaxLifetimeNs (1 / 0)    Nothing `shouldBe` 0
    computeMaxLifetimeNs ((-1) / 0) Nothing `shouldBe` 0
    computeMaxLifetimeNs 0        (Just 60) `shouldBe` 0
    computeMaxLifetimeNs 1e-10      Nothing `shouldBe` 1
    computeMaxLifetimeNs 1e30       Nothing `shouldBe` maxBound

  it "firePoolEventTo delivers events, swallows sync callback errors, and propagates async exceptions" $ liftIO $ do
    firePoolEventTo Nothing PoolLifetimeRecycle
    ref <- newIORef ([] :: [String])
    let logger ev = modifyIORef ref (show ev :)
    firePoolEventTo (Just logger) PoolLifetimeRecycle
    firePoolEventTo (Just logger) PoolValidationFailed
    firePoolEventTo (Just logger) PoolRetriesExhausted
    events <- readIORef ref
    reverse events `shouldBe` ["PoolLifetimeRecycle", "PoolValidationFailed", "PoolRetriesExhausted"]

    firePoolEventTo (Just (\_ -> throwIO (userError "cb-boom"))) PoolLifetimeRecycle
    caught <- try @SomeException $ firePoolEventTo (Just (\_ -> throwIO UserInterrupt)) PoolLifetimeRecycle
    case caught of
      Left e | Just UserInterrupt <- fromException e -> pure ()
      other -> expectationFailure $ "Expected UserInterrupt, got: " <> show other

  it "catchConnectFailure fires PoolConnectFailed on sync errors, skips on success/async, and rethrows" $ liftIO $ do
    v <- catchConnectFailure (pure (99 :: Int)) Nothing
    v `shouldBe` 99
    ref <- newIORef (Nothing :: Maybe String)
    let logger (PoolConnectFailed e) = writeIORef ref (Just (show e))
        logger _                     = pure ()
    v2 <- catchConnectFailure (pure (100 :: Int)) (Just logger)
    v2 `shouldBe` 100
    readIORef ref >>= (`shouldBe` Nothing)
    r1 <- try @SomeException $ catchConnectFailure (throwIO (userError "tcp refused") :: IO Int) (Just logger)
    case r1 of
      Left e  -> show e `shouldBe` "user error (tcp refused)"
      Right _ -> expectationFailure "Expected rethrow"
    readIORef ref >>= (`shouldBe` Just "user error (tcp refused)")

    writeIORef ref Nothing
    r2 <- try @SomeException $ catchConnectFailure (throwIO UserInterrupt :: IO Int) (Just logger)
    case r2 of
      Left e | Just UserInterrupt <- fromException e -> pure ()
      other -> expectationFailure $ "Expected UserInterrupt, got: " <> show other
    readIORef ref >>= (`shouldBe` Nothing)

    r3 <- try @SomeException $
      catchConnectFailure (throwIO (userError "orig") :: IO Int) (Just (\_ -> throwIO (userError "cb")))
    case r3 of
      Left e  -> show e `shouldBe` "user error (orig)"
      Right _ -> expectationFailure "Expected original error"
    r4 <- try @SomeException $
      catchConnectFailure (throwIO (userError "orig") :: IO Int) (Just (\_ -> throwIO UserInterrupt))
    case r4 of
      Left e | Just UserInterrupt <- fromException e -> pure ()
      other -> expectationFailure $ "Expected UserInterrupt, got: " <> show other


retryAndErrorTests :: TopSpec
retryAndErrorTests = describe "Retry logic, backoff clamping & error classification" $ do
  it "defaultRetryConfig has expected values and backoff helpers clamp without Int overflow" $ do
    maxRetries defaultRetryConfig   `shouldBe` 5
    initialDelay defaultRetryConfig `shouldBe` 200_000
    maxDelay defaultRetryConfig     `shouldBe` 5_000_000

    clampInitialDelay (RetryConfig 5 10_000_000 5_000_000) `shouldBe` 5_000_000
    clampInitialDelay (RetryConfig 5 (-100) 5_000_000)     `shouldBe` 0
    clampInitialDelay (RetryConfig 5 200_000 (-5))         `shouldBe` 0
    nextRetryDelay 5_000_000 200_000                       `shouldBe` 400_000
    nextRetryDelay 5_000_000 3_000_000                     `shouldBe` 5_000_000
    nextRetryDelay (maxBound :: Int) (maxBound :: Int)     `shouldBe` (maxBound :: Int)
    nextRetryDelay (maxBound :: Int) ((maxBound :: Int) `div` 2) `shouldBe` ((maxBound :: Int) - 1)
    nextRetryDelay (maxBound :: Int) ((maxBound :: Int) `div` 2 + 1) `shouldBe` (maxBound :: Int)

  it "isTransient, isRoutingError, isConnectionError, and isRetryableException classify Bolt errors accurately" $ do
    isTransient (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" "deadlock") `shouldBe` True
    isTransient (ResponseErrorFailure "Neo.TransientError.General.DatabaseUnavailable" "stopped")   `shouldBe` True
    isTransient (ResponseErrorFailure "Neo.TransientError.Transaction.Terminated" "killed")         `shouldBe` False
    isTransient (ResponseErrorFailure "Neo.TransientError.Transaction.LockClientStopped" "timeout") `shouldBe` False
    isTransient (RoutingTableError "stale")                                                         `shouldBe` True
    isTransient (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" "bad")                `shouldBe` False
    isTransient ResetFailed                                                                         `shouldBe` False
    isTransient AuthentificationFailed                                                              `shouldBe` False

    isRoutingError (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" "not leader")               `shouldBe` True
    isRoutingError (ResponseErrorFailure "Neo.ClientError.General.ForbiddenOnReadOnlyDatabase" "ro")      `shouldBe` True
    isRoutingError (ResponseErrorFailure "Neo.TransientError.General.DatabaseUnavailable" "stopped")      `shouldBe` True
    isRoutingError (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" "deadlock")    `shouldBe` False
    isRoutingError (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" "bad")                   `shouldBe` False
    isRoutingError ResetFailed                                                                            `shouldBe` False

    isConnectionError (toException (userError "Connection reset by peer" :: IOException)) `shouldBe` True
    isConnectionError (toException (TimeOut "receiving 2 bytes"))                         `shouldBe` True
    isConnectionError (toException ThreadKilled)                                          `shouldBe` False
    isConnectionError (toException AuthentificationFailed)                                `shouldBe` False
    isConnectionError (toException ResetFailed)                                           `shouldBe` False
    isConnectionError (toException (CannotReadResponse UnexpectedEOF))                    `shouldBe` False
    isConnectionError (toException ResponseErrorRecords)                                  `shouldBe` False

    -- Unified isRetryableException
    isRetryableException (toException (userError "ECONNREFUSED" :: IOException))                       `shouldBe` True
    isRetryableException (toException (TimeOut "connecting"))                                          `shouldBe` True
    isRetryableException (toException ResetFailed)                                                     `shouldBe` True
    isRetryableException (toException (RoutingTableError "stale"))                                     `shouldBe` True
    isRetryableException (toException (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" "dl")) `shouldBe` True
    isRetryableException (toException (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" "ro")) `shouldBe` True
    isRetryableException (toException (PreBeginUnavailable (toException (userError "eof" :: IOException)))) `shouldBe` True
    isRetryableException (toException ThreadKilled)                                                    `shouldBe` False
    isRetryableException (toException UserInterrupt)                                                   `shouldBe` False
    isRetryableException (toException AuthentificationFailed)                                          `shouldBe` False
    isRetryableException (toException (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" "bad")) `shouldBe` False
    isRetryableException (toException (ResponseErrorFailure "Neo.TransientError.Transaction.Terminated" "killed")) `shouldBe` False
    isRetryableException (toException (ResponseErrorFailure "Neo.TransientError.Transaction.LockClientStopped" "t")) `shouldBe` False


routingPureTests :: TopSpec
routingPureTests = describe "Routing table parsing, parseAddress & seedAddress" $ do
  it "parseRoutingTable parses multi-role tables and rejects missing rt/servers" $ do
    let meta = HM.singleton "rt" $ PsDictionary $ HM.fromList
          [ ("ttl", PsInteger 300)
          , ("db", PsString "neo4j")
          , ("servers", PsList $ V.fromList
              [ PsDictionary $ HM.fromList
                  [ ("role", PsString "ROUTE")
                  , ("addresses", PsList $ V.fromList [PsString "r1:7687", PsString "r2:7687"])
                  ]
              , PsDictionary $ HM.fromList
                  [ ("role", PsString "READ"), ("addresses", PsList $ V.singleton (PsString "rd1:7687")) ]
              , PsDictionary $ HM.fromList
                  [ ("role", PsString "WRITE"), ("addresses", PsList $ V.singleton (PsString "wr1:7687")) ]
              ])
          ]
    case parseRoutingTable meta of
      Right RoutingTable{ttl, db, routers, readers, writers} -> do
        ttl     `shouldBe` 300
        db      `shouldBe` "neo4j"
        routers `shouldBe` V.fromList ["r1:7687", "r2:7687"]
        readers `shouldBe` V.singleton "rd1:7687"
        writers `shouldBe` V.singleton "wr1:7687"
      Left e -> expectationFailure (T.unpack e)

    case parseRoutingTable (HM.singleton "other" (PsString "v")) of
      Left _  -> pure ()
      Right _ -> expectationFailure "expected failure for missing rt"
    case parseRoutingTable (HM.singleton "rt" (PsDictionary (HM.singleton "ttl" (PsInteger 300)))) of
      Left _  -> pure ()
      Right _ -> expectationFailure "expected failure for missing servers"

  it "parseAddress parses IPv4/host/IPv6 and rejects invalid/out-of-range/whitespace ports" $ do
    parseAddress "localhost:7687"      `shouldBe` ("localhost", 7687)
    parseAddress "db.example.com:9999" `shouldBe` ("db.example.com", 9999)
    parseAddress "localhost"           `shouldBe` ("localhost", 7687)
    parseAddress "localhost:abc"       `shouldBe` ("localhost", 7687)
    parseAddress "host:0"              `shouldBe` ("host", 7687)
    parseAddress "host:-1"             `shouldBe` ("host", 7687)
    parseAddress "host:65536"          `shouldBe` ("host", 7687)
    parseAddress "host:70000"          `shouldBe` ("host", 7687)
    parseAddress "host: 7688"          `shouldBe` ("host", 7687)
    parseAddress "host:+7688"          `shouldBe` ("host", 7687)
    parseAddress "host:7688 "          `shouldBe` ("host", 7687)
    parseAddress "host:7688x"          `shouldBe` ("host", 7687)
    parseAddress "host:"               `shouldBe` ("host", 7687)
    parseAddress "[::1"                `shouldBe` ("[::1", 7687)
    parseAddress "[::1]:7687"          `shouldBe` ("::1", 7687)
    parseAddress "[::1]:65535"         `shouldBe` ("::1", 65535)
    parseAddress "[::1]"               `shouldBe` ("::1", 7687)
    parseAddress "[::1]:-1"            `shouldBe` ("::1", 7687)
    parseAddress "[::1]:70000"         `shouldBe` ("::1", 7687)
    parseAddress "[2001:db8::1]:7688"  `shouldBe` ("2001:db8::1", 7688)

  it "seedAddress brackets IPv6 hosts and round-trips through parseAddress" $ do
    let mkVc h p = case validateConfig (def { host = h, port = p, use_tls = False }) of
          Val.Success vc -> vc
          Val.Failure e  -> error (show e)
    seedAddress (mkVc "127.0.0.1" 7687)                  `shouldBe` "127.0.0.1:7687"
    seedAddress (mkVc "::1" 7688)                        `shouldBe` "[::1]:7688"
    parseAddress (seedAddress (mkVc "::1" 7688))         `shouldBe` ("::1", 7688)
    parseAddress (seedAddress (mkVc "2001:db8::1" 9999)) `shouldBe` ("2001:db8::1", 9999)

  it "defaultRoutingPoolConfig has expected defaults and TTL/refreshBuffer arithmetic is overflow-safe" $ do
    refreshBuffer defaultRoutingPoolConfig `shouldBe` 10
    routingDb defaultRoutingPoolConfig     `shouldBe` Nothing
    maxConnections (poolConfig defaultRoutingPoolConfig) `shouldBe` 10
    computeExpiresAtNs 1000 0              `shouldBe` 1000
    computeExpiresAtNs 1000 (-5)           `shouldBe` 1000
    computeExpiresAtNs 1000 maxBound       `shouldBe` maxBound
    isTableFresh 1000 (-5) 2000            `shouldBe` True
    isTableFresh 1000 maxBound maxBound    `shouldBe` False
    isTableFresh 1000 10 (1000 + 20_000_000_000) `shouldBe` True
    isTableFresh 1000 10 (1000 + 10_000_000_000) `shouldBe` False


bookmarkAndSessionConfigTests :: TopSpec
bookmarkAndSessionConfigTests = describe "BookmarkManager & SessionConfig" $ do
  it "BookmarkManager initializes and replaces bookmarks on updateBookmark" $ liftIO $ do
    bm0 <- newBookmarkManager []
    getBookmarks bm0 >>= (`shouldBe` [])
    updateBookmark bm0 "bm1"
    updateBookmark bm0 "bm2"
    getBookmarks bm0 >>= (`shouldBe` ["bm2"])

    bm1 <- newBookmarkManager ["old1", "old2"]
    getBookmarks bm1 >>= (`shouldBe` ["old1", "old2"])
    updateBookmark bm1 "new1"
    getBookmarks bm1 >>= (`shouldBe` ["new1"])

  it "defaultSessionConfig has Nothing database and empty bookmarks" $ do
    database defaultSessionConfig         `shouldBe` Nothing
    sessionBookmarks defaultSessionConfig `shouldBe` []
