module Test.Bolty.PoolRoutingSessionWireSpec
  ( poolRoutingSessionWireSpec
  ) where

import           Test.Sandwich

import           Control.Concurrent                (forkIO, newEmptyMVar, putMVar, takeMVar,
                                                    threadDelay, tryPutMVar, tryTakeMVar)
import           Control.Exception                 (IOException, SomeException, bracket,
                                                    fromException, throwIO, try)
import           Control.Monad                     (void)
import           Control.Monad.IO.Class            (liftIO)
import qualified Data.ByteString                   as BS
import           Data.Default                      (def)
import qualified Data.HashMap.Lazy                 as H
import           Data.IORef                        (atomicModifyIORef', newIORef, readIORef, writeIORef)
import qualified Data.Text                         as T
import qualified Data.Vector                       as V
import           Data.Word                         (Word16)
import           GHC.Clock                         (getMonotonicTimeNSec)
import qualified System.Timeout                    as Timeout
import qualified Validation                        as Val

import           Data.PackStream.Ps                (Ps(..))
import           Database.Bolty hiding             (Error)
import           Database.Bolty.Connection.Type    (Error(..))
import qualified Database.Bolty.Connection.Type    as CT
import           Database.Bolty.Message.Response   (Response(..))
import qualified Database.Bolty.Message.Response   as Resp
import           Database.Bolty.Routing            (getRoutingTable)

import           Test.Bolty.MockServer             (MockReply(..), MockServerOpts(..), defaultMockOpts,
                                                    mkLoopbackConfig, mkRoutingTableResp,
                                                    withMockBoltServer, withMockBoltServerCustom,
                                                    withMockBoltServerMsg,
                                                    withMockBoltServerOnGoodbye, withRefusingPort)


poolRoutingSessionWireSpec :: TopSpec
poolRoutingSessionWireSpec = do
  poolWireTests
  routingWireTests
  sessionWireTests


-- ---------------------------------------------------------------------------
-- Pool runtime lifecycle tests
-- ---------------------------------------------------------------------------

poolWireTests :: TopSpec
poolWireTests = describe "BoltPool runtime lifecycle (mock TCP)" $ do
  it "createPool rejects invalid fetchSize, maxConnections, and idleTimeout, and handles short server idle hints" $ liftIO $ do
    vc <- mkLoopbackConfig 7687 2000 Nothing
    let expectBad pc = try @Error (createPool vc pc) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          Left other  -> expectationFailure (show other)
          Right pool  -> destroyPool pool >> expectationFailure "Expected WrongMessageFormat"
    expectBad (defaultPoolConfig { fetchSize = 0 })
    expectBad (defaultPoolConfig { fetchSize = -2 })
    expectBad (defaultPoolConfig { maxConnections = 0 })
    expectBad (defaultPoolConfig { maxConnections = -1 })
    expectBad (defaultPoolConfig { idleTimeout = 0 })
    expectBad (defaultPoolConfig { idleTimeout = -5 })
    expectBad (defaultPoolConfig { idleTimeout = 0 / 0 })

    -- Short server idle hint (<= 5s) clamps effectiveIdle safely to >= 1s instead of crashing Pool.newPool
    let shortHint = H.singleton "hints" (PsDictionary (H.singleton "connection.recv_timeout_seconds" (PsInteger 3)))
    withMockBoltServer (\t -> pure $ Just $ RSuccess (if t == 0x01 then shortHint else H.empty)) $ \port -> do
      vcShortHint <- mkLoopbackConfig port 2000 Nothing
      bracket (createPool vcShortHint (defaultPoolConfig { validationStrategy = NeverPing })) destroyPool $ \pool ->
        withConnection pool (\_ -> pure ())

  it "PoolValidationFailed and PoolRetriesExhausted fire when RESET pings fail" $ liftIO $ do
    eventsRef <- newIORef ([] :: [String])
    let evTag (PoolConnectFailed _) = "ConnectFailed"
        evTag PoolValidationFailed  = "ValidationFailed"
        evTag PoolLifetimeRecycle   = "LifetimeRecycle"
        evTag PoolRetriesExhausted  = "RetriesExhausted"
        evLogger ev = atomicModifyIORef' eventsRef (\xs -> (xs <> [evTag ev], ()))
        handler 0x0F = pure (Just (RFailure (Resp.Failure "Neo.TransientError.General.Unavailable" "ping fail")))
        handler _    = pure (Just (RSuccess H.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig { validationStrategy = AlwaysPing, maxPingRetries = 1, poolEventLogger = Just evLogger }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        try @SomeException (withConnection pool (\_ -> pure ())) >>= \case
          Left _  -> pure ()
          Right _ -> expectationFailure "Expected checkout failure"
        readIORef eventsRef >>= (`shouldBe` ["ValidationFailed", "ValidationFailed", "RetriesExhausted"])

  it "maxLifetime recycles aged connections, fires PoolLifetimeRecycle, and updates poolCounters" $ liftIO $ do
    eventsRef <- newIORef ([] :: [String])
    hellosRef <- newIORef (0 :: Int)
    let evLogger PoolLifetimeRecycle = atomicModifyIORef' eventsRef (\xs -> (xs <> ["LifetimeRecycle"], ()))
        evLogger _                   = pure ()
        handler 0x01 = atomicModifyIORef' hellosRef (\n -> (n + 1, ())) >> pure (Just (RSuccess H.empty))
        handler _    = pure (Just (RSuccess H.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig
            { validationStrategy = NeverPing
            , maxLifetime        = 0.15  -- 150 ms
            , poolEventLogger    = Just evLogger
            }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        withConnection pool $ \_ -> do
          cs <- poolCounters pool
          pcActive cs `shouldBe` 1
        hellos1 <- readIORef hellosRef
        threadDelay 220_000  -- exceed 150ms maxLifetime
        withConnection pool (\_ -> pure ())
        hellos2 <- readIORef hellosRef
        (hellos2 > hellos1) `shouldBe` True
        evs <- readIORef eventsRef
        (not (null evs)) `shouldBe` True
        csFinal <- poolCounters pool
        pcActive csFinal `shouldBe` 0
        pcTotalAcqs csFinal `shouldBe` 2

  it "PingIfIdle skips RESET when recently active and sends RESET once idle exceeds threshold" $ liftIO $ do
    resetsRef <- newIORef (0 :: Int)
    let handler 0x0F = atomicModifyIORef' resetsRef (\n -> (n + 1, ())) >> pure (Just (RSuccess H.empty))
        handler _    = pure (Just (RSuccess H.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig { validationStrategy = PingIfIdle 1 }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        withConnection pool (\_ -> pure ())
        writeIORef resetsRef 0
        -- Immediate re-checkout: idle < 1s -> no RESET
        withConnection pool (\_ -> pure ())
        readIORef resetsRef >>= (`shouldBe` 0)
        -- Sleep past threshold -> RESET sent
        threadDelay 1_100_000
        withConnection pool (\_ -> pure ())
        readIORef resetsRef >>= (`shouldBe` 1)

  it "withConnection retries once on dead connection (canRetryDead) and returns Ready conn on non-connection errors" $ liftIO $ do
    helloCountRef <- newIORef (0 :: Int)
    actionCallsRef <- newIORef (0 :: Int)
    let handler 0x01 = atomicModifyIORef' helloCountRef (\n -> (n + 1, ())) >> pure (Just (RSuccess H.empty))
        handler _    = pure (Just (RSuccess H.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig { validationStrategy = NeverPing }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        -- 1. First attempt throws connection error -> retried once on fresh connection
        v1 <- withConnection pool $ \_ -> do
          n <- atomicModifyIORef' actionCallsRef (\c -> (c + 1, c + 1))
          if n == 1
            then throwIO (TimeOut "simulated dead socket")
            else pure (42 :: Int)
        v1 `shouldBe` 42
        readIORef actionCallsRef >>= (`shouldBe` 2)

        -- 2. Non-connection error (Cypher syntax error) returns healthy Ready connection for reuse
        hellosBefore <- readIORef helloCountRef
        try @CT.Error @() (withConnection pool (\_ -> throwIO (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" "bad"))) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure (show other)
        v2 <- withConnection pool (\_ -> pure (7 :: Int))
        v2 `shouldBe` 7
        readIORef helloCountRef >>= (`shouldBe` hellosBefore)

  it "withTransaction' and withReadTransaction' recover stale BEGIN, reuse rolled-back conn, fail fast on NotALeader, and do not retry COMMIT timeout" $ liftIO $ do
    beginCountRef <- newIORef (0 :: Int)
    beginModeRef  <- newIORef (Nothing :: Maybe Ps)
    actionCountRef <- newIORef (0 :: Int)
    helloCountRef <- newIORef (0 :: Int)
    modeRef <- newIORef ("normal" :: String)
    let handler (0x01, _) = atomicModifyIORef' helloCountRef (\n -> (n + 1, ())) >> pure (Just (RSuccess H.empty))
        handler (0x11, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> writeIORef beginModeRef (H.lookup "mode" m)
            _                     -> pure ()
          m <- readIORef modeRef
          if m == "drop-first-begin"
            then do
              n <- atomicModifyIORef' beginCountRef (\c -> (c + 1, c + 1))
              if n == 1 then pure Nothing else pure (Just (RSuccess H.empty))
            else pure (Just (RSuccess H.empty))
        handler (0x12, _) = do
          m <- readIORef modeRef
          case m of
            "stall-commit"  -> threadDelay 5_000_000 >> pure (Just (RSuccess H.empty))
            "not-a-leader"  -> pure (Just (RFailure (Resp.Failure "Neo.ClientError.Cluster.NotALeader" "ro")))
            _               -> pure (Just (RSuccess H.empty))
        handler _ = pure (Just (RSuccess H.empty))
    withMockBoltServerMsg handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig
            { validationStrategy = NeverPing
            , retryConfig        = RetryConfig 3 10_000 50_000
            }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        withConnection pool (\_ -> pure ())
        -- Stale idle BEGIN recovery on withTransaction'
        writeIORef modeRef "drop-first-begin"
        val <- withTransaction' pool (\_ -> atomicModifyIORef' actionCountRef (\c -> (c + 1, ())) >> pure (99 :: Int))
        val `shouldBe` 99
        readIORef beginCountRef >>= (`shouldBe` 2)
        readIORef actionCountRef >>= (`shouldBe` 1)

        -- withReadTransaction' sends mode="r" and recovers stale BEGIN
        writeIORef beginCountRef 0
        rVal <- withReadTransaction' pool (\_ -> pure (17 :: Int))
        rVal `shouldBe` 17
        readIORef beginCountRef >>= (`shouldBe` 2)
        readIORef beginModeRef >>= (`shouldBe` Just (PsString "r"))

        -- Clean rollback returns Ready conn to pool (0 new HELLOs)
        writeIORef modeRef "normal"
        hellosBefore <- readIORef helloCountRef
        try @IOException (withTransaction' pool (\_ -> throwIO (userError "domain rollback"))) >>= \case
          Left _  -> pure ()
          Right _ -> expectationFailure "Expected userError"
        val2 <- withTransaction' pool (\_ -> pure (123 :: Int))
        val2 `shouldBe` 123
        readIORef helloCountRef >>= (`shouldBe` hellosBefore)

        -- Direct pool must fail fast on non-transient NotALeader (1 attempt, no retries)
        writeIORef actionCountRef 0
        writeIORef modeRef "not-a-leader"
        try @Error (withTransaction' pool (\_ -> atomicModifyIORef' actionCountRef (\c -> (c + 1, ())) >> pure ())) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
          other -> expectationFailure (show other)
        readIORef actionCountRef >>= (`shouldBe` 1)

      -- Dedicated short-timeout pool for COMMIT timeout non-retry check
      vcShort <- mkLoopbackConfig port 200 Nothing
      bracket (createPool vcShort pc) destroyPool $ \poolShort -> do
        writeIORef actionCountRef 0
        writeIORef modeRef "stall-commit"
        try @Error (withTransaction' poolShort (\_ -> atomicModifyIORef' actionCountRef (\c -> (c + 1, ())) >> pure ())) >>= \case
          Left (TimeOut _) -> pure ()
          other -> expectationFailure (show other)
        readIORef actionCountRef >>= (`shouldBe` 1)

  it "destroyed BoltPool fails fast on checkout and destroys in-flight connections on release" $ liftIO $ do
    goodbyeVar <- newEmptyMVar
    withMockBoltServerOnGoodbye (putMVar goodbyeVar ()) (\_ -> pure (Just (RSuccess H.empty))) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (createPool vc (defaultPoolConfig { validationStrategy = NeverPing })) destroyPool $ \pool -> do
        -- Deterministically wait for createPool's initial probe GOODBYE
        Timeout.timeout 2_000_000 (takeMVar goodbyeVar) >>= (`shouldBe` Just ())
        bracket (acquireConnection pool) releaseConnection $ \coc -> do
          destroyPool pool
          try @CT.Error (withConnection pool (\_ -> pure ())) >>= \case
            Left (InvalidState CT.Disconnected _) -> pure ()
            other -> expectationFailure (show other)
          try @CT.Error (acquireConnection pool) >>= \case
            Left (InvalidState CT.Disconnected _) -> pure ()
            Left other -> expectationFailure (show other)
            Right coc2 -> releaseConnectionOnError coc2 >> expectationFailure "Expected failure"
          -- Synchronize with mock server via RESET ping to prove in-flight connection is still open
          ping (cocConnection coc) >>= (`shouldBe` True)
          tryTakeMVar goodbyeVar >>= (`shouldBe` Nothing)
        -- Exiting inner bracket ran releaseConnection coc, which must destroy the connection
        Timeout.timeout 2_000_000 (takeMVar goodbyeVar) >>= (`shouldBe` Just ())

    -- Blocked waiter on maxConnections=1 fails fast after destroyPool without dialing a throwaway connection
    hellosRef <- newIORef (0 :: Int)
    let countHello 0x01 = atomicModifyIORef' hellosRef (\c -> (c + 1, ())) >> pure (Just (RSuccess H.empty))
        countHello _    = pure (Just (RSuccess H.empty))
    withMockBoltServer countHello $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (createPool vc (defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing })) destroyPool $ \pool -> do
        waiterDone <- newEmptyMVar
        hellosBefore <- bracket (acquireConnection pool) releaseConnection $ \_coc -> do
          hb <- readIORef hellosRef
          _ <- forkIO $ do
            r <- try @SomeException (withConnection pool (\_ -> pure ()))
            putMVar waiterDone r
          threadDelay 50_000
          destroyPool pool
          pure hb
        Timeout.timeout 2_000_000 (takeMVar waiterDone) >>= \case
          Just (Left e) | Just (InvalidState CT.Disconnected _) <- fromException @CT.Error e -> pure ()
          other -> expectationFailure $ "Expected InvalidState Disconnected, got: " <> show other
        readIORef hellosRef >>= (`shouldBe` hellosBefore)


-- ---------------------------------------------------------------------------
-- RoutingPool runtime tests
-- ---------------------------------------------------------------------------

routingWireTests :: TopSpec
routingWireTests = describe "RoutingPool runtime behaviors (mock TCP)" $ do
  it "getRoutingTable throws RoutingTableError on malformed ROUTE RSuccess" $ liftIO $ do
    let handler 0x66 = pure (Just (RSuccess (H.singleton "not_rt" (PsString "bad"))))
        handler _    = pure (Just (RSuccess H.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn ->
        try @Error (getRoutingTable conn Nothing) >>= \case
          Left (RoutingTableError _) -> pure ()
          other -> expectationFailure (show other)

  it "destroyed RoutingPool fails fast with non-transient InvalidState Disconnected and no re-dial" $ liftIO $ do
    routeCallsRef <- newIORef (0 :: Int)
    withMockBoltServer (\tag -> case tag of
        0x66 -> atomicModifyIORef' routeCallsRef (\n -> (n + 1, ())) >>
                pure (Just (mkRoutingTableResp 300 ["127.0.0.1:7687"] ["127.0.0.1:7687"] ["127.0.0.1:7687"]))
        _    -> pure (Just (RSuccess H.empty))
      ) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      rp <- createRoutingPool vc defaultRoutingPoolConfig
      destroyRoutingPool rp
      t0 <- getMonotonicTimeNSec
      res <- try @Error (withRoutingTransaction rp ReadAccess (\_ -> pure ()))
      t1 <- getMonotonicTimeNSec
      readIORef routeCallsRef >>= (`shouldBe` 1)
      case res of
        Left err@(InvalidState CT.Disconnected _) -> do
          isTransient err `shouldBe` False
          ((t1 - t0) < 500_000_000) `shouldBe` True
        other -> expectationFailure (show other)

  it "RoutingPool fails over on sole-writer crash, NotALeader, ForbiddenOnReadOnlyDatabase, and DatabaseUnavailable" $ liftIO $ do
    -- Healthy new writer
    withMockBoltServer (\_ -> pure (Just (RSuccess H.empty))) $ \healthyWriterPort -> do
      let healthyAddr = "127.0.0.1:" <> T.pack (show healthyWriterPort)

      -- Case A: sole writer crashes (refuses connections) within TTL -> invalidate & refresh to healthyWriter
      withRefusingPort $ \deadPort -> do
        let deadAddr = "127.0.0.1:" <> T.pack (show deadPort)
        routeCallsRef <- newIORef (0 :: Int)
        let routerHandler 0x66 = do
              n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
              pure $ Just $ mkRoutingTableResp 300 [if n == 1 then deadAddr else healthyAddr] [] [if n == 1 then deadAddr else healthyAddr]
            routerHandler _ = pure (Just (RSuccess H.empty))
        withMockBoltServer routerHandler $ \routerPort -> do
          vc <- mkLoopbackConfig routerPort 1000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { retryConfig = RetryConfig 2 10_000 50_000 } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            v <- withRoutingTransaction rp WriteAccess (\_ -> pure (77 :: Int))
            v `shouldBe` 77
            readIORef routeCallsRef >>= (`shouldBe` 2)

      -- Case B: old writer returns NotALeader / ForbiddenOnReadOnlyDatabase / DatabaseUnavailable -> invalidates & fails over
      mapM_ (\errCode -> do
          let staleWriterHandler 0x12 = pure $ Just $ RFailure (Resp.Failure errCode "routing error")
              staleWriterHandler _    = pure (Just (RSuccess H.empty))
          withMockBoltServer staleWriterHandler $ \stalePort -> do
            let staleAddr = "127.0.0.1:" <> T.pack (show stalePort)
            routeCallsRef <- newIORef (0 :: Int)
            let routerHandler 0x66 = do
                  n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
                  let w = if n == 1 then staleAddr else healthyAddr
                  pure $ Just $ mkRoutingTableResp 300 [w] [w] [w]
                routerHandler _ = pure (Just (RSuccess H.empty))
            withMockBoltServer routerHandler $ \routerPort -> do
              vc <- mkLoopbackConfig routerPort 1000 Nothing
              let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { retryConfig = RetryConfig 2 5_000 20_000 } }
              bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
                v <- withRoutingTransaction rp WriteAccess (\_ -> pure (88 :: Int))
                v `shouldBe` 88
                readIORef routeCallsRef >>= (`shouldBe` 2)
        )
        [ "Neo.ClientError.Cluster.NotALeader"
        , "Neo.ClientError.General.ForbiddenOnReadOnlyDatabase"
        , "Neo.TransientError.General.DatabaseUnavailable"
        ]

  it "withRoutingConnection & acquireRoutingConnection fail over across round-robin peers, aggregate routingPoolCounters, and reject empty roles" $ liftIO $ do
    withMockBoltServer (\_ -> pure (Just (RSuccess H.empty))) $ \readerPort ->
      withRefusingPort $ \deadPort -> do
        let readerAddr = "127.0.0.1:" <> T.pack (show readerPort)
            deadAddr   = "127.0.0.1:" <> T.pack (show deadPort)
        -- Table has [deadAddr, readerAddr] for READ, and empty WRITE list
        let routerHandler 0x66 = pure $ Just $ mkRoutingTableResp 300 [readerAddr] [deadAddr, readerAddr] []
            routerHandler _    = pure (Just (RSuccess H.empty))
        withMockBoltServer routerHandler $ \routerPort -> do
          vc <- mkLoopbackConfig routerPort 1000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            -- Round-robin failover on withRoutingConnection
            v <- withRoutingConnection rp ReadAccess $ \_ -> do
              cs <- routingPoolCounters rp
              pcActive cs `shouldBe` 1
              pure (11 :: Int)
            v `shouldBe` 11
            -- acquireRoutingConnection failover + manual release (2 calls ensure startIdx=0 deadAddr fails over)
            bracket (acquireRoutingConnection rp ReadAccess) releaseConnection (\_ -> pure ())
            bracket (acquireRoutingConnection rp ReadAccess) releaseConnection (\_ -> pure ())
            csAfter <- routingPoolCounters rp
            pcTotalAcqs csAfter `shouldBe` 3
            -- Empty WRITE role throws RoutingTableError
            try @Error (withRoutingConnection rp WriteAccess (\_ -> pure ())) >>= \case
              Left (RoutingTableError _) -> pure ()
              other -> expectationFailure (show other)

  it "TTL <= refreshBuffer triggers proactive routing table refresh, and invalidateRoutingTable retains known routers" $ liftIO $ do
    -- Proactive refresh when TTL (1s) <= refreshBuffer (10s)
    routeCallsRef <- newIORef (0 :: Int)
    withMockBoltServer (\_ -> pure (Just (RSuccess H.empty))) $ \workerPort -> do
      let workerAddr = "127.0.0.1:" <> T.pack (show workerPort)
      routerPortRef <- newIORef (0 :: Word16)
      let routerHandler 0x66 = do
            rp <- readIORef routerPortRef
            atomicModifyIORef' routeCallsRef (\n -> (n + 1, ()))
            pure $ Just $ mkRoutingTableResp 1 ["127.0.0.1:" <> T.pack (show rp)] [workerAddr] [workerAddr]
          routerHandler _ = pure (Just (RSuccess H.empty))
      withMockBoltServer routerHandler $ \routerPort -> do
        writeIORef routerPortRef routerPort
        vc <- mkLoopbackConfig routerPort 1000 Nothing
        let rpc = defaultRoutingPoolConfig { refreshBuffer = 10, poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
        bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
          withRoutingConnection rp ReadAccess (\_ -> pure ())
          -- Initial createRoutingPool (1) + proactive refresh on checkout since ttl=1 <= refreshBuffer=10 (2)
          calls <- readIORef routeCallsRef
          (calls >= 2) `shouldBe` True

    -- invalidateRoutingTable retains known routers after seed goes down
    withMockBoltServer (\_ -> pure (Just (RSuccess H.empty))) $ \writer2Port ->
      withRefusingPort $ \deadWriterPort -> do
        let deadWriterAddr = "127.0.0.1:" <> T.pack (show deadWriterPort)
            writer2Addr    = "127.0.0.1:" <> T.pack (show writer2Port)
        router2CallsRef <- newIORef (0 :: Int)
        let router2Handler 0x66 = atomicModifyIORef' router2CallsRef (\n -> (n + 1, ())) >>
                                  pure (Just (mkRoutingTableResp 300 [writer2Addr] [] [writer2Addr]))
            router2Handler _    = pure (Just (RSuccess H.empty))
        withMockBoltServer router2Handler $ \router2Port -> do
          let router2Addr = "127.0.0.1:" <> T.pack (show router2Port)
          bracket
            (withMockBoltServer (\tag -> case tag of
                0x66 -> pure $ Just $ mkRoutingTableResp 300 [router2Addr] [] [deadWriterAddr]
                _    -> pure (Just (RSuccess H.empty))
              ) $ \seedPort -> do
                vc <- mkLoopbackConfig seedPort 500 Nothing
                createRoutingPool vc (defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { retryConfig = RetryConfig 2 10_000 50_000 } }))
            destroyRoutingPool
            $ \rp -> do
              v <- withRoutingTransaction rp WriteAccess (\_ -> pure (88 :: Int))
              v `shouldBe` 88
              readIORef router2CallsRef >>= (`shouldBe` 1)

  it "tryRefreshFrom fails fast on fatal ROUTE error, forwards RoutingSpec context, and evicts removed server pools" $ liftIO $ do
    -- 1. Fatal non-transient ROUTE error fails fast without touching fallback router
    badCallsRef <- newIORef (0 :: Int)
    fbCallsRef  <- newIORef (0 :: Int)
    withMockBoltServer (\tag -> case tag of
        0x66 -> atomicModifyIORef' fbCallsRef (\n -> (n + 1, ())) >> pure (Just (mkRoutingTableResp 300 [] [] ["127.0.0.1:7687"]))
        _    -> pure (Just (RSuccess H.empty))
      ) $ \fbPort ->
      withMockBoltServer (\tag -> case tag of
          0x66 -> atomicModifyIORef' badCallsRef (\n -> (n + 1, ())) >>
                  pure (Just (RFailure (Resp.Failure "Neo.ClientError.Database.DatabaseNotFound" "missing")))
          _    -> pure (Just (RSuccess H.empty))
        ) $ \badPort -> do
        let badAddr = "127.0.0.1:" <> T.pack (show badPort)
            fbAddr  = "127.0.0.1:" <> T.pack (show fbPort)
        withMockBoltServer (\tag -> case tag of
            0x66 -> pure $ Just $ mkRoutingTableResp 300 [badAddr, fbAddr] [] [badAddr]
            _    -> pure (Just (RSuccess H.empty))
          ) $ \seedPort -> do
          vc <- mkLoopbackConfig seedPort 1000 Nothing
          let rpc = defaultRoutingPoolConfig { routingDb = Just "missing", poolConfig = defaultPoolConfig { retryConfig = RetryConfig 5 200_000 1_000_000 } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            invalidateRoutingTable rp
            try @Error (withRoutingTransaction rp WriteAccess (\_ -> pure ())) >>= \case
              Left (ResponseErrorFailure "Neo.ClientError.Database.DatabaseNotFound" _) -> pure ()
              other -> expectationFailure (show other)
            readIORef badCallsRef >>= (`shouldBe` 1)
            readIORef fbCallsRef  >>= (`shouldBe` 0)

    -- 1b. Fatal AuthentificationFailed & UnsupportedServerVersion fail fast without touching fallback router;
    --     transient handshake RFailure fails over to fallback router
    let checkFatalRouter :: MockServerOpts -> (Either Error () -> IO ()) -> IO ()
        checkFatalRouter opts expectErr = do
          fb2Calls <- newIORef (0 :: Int)
          withMockBoltServer (\t -> case t of
              0x66 -> atomicModifyIORef' fb2Calls (\n -> (n + 1, ())) >> pure (Just (mkRoutingTableResp 300 [] [] ["127.0.0.1:7687"]))
              _    -> pure (Just (RSuccess H.empty))
            ) $ \fb2Port ->
            withMockBoltServerCustom opts $ \bad2Port -> do
              let bad2Addr = "127.0.0.1:" <> T.pack (show bad2Port)
                  fb2Addr  = "127.0.0.1:" <> T.pack (show fb2Port)
              withMockBoltServer (\t -> case t of
                  0x66 -> pure $ Just $ mkRoutingTableResp 300 [bad2Addr, fb2Addr] [] [bad2Addr]
                  _    -> pure (Just (RSuccess H.empty))
                ) $ \seed2Port -> do
                vc <- mkLoopbackConfig seed2Port 1000 Nothing
                let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { retryConfig = RetryConfig 3 5_000 20_000 } }
                bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
                  invalidateRoutingTable rp
                  try @Error (withRoutingTransaction rp WriteAccess (\_ -> pure ())) >>= expectErr
                  readIORef fb2Calls >>= (`shouldBe` 0)

    checkFatalRouter
      (defaultMockOpts (\(t, _) -> pure $ MockSend [if t == 0x6A then RFailure (Resp.Failure "Neo.ClientError.Security.Unauthorized" "bad") else RSuccess H.empty]))
      (\case Left AuthentificationFailed -> pure (); other -> expectationFailure (show other))
    checkFatalRouter
      ((defaultMockOpts (\_ -> pure $ MockSend [RSuccess H.empty])) { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x00, 0x00] })
      (\case Left (UnsupportedServerVersion _) -> pure (); other -> expectationFailure (show other))

    -- Transient LOGON RFailure on router1 fails over to router2
    r2Hits <- newIORef (0 :: Int)
    withMockBoltServer (\_ -> pure (Just (RSuccess H.empty))) $ \wPort -> do
      let wAddr = "127.0.0.1:" <> T.pack (show wPort)
      withMockBoltServer (\t -> case t of
          0x66 -> atomicModifyIORef' r2Hits (\n -> (n + 1, ())) >> pure (Just (mkRoutingTableResp 300 [wAddr] [wAddr] [wAddr]))
          _    -> pure (Just (RSuccess H.empty))
        ) $ \r2Port ->
        withMockBoltServer (\t -> pure $ Just $ if t == 0x6A then RFailure (Resp.Failure "Neo.TransientError.General.DatabaseUnavailable" "restarting") else RSuccess H.empty) $ \r1Port -> do
          let r1Addr = "127.0.0.1:" <> T.pack (show r1Port)
              r2Addr = "127.0.0.1:" <> T.pack (show r2Port)
          withMockBoltServer (\t -> case t of
              0x66 -> pure $ Just $ mkRoutingTableResp 300 [r1Addr, r2Addr] [wAddr] [wAddr]
              _    -> pure (Just (RSuccess H.empty))
            ) $ \seed3Port -> do
            vc <- mkLoopbackConfig seed3Port 1000 Nothing
            bracket (createRoutingPool vc defaultRoutingPoolConfig) destroyRoutingPool $ \rp -> do
              invalidateRoutingTable rp
              withRoutingConnection rp WriteAccess (\_ -> pure ())
              readIORef r2Hits >>= (`shouldBe` 1)

    -- 2. Forwarding RoutingSpec context on HELLO and ROUTE (explicit address takes precedence)
    helloCtxRef <- newIORef (Nothing :: Maybe Ps)
    routeCtxRef <- newIORef (Nothing :: Maybe Ps)
    let ctxHandler (0x01, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> writeIORef helloCtxRef (H.lookup "routing" m)
            _                     -> pure ()
          pure (Just (RSuccess H.empty))
        ctxHandler (0x66, fs) = do
          writeIORef routeCtxRef (fs V.!? 0)
          pure $ Just $ mkRoutingTableResp 300 ["127.0.0.1:7687"] [] []
        ctxHandler _ = pure (Just (RSuccess H.empty))
    withMockBoltServerMsg ctxHandler $ \port -> do
      let params = H.fromList [("policy", "eu-west"), ("address", "spoofed:9999")]
          cfg = def { host = "127.0.0.1", port = port, use_tls = False, timeout = 2000
                    , routing = RoutingSpec "neo4j.example.com:7687" params }
      vc <- case validateConfig cfg of Val.Success v -> pure v; Val.Failure e -> fail (show e)
      bracket (createRoutingPool vc defaultRoutingPoolConfig) destroyRoutingPool (\_ -> pure ())
      let expectedCtx = Just $ PsDictionary $ H.fromList [("address", PsString "neo4j.example.com:7687"), ("policy", PsString "eu-west")]
      readIORef helloCtxRef >>= (`shouldBe` expectedCtx)
      readIORef routeCtxRef >>= (`shouldBe` expectedCtx)

    -- 3. Evicts and destroys pools for servers removed from refreshed routing table
    oldGoodbyeVar <- newEmptyMVar
    routeVersionRef <- newIORef (1 :: Int)
    withMockBoltServerOnGoodbye (void $ tryPutMVar oldGoodbyeVar ()) (\_ -> pure (Just (RSuccess H.empty))) $ \oldPort ->
      withMockBoltServer (\_ -> pure (Just (RSuccess H.empty))) $ \newPort -> do
        routerPortRef <- newIORef (0 :: Word16)
        let rHandler 0x66 = do
              rp <- readIORef routerPortRef
              ver <- readIORef routeVersionRef
              let w = "127.0.0.1:" <> T.pack (show (if ver == 1 then oldPort else newPort))
              pure $ Just $ mkRoutingTableResp 300 ["127.0.0.1:" <> T.pack (show rp)] [] [w]
            rHandler _ = pure (Just (RSuccess H.empty))
        withMockBoltServer rHandler $ \routerPort -> do
          writeIORef routerPortRef routerPort
          vc <- mkLoopbackConfig routerPort 2000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            withRoutingConnection rp WriteAccess (\_ -> pure ())
            writeIORef routeVersionRef 2
            invalidateRoutingTable rp
            withRoutingConnection rp WriteAccess (\_ -> pure ())
            Timeout.timeout 2_000_000 (takeMVar oldGoodbyeVar) >>= (`shouldBe` Just ())

  it "RoutingPool reuses cached table within TTL, unwraps PreBeginUnavailable on exhaustion, and does not retry COMMIT timeout" $ liftIO $ do
    -- 1. Cached table reuse when ttl (300s) > refreshBuffer (10s) -> only 1 ROUTE call
    routeCallsRef <- newIORef (0 :: Int)
    actionCallsRef <- newIORef (0 :: Int)
    stallCommitRef <- newIORef False
    let workerHandler 0x12 = do
          st <- readIORef stallCommitRef
          if st then threadDelay 5_000_000 >> pure (Just (RSuccess H.empty)) else pure (Just (RSuccess H.empty))
        workerHandler _ = pure (Just (RSuccess H.empty))
    withMockBoltServer workerHandler $ \workerPort -> do
      let workerAddr = "127.0.0.1:" <> T.pack (show workerPort)
      withMockBoltServer (\tag -> case tag of
          0x66 -> atomicModifyIORef' routeCallsRef (\n -> (n + 1, ())) >>
                  pure (Just (mkRoutingTableResp 300 [workerAddr] [workerAddr] [workerAddr]))
          _    -> pure (Just (RSuccess H.empty))
        ) $ \routerPort -> do
        vc <- mkLoopbackConfig routerPort 2000 Nothing
        let rpc = defaultRoutingPoolConfig { refreshBuffer = 10, poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 2 5_000 20_000 } }
        bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
          withRoutingConnection rp ReadAccess (\_ -> pure ())
          withRoutingConnection rp ReadAccess (\_ -> pure ())
          readIORef routeCallsRef >>= (`shouldBe` 1)

        -- Post-BEGIN COMMIT timeout must NOT re-execute user action (dedicated short-timeout pool)
        vcShort <- mkLoopbackConfig routerPort 200 Nothing
        bracket (createRoutingPool vcShort rpc) destroyRoutingPool $ \rpShort -> do
          writeIORef stallCommitRef True
          try @Error (withRoutingTransaction rpShort WriteAccess (\_ -> atomicModifyIORef' actionCallsRef (\c -> (c + 1, ())) >> pure ())) >>= \case
            Left (TimeOut _) -> pure ()
            other -> expectationFailure (show other)
          readIORef actionCallsRef >>= (`shouldBe` 1)

    -- 3. Concurrent invalidation mid-refresh re-fetches and commits new active addresses
    hitsARef <- newIORef (0 :: Int)
    hitsBRef <- newIORef (0 :: Int)
    let whenBegin ref 0x11 = atomicModifyIORef' ref (\c -> (c + 1, ()))
        whenBegin _   _    = pure ()
    withMockBoltServer (\t -> whenBegin hitsARef t >> pure (Just (RSuccess H.empty))) $ \portA ->
      withMockBoltServer (\t -> whenBegin hitsBRef t >> pure (Just (RSuccess H.empty))) $ \portB -> do
        let addrA = "127.0.0.1:" <> T.pack (show portA)
            addrB = "127.0.0.1:" <> T.pack (show portB)
        rpRef <- newIORef (Nothing :: Maybe RoutingPool)
        routerAddrRef <- newIORef ("" :: T.Text)
        raceRoutesRef <- newIORef (0 :: Int)
        let raceRouter 0x66 = do
              rAddr <- readIORef routerAddrRef
              n <- atomicModifyIORef' raceRoutesRef (\c -> (c + 1, c + 1))
              case n of
                1 -> pure $ Just $ mkRoutingTableResp 300 [rAddr] [addrA] [addrA]
                2 -> do
                  -- Concurrent invalidation while ROUTE #2 (still returning stale addrA) is in flight
                  mRp <- readIORef rpRef
                  maybe (pure ()) invalidateRoutingTable mRp
                  pure $ Just $ mkRoutingTableResp 300 [rAddr] [addrA] [addrA]
                _ -> pure $ Just $ mkRoutingTableResp 300 [rAddr] [addrB] [addrB]
            raceRouter _ = pure (Just (RSuccess H.empty))
        withMockBoltServer raceRouter $ \routerPort -> do
          writeIORef routerAddrRef ("127.0.0.1:" <> T.pack (show routerPort))
          vc <- mkLoopbackConfig routerPort 2000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            writeIORef rpRef (Just rp)
            invalidateRoutingTable rp
            withRoutingTransaction rp WriteAccess (\_ -> pure ())
            readIORef raceRoutesRef >>= (`shouldBe` 3)
            readIORef hitsARef >>= (`shouldBe` 0)
            readIORef hitsBRef >>= (`shouldBe` 1)

    -- 4. Mid-flight pool eviction (translateEvictedPool -> onEvicted PreBeginUnavailable) retries against
    --    the already-committed routing table without triggering an extra ROUTE refresh
    evictRoutesRef <- newIORef (0 :: Int)
    evictPhaseRef  <- newIORef (1 :: Int)
    newHitsRef     <- newIORef (0 :: Int)
    rpEvictRef     <- newIORef (Nothing :: Maybe RoutingPool)
    routerEvRef    <- newIORef ("" :: T.Text)
    withMockBoltServer (\t -> whenBegin newHitsRef t >> pure (Just (RSuccess H.empty))) $ \newPort -> do
      let newAddr = "127.0.0.1:" <> T.pack (show newPort)
      let oldHandler (0x11, _) = do
            -- On first BEGIN against oldPort, refresh routing to newPort (evicting oldPort's BoltPool)
            -- and drop the socket before BEGIN completes so acquireOnPool hits the evicted pool
            p <- atomicModifyIORef' evictPhaseRef (\v -> (2, v))
            if p == 1
              then do
                mRp <- readIORef rpEvictRef
                case mRp of
                  Nothing -> pure MockClose
                  Just rp -> do
                    invalidateRoutingTable rp
                    withRoutingConnection rp ReadAccess (\_ -> pure ())
                    pure MockClose
              else pure MockClose
          oldHandler _ = pure $ MockSend [RSuccess H.empty]
      withMockBoltServerCustom (defaultMockOpts oldHandler) $ \oldPort -> do
        let oldAddr = "127.0.0.1:" <> T.pack (show oldPort)
        let rEvHandler 0x66 = do
              rAddr <- readIORef routerEvRef
              _ <- atomicModifyIORef' evictRoutesRef (\c -> (c + 1, c + 1))
              ph <- readIORef evictPhaseRef
              let target = if ph == 1 then oldAddr else newAddr
              pure $ Just $ mkRoutingTableResp 300 [rAddr] [target] [target]
            rEvHandler _ = pure (Just (RSuccess H.empty))
        withMockBoltServer rEvHandler $ \rEvPort -> do
          writeIORef routerEvRef ("127.0.0.1:" <> T.pack (show rEvPort))
          vc <- mkLoopbackConfig rEvPort 2000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 2 5_000 20_000 } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            writeIORef rpEvictRef (Just rp)
            v <- withRoutingTransaction rp WriteAccess (\_ -> pure (77 :: Int))
            v `shouldBe` 77
            -- ROUTE #1 (bootstrap oldAddr) + ROUTE #2 (mid-flight switch to newAddr);
            -- evicted-pool retry used PreBeginUnavailable and did NOT invalidate ROUTE #2!
            readIORef evictRoutesRef >>= (`shouldBe` 2)
            readIORef newHitsRef >>= (`shouldBe` 1)

    -- 5. destroyRoutingPool tears down all active per-address pools (distinct reader + writer pools)
    gbReadVar  <- newEmptyMVar
    gbWriteVar <- newEmptyMVar
    withMockBoltServerOnGoodbye (void $ tryPutMVar gbReadVar ()) (\_ -> pure (Just (RSuccess H.empty))) $ \rPoolPort ->
      withMockBoltServerOnGoodbye (void $ tryPutMVar gbWriteVar ()) (\_ -> pure (Just (RSuccess H.empty))) $ \wPoolPort -> do
        let rPoolAddr = "127.0.0.1:" <> T.pack (show rPoolPort)
            wPoolAddr = "127.0.0.1:" <> T.pack (show wPoolPort)
        withMockBoltServer (\t -> case t of
            0x66 -> pure $ Just $ mkRoutingTableResp 300 [wPoolAddr] [rPoolAddr] [wPoolAddr]
            _    -> pure (Just (RSuccess H.empty))
          ) $ \rtPort -> do
          vc <- mkLoopbackConfig rtPort 2000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            withRoutingConnection rp ReadAccess (\_ -> pure ())
            withRoutingConnection rp WriteAccess (\_ -> pure ())
          Timeout.timeout 2_000_000 (takeMVar gbReadVar)  >>= (`shouldBe` Just ())
          Timeout.timeout 2_000_000 (takeMVar gbWriteVar) >>= (`shouldBe` Just ())

    -- 2. Sole dead writer exhaustion unwraps PreBeginUnavailable to underlying IOException (never leaks wrapper)
    withRefusingPort $ \deadPort -> do
      let deadAddr = "127.0.0.1:" <> T.pack (show deadPort)
      withMockBoltServer (\tag -> case tag of
          0x66 -> pure $ Just $ mkRoutingTableResp 300 [deadAddr] [] [deadAddr]
          _    -> pure (Just (RSuccess H.empty))
        ) $ \routerPort -> do
        vc <- mkLoopbackConfig routerPort 1000 Nothing
        let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { retryConfig = RetryConfig 1 5_000 20_000 } }
        bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
          res <- try @SomeException (withRoutingTransaction rp WriteAccess (\_ -> pure ()))
          case res of
            Left e -> case fromException @IOException e of
              Just _  -> pure ()
              Nothing -> expectationFailure $ "Expected unwrapped IOException (not PreBeginUnavailable), got: " <> show e
            Right _ -> expectationFailure "Expected failure against dead sole writer"


-- ---------------------------------------------------------------------------
-- Session managedTransaction runtime tests
-- ---------------------------------------------------------------------------

sessionWireTests :: TopSpec
sessionWireTests = describe "Session managedTransaction (mock TCP)" $ do
  it "forwards database and chains bookmarks across commits, preserves bookmarks on rollback, and survives telemetry failure" $ liftIO $ do
    beginDictsRef <- newIORef ([] :: [H.HashMap T.Text Ps])
    commitNumRef  <- newIORef (0 :: Int)
    telCallsRef   <- newIORef (0 :: Int)
    let telHints = H.singleton "hints" (PsDictionary (H.singleton "telemetry.enabled" (PsBoolean True)))
        handler (0x01, _) = pure $ MockSend [RSuccess telHints]
        handler (0x11, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> atomicModifyIORef' beginDictsRef (\xs -> (xs <> [m], ()))
            _                     -> pure ()
          pure $ MockSend [RSuccess H.empty]
        handler (0x12, _) = do
          n <- atomicModifyIORef' commitNumRef (\c -> (c + 1, c + 1))
          pure $ MockSend [RSuccess (H.singleton "bookmark" (PsString ("bm-" <> T.pack (show n))))]
        handler (0x54, _) = do
          atomicModifyIORef' telCallsRef (\c -> (c + 1, ()))
          pure $ MockSend [RFailure (Resp.Failure "Neo.ClientError.Request.Invalid" "telemetry disabled")]
        handler _ = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig { validationStrategy = NeverPing }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        let sc = defaultSessionConfig { database = Just "analytics", sessionBookmarks = ["init-bm"] }
        sess <- createSession pool sc

        v1 <- writeTransaction sess (\_ -> pure (1 :: Int))
        v1 `shouldBe` 1
        getLastBookmarks sess >>= (`shouldBe` ["bm-1"])

        try @IOException (readTransaction sess (\_ -> throwIO (userError "abort"))) >>= \case
          Left _  -> pure ()
          Right _ -> expectationFailure "Expected abort"
        getLastBookmarks sess >>= (`shouldBe` ["bm-1"])

        v3 <- readTransaction sess (\_ -> pure (3 :: Int))
        v3 `shouldBe` 3
        getLastBookmarks sess >>= (`shouldBe` ["bm-2"])

        readIORef telCallsRef >>= (`shouldBe` 1)

        begins <- readIORef beginDictsRef
        length begins `shouldBe` 3
        H.lookup "db" (begins !! 0)        `shouldBe` Just (PsString "analytics")
        H.lookup "bookmarks" (begins !! 0) `shouldBe` Just (PsList (V.singleton (PsString "init-bm")))
        H.lookup "mode" (begins !! 0)      `shouldBe` Just (PsString "w")
        H.lookup "bookmarks" (begins !! 2) `shouldBe` Just (PsList (V.singleton (PsString "bm-1")))
        H.lookup "mode" (begins !! 2)      `shouldBe` Just (PsString "r")

  it "direct and routed Sessions retry transient/routing errors, invalidate routing table, fail fast on direct NotALeader, and rethrow on exhaustion" $ liftIO $ do
    -- 1. DirectPool session: retries DeadlockDetected, exhausts after maxRetries+1, and fails fast on NotALeader
    directAttemptsRef <- newIORef (0 :: Int)
    directModeRef     <- newIORef ("deadlock-once" :: String)
    let directHandler 0x12 = do
          n <- atomicModifyIORef' directAttemptsRef (\c -> (c + 1, c + 1))
          m <- readIORef directModeRef
          case m of
            "deadlock-once" | n == 1 -> pure $ Just $ RFailure (Resp.Failure "Neo.TransientError.Transaction.DeadlockDetected" "deadlock")
            "always-deadlock"        -> pure $ Just $ RFailure (Resp.Failure "Neo.TransientError.Transaction.DeadlockDetected" "deadlock")
            "not-a-leader"           -> pure $ Just $ RFailure (Resp.Failure "Neo.ClientError.Cluster.NotALeader" "ro")
            _                        -> pure $ Just $ RSuccess (H.singleton "bookmark" (PsString "bm-direct"))
        directHandler _ = pure (Just (RSuccess H.empty))
    withMockBoltServer directHandler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 1 5_000 20_000 }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        sess <- createSession pool defaultSessionConfig
        writeTransaction sess (\_ -> pure (10 :: Int)) >>= (`shouldBe` 10)
        readIORef directAttemptsRef >>= (`shouldBe` 2)

        writeIORef directAttemptsRef 0
        writeIORef directModeRef "always-deadlock"
        try @Error (writeTransaction sess (\_ -> pure ())) >>= \case
          Left (ResponseErrorFailure "Neo.TransientError.Transaction.DeadlockDetected" _) -> pure ()
          other -> expectationFailure (show other)
        readIORef directAttemptsRef >>= (`shouldBe` 2)

        writeIORef directAttemptsRef 0
        writeIORef directModeRef "not-a-leader"
        try @Error (writeTransaction sess (\_ -> pure ())) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
          other -> expectationFailure (show other)
        readIORef directAttemptsRef >>= (`shouldBe` 1)

    -- 2. RoutedPool session: recovers on NotALeader + DeadlockDetected, and rethrows + invalidates on exhaustion
    goodDeadlockRef <- newIORef True
    withMockBoltServer (\tag -> case tag of
        0x12 -> do
          dl <- atomicModifyIORef' goodDeadlockRef (\b -> (False, b))
          if dl
            then pure (Just (RFailure (Resp.Failure "Neo.TransientError.Transaction.DeadlockDetected" "deadlock")))
            else pure (Just (RSuccess (H.singleton "bookmark" (PsString "bm-new-leader"))))
        _ -> pure (Just (RSuccess H.empty))
      ) $ \goodPort -> do
      let goodAddr = "127.0.0.1:" <> T.pack (show goodPort)
      staleCommitsRef <- newIORef (0 :: Int)
      withMockBoltServer (\tag -> case tag of
          0x12 -> atomicModifyIORef' staleCommitsRef (\c -> (c + 1, ())) >>
                  pure (Just (RFailure (Resp.Failure "Neo.ClientError.Cluster.NotALeader" "not leader")))
          _    -> pure (Just (RSuccess H.empty))
        ) $ \stalePort -> do
        let staleAddr = "127.0.0.1:" <> T.pack (show stalePort)
        routeCallsRef <- newIORef (0 :: Int)
        alwaysStaleRef <- newIORef False
        let rHandler 0x66 = do
              n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
              as <- readIORef alwaysStaleRef
              let w = if as || n == 1 then staleAddr else goodAddr
              pure $ Just $ mkRoutingTableResp 300 [w] [w] [w]
            rHandler _ = pure (Just (RSuccess H.empty))
        withMockBoltServer rHandler $ \routerPort -> do
          vc <- mkLoopbackConfig routerPort 1000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 3 5_000 20_000 } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            sess <- createRoutingSession rp defaultSessionConfig
            -- Attempt 1: NotALeader -> invalidate & switch to goodAddr; Attempt 2: DeadlockDetected -> retry; Attempt 3: succeeds!
            v <- writeTransaction sess (\_ -> pure (42 :: Int))
            v `shouldBe` 42
            readIORef routeCallsRef >>= (`shouldBe` 2)
            getLastBookmarks sess >>= (`shouldBe` ["bm-new-leader"])

          -- Exhaustion: always returns staleAddr with maxRetries=1 -> 2 attempts, rethrows NotALeader, invalidates on final failure
          writeIORef routeCallsRef 0
          writeIORef staleCommitsRef 0
          writeIORef alwaysStaleRef True
          let rpcEx = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 1 5_000 20_000 } }
          bracket (createRoutingPool vc rpcEx) destroyRoutingPool $ \rpEx -> do
            sessEx <- createRoutingSession rpEx defaultSessionConfig
            try @Error (writeTransaction sessEx (\_ -> pure ())) >>= \case
              Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
              other -> expectationFailure (show other)
            readIORef staleCommitsRef >>= (`shouldBe` 2)
            -- Initial createRoutingPool (1) + refresh before attempt 2 (2); final attempt also invalidated cache
            readIORef routeCallsRef >>= (`shouldBe` 2)
            -- Flip router to serve goodAddr and verify the final failure invalidated the cached table
            -- without contacting stalePort a third time
            writeIORef alwaysStaleRef False
            v2 <- writeTransaction sessEx (\_ -> pure (99 :: Int))
            v2 `shouldBe` 99
            readIORef routeCallsRef >>= (`shouldBe` 3)
            readIORef staleCommitsRef >>= (`shouldBe` 2)

  it "createRoutingSession inherits rpRoutingDb when database is Nothing and rejects mismatched database" $ liftIO $ do
    beginDbRef <- newIORef (Nothing :: Maybe Ps)
    let wHandler (0x11, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> writeIORef beginDbRef (H.lookup "db" m)
            _                     -> pure ()
          pure (Just (RSuccess H.empty))
        wHandler _ = pure (Just (RSuccess H.empty))
    withMockBoltServerMsg wHandler $ \wPort -> do
      let wAddr = "127.0.0.1:" <> T.pack (show wPort)
      withMockBoltServer (\t -> case t of
          0x66 -> pure $ Just $ mkRoutingTableResp 300 [wAddr] [wAddr] [wAddr]
          _    -> pure (Just (RSuccess H.empty))
        ) $ \rPort -> do
        vc <- mkLoopbackConfig rPort 2000 Nothing
        let rpc = defaultRoutingPoolConfig { routingDb = Just "analytics", poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
        bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
          -- Nothing inherits rpRoutingDb ("analytics")
          sessInherit <- createRoutingSession rp defaultSessionConfig
          writeTransaction sessInherit (\_ -> pure ())
          readIORef beginDbRef >>= (`shouldBe` Just (PsString "analytics"))
          -- Explicit matching database ("analytics") succeeds
          writeIORef beginDbRef Nothing
          sessMatch <- createRoutingSession rp (defaultSessionConfig { database = Just "analytics" })
          writeTransaction sessMatch (\_ -> pure ())
          readIORef beginDbRef >>= (`shouldBe` Just (PsString "analytics"))
          -- Explicit mismatch throws WrongMessageFormat
          try @Error (createRoutingSession rp (defaultSessionConfig { database = Just "other" })) >>= \case
            Left (WrongMessageFormat _) -> pure ()
            Left other -> expectationFailure (show other)
            Right _    -> expectationFailure "Expected WrongMessageFormat on database mismatch"
        bracket (createRoutingPool vc (defaultRoutingPoolConfig { routingDb = Nothing })) destroyRoutingPool $ \rpDef ->
          try @Error (createRoutingSession rpDef (defaultSessionConfig { database = Just "analytics" })) >>= \case
            Left (WrongMessageFormat _) -> pure ()
            Left other -> expectationFailure (show other)
            Right _    -> expectationFailure "Expected WrongMessageFormat when routingDb is Nothing"
