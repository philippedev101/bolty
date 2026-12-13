module Test.Bolty.PoolRoutingSessionWireSpec
  ( poolRoutingSessionWireSpec
  ) where

import           Test.Sandwich           hiding (Failure)

import           Control.Concurrent      (forkIO, newEmptyMVar, putMVar, takeMVar, threadDelay,
                                          tryPutMVar, tryTakeMVar)
import           Control.Exception       (IOException, SomeException, bracket, fromException,
                                          throwIO, try)
import           Control.Monad           (void)
import           Control.Monad.IO.Class  (liftIO)
import qualified Data.ByteString         as BS
import           Data.Default            (def)
import qualified Data.HashMap.Strict     as HM
import           Data.IORef              (atomicModifyIORef', newIORef, readIORef, writeIORef)
import           Data.PackStream.Ps      (Ps(..))
import qualified Data.Text               as T
import qualified Data.Vector             as V
import           Data.Word               (Word16)
import           GHC.Clock               (getMonotonicTimeNSec)
import qualified System.Timeout          as Timeout
import qualified Validation              as Val

import           Database.Bolty
import           Database.Bolty.Internal (Failure(..), Response(..), ServerState(..))

import           Test.Bolty.MockServer   (MockReply(..), MockServerOpts(..), defaultMockOpts,
                                          mkLoopbackConfig, mkRoutingTableResp, withMockBoltServer,
                                          withMockBoltServerCustom, withMockBoltServerMsg,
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

    let shortHint = HM.singleton "hints" (PsDictionary (HM.singleton "connection.recv_timeout_seconds" (PsInteger 3)))
    withMockBoltServer (\t -> pure $ Just $ RSuccess (if t == 0x01 then shortHint else HM.empty)) $ \port -> do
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
        handler 0x0F = pure (Just (RFailure (Failure "Neo.TransientError.General.Unavailable" "ping fail")))
        handler _    = pure (Just (RSuccess HM.empty))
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
        handler 0x01 = atomicModifyIORef' hellosRef (\n -> (n + 1, ())) >> pure (Just (RSuccess HM.empty))
        handler _    = pure (Just (RSuccess HM.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig
            { validationStrategy = NeverPing
            , maxLifetime        = 0.15
            , poolEventLogger    = Just evLogger
            }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        withConnection pool $ \_ -> do
          cs <- poolCounters pool
          pcActive cs `shouldBe` 1
        hellos1 <- readIORef hellosRef
        threadDelay 220_000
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
    let handler 0x0F = atomicModifyIORef' resetsRef (\n -> (n + 1, ())) >> pure (Just (RSuccess HM.empty))
        handler _    = pure (Just (RSuccess HM.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig { validationStrategy = PingIfIdle 1 }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        withConnection pool (\_ -> pure ())
        writeIORef resetsRef 0
        withConnection pool (\_ -> pure ())
        readIORef resetsRef >>= (`shouldBe` 0)
        threadDelay 1_100_000
        withConnection pool (\_ -> pure ())
        readIORef resetsRef >>= (`shouldBe` 1)

  it "withConnection retries once on dead connection (canRetryDead) and returns Ready conn on non-connection errors" $ liftIO $ do
    helloCountRef <- newIORef (0 :: Int)
    actionCallsRef <- newIORef (0 :: Int)
    let handler 0x01 = atomicModifyIORef' helloCountRef (\n -> (n + 1, ())) >> pure (Just (RSuccess HM.empty))
        handler _    = pure (Just (RSuccess HM.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig { validationStrategy = NeverPing }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        v1 <- withConnection pool $ \_ -> do
          n <- atomicModifyIORef' actionCallsRef (\c -> (c + 1, c + 1))
          if n == 1
            then throwIO (TimeOut "simulated dead socket")
            else pure (42 :: Int)
        v1 `shouldBe` 42
        readIORef actionCallsRef >>= (`shouldBe` 2)

        hellosBefore <- readIORef helloCountRef
        try @Error @() (withConnection pool (\_ -> throwIO (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" "bad"))) >>= \case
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
    let handler (0x01, _) = atomicModifyIORef' helloCountRef (\n -> (n + 1, ())) >> pure (Just (RSuccess HM.empty))
        handler (0x11, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> writeIORef beginModeRef (HM.lookup "mode" m)
            _                     -> pure ()
          m <- readIORef modeRef
          if m == "drop-first-begin"
            then do
              n <- atomicModifyIORef' beginCountRef (\c -> (c + 1, c + 1))
              if n == 1 then pure Nothing else pure (Just (RSuccess HM.empty))
            else pure (Just (RSuccess HM.empty))
        handler (0x12, _) = do
          m <- readIORef modeRef
          case m of
            "stall-commit" -> threadDelay 5_000_000 >> pure (Just (RSuccess HM.empty))
            "not-a-leader" -> pure (Just (RFailure (Failure "Neo.ClientError.Cluster.NotALeader" "ro")))
            _              -> pure (Just (RSuccess HM.empty))
        handler _ = pure (Just (RSuccess HM.empty))
    withMockBoltServerMsg handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig
            { validationStrategy = NeverPing
            , retryConfig        = RetryConfig 3 10_000 50_000
            }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        withConnection pool (\_ -> pure ())
        writeIORef modeRef "drop-first-begin"
        val <- withTransaction' pool (\_ -> atomicModifyIORef' actionCountRef (\c -> (c + 1, ())) >> pure (99 :: Int))
        val `shouldBe` 99
        readIORef beginCountRef >>= (`shouldBe` 2)
        readIORef actionCountRef >>= (`shouldBe` 1)

        writeIORef beginCountRef 0
        rVal <- withReadTransaction' pool (\_ -> pure (17 :: Int))
        rVal `shouldBe` 17
        readIORef beginCountRef >>= (`shouldBe` 2)
        readIORef beginModeRef >>= (`shouldBe` Just (PsString "r"))

        writeIORef modeRef "normal"
        hellosBefore <- readIORef helloCountRef
        try @IOException (withTransaction' pool (\_ -> throwIO (userError "domain rollback"))) >>= \case
          Left _  -> pure ()
          Right _ -> expectationFailure "Expected userError"
        val2 <- withTransaction' pool (\_ -> pure (123 :: Int))
        val2 `shouldBe` 123
        readIORef helloCountRef >>= (`shouldBe` hellosBefore)

        writeIORef actionCountRef 0
        writeIORef modeRef "not-a-leader"
        try @Error (withTransaction' pool (\_ -> atomicModifyIORef' actionCountRef (\c -> (c + 1, ())) >> pure ())) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
          other -> expectationFailure (show other)
        readIORef actionCountRef >>= (`shouldBe` 1)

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
    withMockBoltServerOnGoodbye (putMVar goodbyeVar ()) (\_ -> pure (Just (RSuccess HM.empty))) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (createPool vc (defaultPoolConfig { validationStrategy = NeverPing })) destroyPool $ \pool -> do
        Timeout.timeout 2_000_000 (takeMVar goodbyeVar) >>= (`shouldBe` Just ())
        bracket (acquireConnection pool) releaseConnection $ \coc -> do
          destroyPool pool
          try @Error (withConnection pool (\_ -> pure ())) >>= \case
            Left (InvalidState Disconnected _) -> pure ()
            other -> expectationFailure (show other)
          try @Error (acquireConnection pool) >>= \case
            Left (InvalidState Disconnected _) -> pure ()
            Left other -> expectationFailure (show other)
            Right coc2 -> releaseConnectionOnError coc2 >> expectationFailure "Expected failure"
          ping (cocConnection coc) >>= (`shouldBe` True)
          tryTakeMVar goodbyeVar >>= (`shouldBe` Nothing)
        Timeout.timeout 2_000_000 (takeMVar goodbyeVar) >>= (`shouldBe` Just ())

    hellosRef <- newIORef (0 :: Int)
    let countHello 0x01 = atomicModifyIORef' hellosRef (\c -> (c + 1, ())) >> pure (Just (RSuccess HM.empty))
        countHello _    = pure (Just (RSuccess HM.empty))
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
          Just (Left e) | Just (InvalidState Disconnected _) <- fromException @Error e -> pure ()
          other -> expectationFailure $ "Expected InvalidState Disconnected, got: " <> show other
        readIORef hellosRef >>= (`shouldBe` hellosBefore)


-- ---------------------------------------------------------------------------
-- RoutingPool runtime tests
-- ---------------------------------------------------------------------------

routingWireTests :: TopSpec
routingWireTests = describe "RoutingPool runtime behaviors (mock TCP)" $ do
  it "getRoutingTable throws RoutingTableError on malformed ROUTE RSuccess" $ liftIO $ do
    let handler 0x66 = pure (Just (RSuccess (HM.singleton "not_rt" (PsString "bad"))))
        handler _    = pure (Just (RSuccess HM.empty))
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
        _    -> pure (Just (RSuccess HM.empty))
      ) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      rp <- createRoutingPool vc defaultRoutingPoolConfig
      destroyRoutingPool rp
      t0 <- getMonotonicTimeNSec
      res <- try @Error (withRoutingTransaction rp ReadAccess (\_ -> pure ()))
      t1 <- getMonotonicTimeNSec
      readIORef routeCallsRef >>= (`shouldBe` 1)
      case res of
        Left err@(InvalidState Disconnected _) -> do
          isTransient err `shouldBe` False
          ((t1 - t0) < 500_000_000) `shouldBe` True
        other -> expectationFailure (show other)

  it "RoutingPool fails over on sole-writer crash, NotALeader, ForbiddenOnReadOnlyDatabase, and DatabaseUnavailable" $ liftIO $ do
    withMockBoltServer (\_ -> pure (Just (RSuccess HM.empty))) $ \healthyWriterPort -> do
      let healthyAddr = "127.0.0.1:" <> T.pack (show healthyWriterPort)

      withRefusingPort $ \deadPort -> do
        let deadAddr = "127.0.0.1:" <> T.pack (show deadPort)
        routeCallsRef <- newIORef (0 :: Int)
        let routerHandler 0x66 = do
              n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
              pure $ Just $ mkRoutingTableResp 300 [if n == 1 then deadAddr else healthyAddr] [] [if n == 1 then deadAddr else healthyAddr]
            routerHandler _ = pure (Just (RSuccess HM.empty))
        withMockBoltServer routerHandler $ \routerPort -> do
          vc <- mkLoopbackConfig routerPort 1000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { retryConfig = RetryConfig 2 10_000 50_000 } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            v <- withRoutingTransaction rp WriteAccess (\_ -> pure (77 :: Int))
            v `shouldBe` 77
            readIORef routeCallsRef >>= (`shouldBe` 2)

      mapM_ (\errCode -> do
          let staleWriterHandler 0x12 = pure $ Just $ RFailure (Failure errCode "routing error")
              staleWriterHandler _    = pure (Just (RSuccess HM.empty))
          withMockBoltServer staleWriterHandler $ \stalePort -> do
            let staleAddr = "127.0.0.1:" <> T.pack (show stalePort)
            routeCallsRef <- newIORef (0 :: Int)
            let routerHandler 0x66 = do
                  n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
                  let w = if n == 1 then staleAddr else healthyAddr
                  pure $ Just $ mkRoutingTableResp 300 [w] [w] [w]
                routerHandler _ = pure (Just (RSuccess HM.empty))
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

  it "withRoutingTxConfig and withRoutingTxOutcome validate db, fail over pre-BEGIN, handle RFailure vs wire drop, and invalidate on COMMIT routing error" $ liftIO $ do
    beginDbRef <- newIORef (Nothing :: Maybe Ps)
    commitModeRef <- newIORef ("ok" :: String)
    routeCallsRef <- newIORef (0 :: Int)
    let wHandler (0x11, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> writeIORef beginDbRef (HM.lookup "db" m)
            _                     -> pure ()
          pure $ MockSend [RSuccess HM.empty]
        wHandler (0x12, _) = do
          cm <- readIORef commitModeRef
          case cm of
            "not-leader" -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Cluster.NotALeader" "demoted")]
            "drop"       -> pure MockClose
            _            -> pure $ MockSend [RSuccess (HM.singleton "bookmark" (PsString "bm-rt"))]
        wHandler _ = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts wHandler) $ \wPort -> do
      let wAddr = "127.0.0.1:" <> T.pack (show wPort)
      withMockBoltServer (\t -> case t of
          0x66 -> atomicModifyIORef' routeCallsRef (\n -> (n + 1, ())) >>
                  pure (Just (mkRoutingTableResp 300 [wAddr] [wAddr] [wAddr]))
          _    -> pure (Just (RSuccess HM.empty))
        ) $ \rPort -> do
        vc <- mkLoopbackConfig rPort 2000 Nothing
        let rpc = defaultRoutingPoolConfig { routingDb = Just "analytics", poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
        bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
          -- Mismatched txDatabase rejected
          try @Error (withRoutingTxOutcome rp defaultTxConfig { txDatabase = Just "other" } (\_ -> pure ((), CommitTx))) >>= \case
            Left (WrongMessageFormat _) -> pure ()
            other -> expectationFailure (show other)

          -- Inherited db + CommitTx
          withRoutingTxOutcome rp defaultTxConfig (\_ -> pure (5 :: Int, CommitTx)) >>= \case
            TxCommitted 5 (Just "bm-rt") -> pure ()
            other -> expectationFailure (show other)
          readIORef beginDbRef >>= (`shouldBe` Just (PsString "analytics"))

          -- RollbackTx
          withRoutingTxOutcome rp defaultTxConfig (\_ -> pure (6 :: Int, RollbackTx)) >>= \case
            TxRolledBack 6 -> pure ()
            other -> expectationFailure (show other)

          -- Explicit COMMIT NotALeader -> propagates ResponseErrorFailure AND invalidates routing table (next call re-fetches ROUTE)
          writeIORef commitModeRef "not-leader"
          try @Error (withRoutingTxOutcome rp defaultTxConfig (\_ -> pure (7 :: Int, CommitTx))) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
            other -> expectationFailure (show other)
          writeIORef commitModeRef "ok"
          withRoutingConnection rp ReadAccess (\_ -> pure ())
          readIORef routeCallsRef >>= (`shouldBe` 2)

          -- Ambiguous wire drop on COMMIT -> TxCommitUnconfirmed
          writeIORef commitModeRef "drop"
          withRoutingTxOutcome rp defaultTxConfig (\_ -> pure (8 :: Int, CommitTx)) >>= \case
            TxCommitUnconfirmed 8 _ -> pure ()
            other -> expectationFailure (show other)

      -- Pre-BEGIN failover on dead sole writer: refreshes routing table once and runs action once
      withRefusingPort $ \deadPort -> do
        let deadAddr = "127.0.0.1:" <> T.pack (show deadPort)
        failoverRoutesRef <- newIORef (0 :: Int)
        bodyRunsRef <- newIORef (0 :: Int)
        writeIORef commitModeRef "ok"
        withMockBoltServer (\t -> case t of
            0x66 -> do
              n <- atomicModifyIORef' failoverRoutesRef (\c -> (c + 1, c + 1))
              let w = if n == 1 then deadAddr else wAddr
              pure (Just (mkRoutingTableResp 300 [w] [w] [w]))
            _ -> pure (Just (RSuccess HM.empty))
          ) $ \rPort2 -> do
          vc2 <- mkLoopbackConfig rPort2 1000 Nothing
          let rpc2 = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
          bracket (createRoutingPool vc2 rpc2) destroyRoutingPool $ \rp2 -> do
            out <- withRoutingTxOutcome rp2 defaultTxConfig (\_ -> atomicModifyIORef' bodyRunsRef (\c -> (c + 1, ())) >> pure (9 :: Int, CommitTx))
            case out of
              TxCommitted 9 (Just "bm-rt") -> pure ()
              other -> expectationFailure (show other)
            readIORef failoverRoutesRef >>= (`shouldBe` 2)
            readIORef bodyRunsRef >>= (`shouldBe` 1)

  it "withRoutingConnection & acquireRoutingConnection fail over across round-robin peers, aggregate routingPoolCounters, and reject empty roles" $ liftIO $ do
    withMockBoltServer (\_ -> pure (Just (RSuccess HM.empty))) $ \readerPort ->
      withRefusingPort $ \deadPort -> do
        let readerAddr = "127.0.0.1:" <> T.pack (show readerPort)
            deadAddr   = "127.0.0.1:" <> T.pack (show deadPort)
        let routerHandler 0x66 = pure $ Just $ mkRoutingTableResp 300 [readerAddr] [deadAddr, readerAddr] []
            routerHandler _    = pure (Just (RSuccess HM.empty))
        withMockBoltServer routerHandler $ \routerPort -> do
          vc <- mkLoopbackConfig routerPort 1000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            v <- withRoutingConnection rp ReadAccess $ \_ -> do
              cs <- routingPoolCounters rp
              pcActive cs `shouldBe` 1
              pure (11 :: Int)
            v `shouldBe` 11
            bracket (acquireRoutingConnection rp ReadAccess) releaseConnection (\_ -> pure ())
            bracket (acquireRoutingConnection rp ReadAccess) releaseConnection (\_ -> pure ())
            csAfter <- routingPoolCounters rp
            pcTotalAcqs csAfter `shouldBe` 3
            try @Error (withRoutingConnection rp WriteAccess (\_ -> pure ())) >>= \case
              Left (RoutingTableError _) -> pure ()
              other -> expectationFailure (show other)

  it "TTL <= refreshBuffer triggers proactive routing table refresh, and invalidateRoutingTable retains known routers" $ liftIO $ do
    routeCallsRef <- newIORef (0 :: Int)
    withMockBoltServer (\_ -> pure (Just (RSuccess HM.empty))) $ \workerPort -> do
      let workerAddr = "127.0.0.1:" <> T.pack (show workerPort)
      routerPortRef <- newIORef (0 :: Word16)
      let routerHandler 0x66 = do
            rp <- readIORef routerPortRef
            atomicModifyIORef' routeCallsRef (\n -> (n + 1, ()))
            pure $ Just $ mkRoutingTableResp 1 ["127.0.0.1:" <> T.pack (show rp)] [workerAddr] [workerAddr]
          routerHandler _ = pure (Just (RSuccess HM.empty))
      withMockBoltServer routerHandler $ \routerPort -> do
        writeIORef routerPortRef routerPort
        vc <- mkLoopbackConfig routerPort 1000 Nothing
        let rpc = defaultRoutingPoolConfig { refreshBuffer = 10, poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
        bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
          withRoutingConnection rp ReadAccess (\_ -> pure ())
          calls <- readIORef routeCallsRef
          (calls >= 2) `shouldBe` True

    withMockBoltServer (\_ -> pure (Just (RSuccess HM.empty))) $ \writer2Port ->
      withRefusingPort $ \deadWriterPort -> do
        let deadWriterAddr = "127.0.0.1:" <> T.pack (show deadWriterPort)
            writer2Addr    = "127.0.0.1:" <> T.pack (show writer2Port)
        router2CallsRef <- newIORef (0 :: Int)
        let router2Handler 0x66 = atomicModifyIORef' router2CallsRef (\n -> (n + 1, ())) >>
                                  pure (Just (mkRoutingTableResp 300 [writer2Addr] [] [writer2Addr]))
            router2Handler _    = pure (Just (RSuccess HM.empty))
        withMockBoltServer router2Handler $ \router2Port -> do
          let router2Addr = "127.0.0.1:" <> T.pack (show router2Port)
          bracket
            (withMockBoltServer (\tag -> case tag of
                0x66 -> pure $ Just $ mkRoutingTableResp 300 [router2Addr] [] [deadWriterAddr]
                _    -> pure (Just (RSuccess HM.empty))
              ) $ \seedPort -> do
                vc <- mkLoopbackConfig seedPort 500 Nothing
                createRoutingPool vc (defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { retryConfig = RetryConfig 2 10_000 50_000 } }))
            destroyRoutingPool
            $ \rp -> do
              v <- withRoutingTransaction rp WriteAccess (\_ -> pure (88 :: Int))
              v `shouldBe` 88
              readIORef router2CallsRef >>= (`shouldBe` 1)

  it "tryRefreshFrom fails fast on fatal ROUTE error, forwards RoutingSpec context, and evicts removed server pools" $ liftIO $ do
    badCallsRef <- newIORef (0 :: Int)
    fbCallsRef  <- newIORef (0 :: Int)
    withMockBoltServer (\tag -> case tag of
        0x66 -> atomicModifyIORef' fbCallsRef (\n -> (n + 1, ())) >> pure (Just (mkRoutingTableResp 300 [] [] ["127.0.0.1:7687"]))
        _    -> pure (Just (RSuccess HM.empty))
      ) $ \fbPort ->
      withMockBoltServer (\tag -> case tag of
          0x66 -> atomicModifyIORef' badCallsRef (\n -> (n + 1, ())) >>
                  pure (Just (RFailure (Failure "Neo.ClientError.Database.DatabaseNotFound" "missing")))
          _    -> pure (Just (RSuccess HM.empty))
        ) $ \badPort -> do
        let badAddr = "127.0.0.1:" <> T.pack (show badPort)
            fbAddr  = "127.0.0.1:" <> T.pack (show fbPort)
        withMockBoltServer (\tag -> case tag of
            0x66 -> pure $ Just $ mkRoutingTableResp 300 [badAddr, fbAddr] [] [badAddr]
            _    -> pure (Just (RSuccess HM.empty))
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

    let checkFatalRouter :: MockServerOpts -> (Either Error () -> IO ()) -> IO ()
        checkFatalRouter opts expectErr = do
          fb2Calls <- newIORef (0 :: Int)
          withMockBoltServer (\t -> case t of
              0x66 -> atomicModifyIORef' fb2Calls (\n -> (n + 1, ())) >> pure (Just (mkRoutingTableResp 300 [] [] ["127.0.0.1:7687"]))
              _    -> pure (Just (RSuccess HM.empty))
            ) $ \fb2Port ->
            withMockBoltServerCustom opts $ \bad2Port -> do
              let bad2Addr = "127.0.0.1:" <> T.pack (show bad2Port)
                  fb2Addr  = "127.0.0.1:" <> T.pack (show fb2Port)
              withMockBoltServer (\t -> case t of
                  0x66 -> pure $ Just $ mkRoutingTableResp 300 [bad2Addr, fb2Addr] [] [bad2Addr]
                  _    -> pure (Just (RSuccess HM.empty))
                ) $ \seed2Port -> do
                vc <- mkLoopbackConfig seed2Port 1000 Nothing
                let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { retryConfig = RetryConfig 3 5_000 20_000 } }
                bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
                  invalidateRoutingTable rp
                  try @Error (withRoutingTransaction rp WriteAccess (\_ -> pure ())) >>= expectErr
                  readIORef fb2Calls >>= (`shouldBe` 0)

    checkFatalRouter
      (defaultMockOpts (\(t, _) -> pure $ MockSend [if t == 0x6A then RFailure (Failure "Neo.ClientError.Security.Unauthorized" "bad") else RSuccess HM.empty]))
      (\case Left AuthentificationFailed -> pure (); other -> expectationFailure (show other))
    checkFatalRouter
      ((defaultMockOpts (\_ -> pure $ MockSend [RSuccess HM.empty])) { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x00, 0x00] })
      (\case Left (UnsupportedServerVersion _) -> pure (); other -> expectationFailure (show other))

    r2Hits <- newIORef (0 :: Int)
    withMockBoltServer (\_ -> pure (Just (RSuccess HM.empty))) $ \wPort -> do
      let wAddr = "127.0.0.1:" <> T.pack (show wPort)
      withMockBoltServer (\t -> case t of
          0x66 -> atomicModifyIORef' r2Hits (\n -> (n + 1, ())) >> pure (Just (mkRoutingTableResp 300 [wAddr] [wAddr] [wAddr]))
          _    -> pure (Just (RSuccess HM.empty))
        ) $ \r2Port ->
        withMockBoltServer (\t -> pure $ Just $ if t == 0x6A then RFailure (Failure "Neo.TransientError.General.DatabaseUnavailable" "restarting") else RSuccess HM.empty) $ \r1Port -> do
          let r1Addr = "127.0.0.1:" <> T.pack (show r1Port)
              r2Addr = "127.0.0.1:" <> T.pack (show r2Port)
          withMockBoltServer (\t -> case t of
              0x66 -> pure $ Just $ mkRoutingTableResp 300 [r1Addr, r2Addr] [wAddr] [wAddr]
              _    -> pure (Just (RSuccess HM.empty))
            ) $ \seed3Port -> do
            vc <- mkLoopbackConfig seed3Port 1000 Nothing
            bracket (createRoutingPool vc defaultRoutingPoolConfig) destroyRoutingPool $ \rp -> do
              invalidateRoutingTable rp
              withRoutingConnection rp WriteAccess (\_ -> pure ())
              readIORef r2Hits >>= (`shouldBe` 1)

    helloCtxRef <- newIORef (Nothing :: Maybe Ps)
    routeCtxRef <- newIORef (Nothing :: Maybe Ps)
    let ctxHandler (0x01, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> writeIORef helloCtxRef (HM.lookup "routing" m)
            _                     -> pure ()
          pure (Just (RSuccess HM.empty))
        ctxHandler (0x66, fs) = do
          writeIORef routeCtxRef (fs V.!? 0)
          pure $ Just $ mkRoutingTableResp 300 ["127.0.0.1:7687"] [] []
        ctxHandler _ = pure (Just (RSuccess HM.empty))
    withMockBoltServerMsg ctxHandler $ \port -> do
      let params = HM.fromList [("policy", "eu-west"), ("address", "spoofed:9999")]
          cfg = def { host = "127.0.0.1", port = port, use_tls = False, timeout = 2000
                    , routing = RoutingSpec "neo4j.example.com:7687" params }
      vc <- case validateConfig cfg of Val.Success v -> pure v; Val.Failure e -> fail (show e)
      bracket (createRoutingPool vc defaultRoutingPoolConfig) destroyRoutingPool (\_ -> pure ())
      let expectedCtx = Just $ PsDictionary $ HM.fromList [("address", PsString "neo4j.example.com:7687"), ("policy", PsString "eu-west")]
      readIORef helloCtxRef >>= (`shouldBe` expectedCtx)
      readIORef routeCtxRef >>= (`shouldBe` expectedCtx)

    oldGoodbyeVar <- newEmptyMVar
    routeVersionRef <- newIORef (1 :: Int)
    withMockBoltServerOnGoodbye (void $ tryPutMVar oldGoodbyeVar ()) (\_ -> pure (Just (RSuccess HM.empty))) $ \oldPort ->
      withMockBoltServer (\_ -> pure (Just (RSuccess HM.empty))) $ \newPort -> do
        routerPortRef <- newIORef (0 :: Word16)
        let rHandler 0x66 = do
              rp <- readIORef routerPortRef
              ver <- readIORef routeVersionRef
              let w = "127.0.0.1:" <> T.pack (show (if ver == 1 then oldPort else newPort))
              pure $ Just $ mkRoutingTableResp 300 ["127.0.0.1:" <> T.pack (show rp)] [] [w]
            rHandler _ = pure (Just (RSuccess HM.empty))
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
    routeCallsRef <- newIORef (0 :: Int)
    actionCallsRef <- newIORef (0 :: Int)
    stallCommitRef <- newIORef False
    let workerHandler 0x12 = do
          st <- readIORef stallCommitRef
          if st then threadDelay 5_000_000 >> pure (Just (RSuccess HM.empty)) else pure (Just (RSuccess HM.empty))
        workerHandler _ = pure (Just (RSuccess HM.empty))
    withMockBoltServer workerHandler $ \workerPort -> do
      let workerAddr = "127.0.0.1:" <> T.pack (show workerPort)
      withMockBoltServer (\tag -> case tag of
          0x66 -> atomicModifyIORef' routeCallsRef (\n -> (n + 1, ())) >>
                  pure (Just (mkRoutingTableResp 300 [workerAddr] [workerAddr] [workerAddr]))
          _    -> pure (Just (RSuccess HM.empty))
        ) $ \routerPort -> do
        vc <- mkLoopbackConfig routerPort 2000 Nothing
        let rpc = defaultRoutingPoolConfig { refreshBuffer = 10, poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 2 5_000 20_000 } }
        bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
          withRoutingConnection rp ReadAccess (\_ -> pure ())
          withRoutingConnection rp ReadAccess (\_ -> pure ())
          readIORef routeCallsRef >>= (`shouldBe` 1)

        vcShort <- mkLoopbackConfig routerPort 200 Nothing
        bracket (createRoutingPool vcShort rpc) destroyRoutingPool $ \rpShort -> do
          writeIORef stallCommitRef True
          try @Error (withRoutingTransaction rpShort WriteAccess (\_ -> atomicModifyIORef' actionCallsRef (\c -> (c + 1, ())) >> pure ())) >>= \case
            Left (TimeOut _) -> pure ()
            other -> expectationFailure (show other)
          readIORef actionCallsRef >>= (`shouldBe` 1)

    hitsARef <- newIORef (0 :: Int)
    hitsBRef <- newIORef (0 :: Int)
    let whenBegin ref 0x11 = atomicModifyIORef' ref (\c -> (c + 1, ()))
        whenBegin _   _    = pure ()
    withMockBoltServer (\t -> whenBegin hitsARef t >> pure (Just (RSuccess HM.empty))) $ \portA ->
      withMockBoltServer (\t -> whenBegin hitsBRef t >> pure (Just (RSuccess HM.empty))) $ \portB -> do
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
                  mRp <- readIORef rpRef
                  maybe (pure ()) invalidateRoutingTable mRp
                  pure $ Just $ mkRoutingTableResp 300 [rAddr] [addrA] [addrA]
                _ -> pure $ Just $ mkRoutingTableResp 300 [rAddr] [addrB] [addrB]
            raceRouter _ = pure (Just (RSuccess HM.empty))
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

    evictRoutesRef <- newIORef (0 :: Int)
    evictPhaseRef  <- newIORef (1 :: Int)
    newHitsRef     <- newIORef (0 :: Int)
    rpEvictRef     <- newIORef (Nothing :: Maybe RoutingPool)
    routerEvRef    <- newIORef ("" :: T.Text)
    withMockBoltServer (\t -> whenBegin newHitsRef t >> pure (Just (RSuccess HM.empty))) $ \newPort -> do
      let newAddr = "127.0.0.1:" <> T.pack (show newPort)
          oldHandler (0x11, _) = do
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
          oldHandler _ = pure $ MockSend [RSuccess HM.empty]
      withMockBoltServerCustom (defaultMockOpts oldHandler) $ \oldPort -> do
        let oldAddr = "127.0.0.1:" <> T.pack (show oldPort)
            rEvHandler 0x66 = do
              rAddr <- readIORef routerEvRef
              _ <- atomicModifyIORef' evictRoutesRef (\c -> (c + 1, c + 1))
              ph <- readIORef evictPhaseRef
              let target = if ph == 1 then oldAddr else newAddr
              pure $ Just $ mkRoutingTableResp 300 [rAddr] [target] [target]
            rEvHandler _ = pure (Just (RSuccess HM.empty))
        withMockBoltServer rEvHandler $ \rEvPort -> do
          writeIORef routerEvRef ("127.0.0.1:" <> T.pack (show rEvPort))
          vc <- mkLoopbackConfig rEvPort 2000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 2 5_000 20_000 } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            writeIORef rpEvictRef (Just rp)
            v <- withRoutingTransaction rp WriteAccess (\_ -> pure (77 :: Int))
            v `shouldBe` 77
            readIORef evictRoutesRef >>= (`shouldBe` 2)
            readIORef newHitsRef >>= (`shouldBe` 1)

    gbReadVar  <- newEmptyMVar
    gbWriteVar <- newEmptyMVar
    withMockBoltServerOnGoodbye (void $ tryPutMVar gbReadVar ()) (\_ -> pure (Just (RSuccess HM.empty))) $ \rPoolPort ->
      withMockBoltServerOnGoodbye (void $ tryPutMVar gbWriteVar ()) (\_ -> pure (Just (RSuccess HM.empty))) $ \wPoolPort -> do
        let rPoolAddr = "127.0.0.1:" <> T.pack (show rPoolPort)
            wPoolAddr = "127.0.0.1:" <> T.pack (show wPoolPort)
        withMockBoltServer (\t -> case t of
            0x66 -> pure $ Just $ mkRoutingTableResp 300 [wPoolAddr] [rPoolAddr] [wPoolAddr]
            _    -> pure (Just (RSuccess HM.empty))
          ) $ \rtPort -> do
          vc <- mkLoopbackConfig rtPort 2000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            withRoutingConnection rp ReadAccess (\_ -> pure ())
            withRoutingConnection rp WriteAccess (\_ -> pure ())
          Timeout.timeout 2_000_000 (takeMVar gbReadVar)  >>= (`shouldBe` Just ())
          Timeout.timeout 2_000_000 (takeMVar gbWriteVar) >>= (`shouldBe` Just ())

    withRefusingPort $ \deadPort -> do
      let deadAddr = "127.0.0.1:" <> T.pack (show deadPort)
      withMockBoltServer (\tag -> case tag of
          0x66 -> pure $ Just $ mkRoutingTableResp 300 [deadAddr] [] [deadAddr]
          _    -> pure (Just (RSuccess HM.empty))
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
    beginDictsRef <- newIORef ([] :: [HM.HashMap T.Text Ps])
    commitNumRef  <- newIORef (0 :: Int)
    telCallsRef   <- newIORef (0 :: Int)
    let telHints = HM.singleton "hints" (PsDictionary (HM.singleton "telemetry.enabled" (PsBoolean True)))
        handler (0x01, _) = pure $ MockSend [RSuccess telHints]
        handler (0x11, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> atomicModifyIORef' beginDictsRef (\xs -> (xs <> [m], ()))
            _                     -> pure ()
          pure $ MockSend [RSuccess HM.empty]
        handler (0x12, _) = do
          n <- atomicModifyIORef' commitNumRef (\c -> (c + 1, c + 1))
          pure $ MockSend [RSuccess (HM.singleton "bookmark" (PsString ("bm-" <> T.pack (show n))))]
        handler (0x54, _) = do
          atomicModifyIORef' telCallsRef (\c -> (c + 1, ()))
          pure $ MockSend [RFailure (Failure "Neo.ClientError.Request.Invalid" "telemetry disabled")]
        handler _ = pure $ MockSend [RSuccess HM.empty]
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
        HM.lookup "db" (begins !! 0)        `shouldBe` Just (PsString "analytics")
        HM.lookup "bookmarks" (begins !! 0) `shouldBe` Just (PsList (V.singleton (PsString "init-bm")))
        HM.lookup "mode" (begins !! 0)      `shouldBe` Just (PsString "w")
        HM.lookup "bookmarks" (begins !! 2) `shouldBe` Just (PsList (V.singleton (PsString "bm-1")))
        HM.lookup "mode" (begins !! 2)      `shouldBe` Just (PsString "r")

  it "direct and routed Sessions retry transient/routing errors, invalidate routing table, fail fast on direct NotALeader, and rethrow on exhaustion" $ liftIO $ do
    directAttemptsRef <- newIORef (0 :: Int)
    directModeRef     <- newIORef ("deadlock-once" :: String)
    let directHandler 0x12 = do
          n <- atomicModifyIORef' directAttemptsRef (\c -> (c + 1, c + 1))
          m <- readIORef directModeRef
          case m of
            "deadlock-once" | n == 1 -> pure $ Just $ RFailure (Failure "Neo.TransientError.Transaction.DeadlockDetected" "deadlock")
            "always-deadlock"        -> pure $ Just $ RFailure (Failure "Neo.TransientError.Transaction.DeadlockDetected" "deadlock")
            "not-a-leader"           -> pure $ Just $ RFailure (Failure "Neo.ClientError.Cluster.NotALeader" "ro")
            _                        -> pure $ Just $ RSuccess (HM.singleton "bookmark" (PsString "bm-direct"))
        directHandler _ = pure (Just (RSuccess HM.empty))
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

    goodDeadlockRef <- newIORef True
    withMockBoltServer (\tag -> case tag of
        0x12 -> do
          dl <- atomicModifyIORef' goodDeadlockRef (\b -> (False, b))
          if dl
            then pure (Just (RFailure (Failure "Neo.TransientError.Transaction.DeadlockDetected" "deadlock")))
            else pure (Just (RSuccess (HM.singleton "bookmark" (PsString "bm-new-leader"))))
        _ -> pure (Just (RSuccess HM.empty))
      ) $ \goodPort -> do
      let goodAddr = "127.0.0.1:" <> T.pack (show goodPort)
      staleCommitsRef <- newIORef (0 :: Int)
      withMockBoltServer (\tag -> case tag of
          0x12 -> atomicModifyIORef' staleCommitsRef (\c -> (c + 1, ())) >>
                  pure (Just (RFailure (Failure "Neo.ClientError.Cluster.NotALeader" "not leader")))
          _    -> pure (Just (RSuccess HM.empty))
        ) $ \stalePort -> do
        let staleAddr = "127.0.0.1:" <> T.pack (show stalePort)
        routeCallsRef <- newIORef (0 :: Int)
        alwaysStaleRef <- newIORef False
        let rHandler 0x66 = do
              n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
              as <- readIORef alwaysStaleRef
              let w = if as || n == 1 then staleAddr else goodAddr
              pure $ Just $ mkRoutingTableResp 300 [w] [w] [w]
            rHandler _ = pure (Just (RSuccess HM.empty))
        withMockBoltServer rHandler $ \routerPort -> do
          vc <- mkLoopbackConfig routerPort 1000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing, retryConfig = RetryConfig 3 5_000 20_000 } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            sess <- createRoutingSession rp defaultSessionConfig
            v <- writeTransaction sess (\_ -> pure (42 :: Int))
            v `shouldBe` 42
            readIORef routeCallsRef >>= (`shouldBe` 2)
            getLastBookmarks sess >>= (`shouldBe` ["bm-new-leader"])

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
            readIORef routeCallsRef >>= (`shouldBe` 2)
            writeIORef alwaysStaleRef False
            v2 <- writeTransaction sessEx (\_ -> pure (99 :: Int))
            v2 `shouldBe` 99
            readIORef routeCallsRef >>= (`shouldBe` 3)
            readIORef staleCommitsRef >>= (`shouldBe` 2)

  it "createRoutingSession inherits rpRoutingDb when database is Nothing and rejects mismatched database" $ liftIO $ do
    beginDbRef <- newIORef (Nothing :: Maybe Ps)
    let wHandler (0x11, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> writeIORef beginDbRef (HM.lookup "db" m)
            _                     -> pure ()
          pure (Just (RSuccess HM.empty))
        wHandler _ = pure (Just (RSuccess HM.empty))
    withMockBoltServerMsg wHandler $ \wPort -> do
      let wAddr = "127.0.0.1:" <> T.pack (show wPort)
      withMockBoltServer (\t -> case t of
          0x66 -> pure $ Just $ mkRoutingTableResp 300 [wAddr] [wAddr] [wAddr]
          _    -> pure (Just (RSuccess HM.empty))
        ) $ \rPort -> do
        vc <- mkLoopbackConfig rPort 2000 Nothing
        let rpc = defaultRoutingPoolConfig { routingDb = Just "analytics", poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
        bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
          sessInherit <- createRoutingSession rp defaultSessionConfig
          writeTransaction sessInherit (\_ -> pure ())
          readIORef beginDbRef >>= (`shouldBe` Just (PsString "analytics"))
          writeIORef beginDbRef Nothing
          sessMatch <- createRoutingSession rp (defaultSessionConfig { database = Just "analytics" })
          writeTransaction sessMatch (\_ -> pure ())
          readIORef beginDbRef >>= (`shouldBe` Just (PsString "analytics"))
          try @Error (createRoutingSession rp (defaultSessionConfig { database = Just "other" })) >>= \case
            Left (WrongMessageFormat _) -> pure ()
            Left other -> expectationFailure (show other)
            Right _    -> expectationFailure "Expected WrongMessageFormat on database mismatch"
        bracket (createRoutingPool vc (defaultRoutingPoolConfig { routingDb = Nothing })) destroyRoutingPool $ \rpDef ->
          try @Error (createRoutingSession rpDef (defaultSessionConfig { database = Just "analytics" })) >>= \case
            Left (WrongMessageFormat _) -> pure ()
            Left other -> expectationFailure (show other)
            Right _    -> expectationFailure "Expected WrongMessageFormat when routingDb is Nothing"

  it "withSessionTxConfig and withSessionTxOutcome forward TxConfig, chain bookmarks only on commit, and reject mismatched db" $ liftIO $ do
    beginDictsRef <- newIORef ([] :: [HM.HashMap T.Text Ps])
    commitDropRef <- newIORef False
    commitNumRef  <- newIORef (0 :: Int)
    let handler (0x11, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> atomicModifyIORef' beginDictsRef (\xs -> (xs <> [m], ()))
            _                     -> pure ()
          pure $ MockSend [RSuccess HM.empty]
        handler (0x12, _) = do
          dr <- readIORef commitDropRef
          if dr
            then pure MockClose
            else do
              n <- atomicModifyIORef' commitNumRef (\c -> (c + 1, c + 1))
              pure $ MockSend [RSuccess (HM.singleton "bookmark" (PsString ("sbm-" <> T.pack (show n))))]
        handler _ = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig { validationStrategy = NeverPing }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        sess <- createSession pool (defaultSessionConfig { database = Just "analytics", sessionBookmarks = ["seed-bm"] })
        -- Mismatched db rejected
        try @Error (withSessionTxOutcome sess defaultTxConfig { txDatabase = Just "other" } (\_ -> pure ((), CommitTx))) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure (show other)

        -- withSessionTxConfig forwards metadata/timeout + merges extra bookmarks
        let cfg = defaultTxConfig
              { txTimeout   = Just 2500
              , txMetadata  = HM.singleton "trace" (PsString "abc")
              , txBookmarks = V.singleton "extra-bm"
              }
        v <- withSessionTxConfig sess cfg (\_ -> pure (42 :: Int))
        v `shouldBe` 42
        getLastBookmarks sess >>= (`shouldBe` ["sbm-1"])

        -- RollbackTx leaves session bookmarks untouched
        withSessionTxOutcome sess defaultTxConfig (\_ -> pure (7 :: Int, RollbackTx)) >>= \case
          TxRolledBack 7 -> pure ()
          other -> expectationFailure (show other)
        getLastBookmarks sess >>= (`shouldBe` ["sbm-1"])

        -- CommitTx updates session bookmarks
        withSessionTxOutcome sess defaultTxConfig (\_ -> pure (8 :: Int, CommitTx)) >>= \case
          TxCommitted 8 (Just "sbm-2") -> pure ()
          other -> expectationFailure (show other)
        getLastBookmarks sess >>= (`shouldBe` ["sbm-2"])

        -- Wire drop on COMMIT -> TxCommitUnconfirmed, bookmarks unchanged
        writeIORef commitDropRef True
        withSessionTxOutcome sess defaultTxConfig (\_ -> pure (9 :: Int, CommitTx)) >>= \case
          TxCommitUnconfirmed 9 _ -> pure ()
          other -> expectationFailure (show other)
        getLastBookmarks sess >>= (`shouldBe` ["sbm-2"])

        begins <- readIORef beginDictsRef
        HM.lookup "db" (begins !! 0)          `shouldBe` Just (PsString "analytics")
        HM.lookup "tx_timeout" (begins !! 0)  `shouldBe` Just (PsInteger 2500)
        HM.lookup "tx_metadata" (begins !! 0) `shouldBe` Just (PsDictionary (HM.singleton "trace" (PsString "abc")))
        HM.lookup "bookmarks" (begins !! 0)   `shouldBe` Just (PsList (V.fromList [PsString "seed-bm", PsString "extra-bm"]))

  it "queryLogger and notificationHandler isolate synchronous IOExceptions inside withConnection (no query failure or retry)" $ liftIO $ do
    runCallsRef <- newIORef (0 :: Int)
    let notifPs = PsDictionary $ HM.fromList
          [ ("code", PsString "Neo.ClientNotification.Test")
          , ("title", PsString "notice")
          , ("description", PsString "desc")
          , ("severity", PsString "INFORMATION")
          ]
        handler (0x10, _) = do
          atomicModifyIORef' runCallsRef (\c -> (c + 1, ()))
          pure $ MockSend [RSuccess (HM.singleton "fields" (PsList (V.singleton (PsString "v"))))]
        handler (0x3F, _) =
          pure $ MockSend
            [ RRecord (V.singleton (BoltInteger 42))
            , RSuccess (HM.singleton "notifications" (PsList (V.singleton notifPs)))
            ]
        handler _ = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      let cfg = def
            { host = "127.0.0.1", port = port, use_tls = False, timeout = 2000
            , queryLogger         = Just (\_ _ -> throwIO (userError "broken log pipe"))
            , notificationHandler = Just (\_ -> throwIO (userError "broken notif sink"))
            }
      vc <- case validateConfig cfg of
        Val.Success v -> pure v
        Val.Failure e -> fail (show e)
      bracket (createPool vc (defaultPoolConfig { validationStrategy = NeverPing })) destroyPool $ \pool -> do
        res <- withConnection pool $ \conn ->
          runBolt conn $ queryOneWith (field "v" int64) "CREATE (:X) RETURN 42 AS v" mempty
        res `shouldBe` Right 42
        -- Crucially, withConnection must NOT have retried the query
        readIORef runCallsRef >>= (`shouldBe` 1)

  it "CheckedOutConnection releaseConnection and releaseConnectionOnError are idempotent" $ liftIO $ do
    withMockBoltServer (\_ -> pure (Just (RSuccess HM.empty))) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let pc = defaultPoolConfig { maxConnections = 1, validationStrategy = NeverPing }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        bpRetryConfig pool `shouldBe` defaultRetryConfig
        coc1 <- acquireConnection pool
        releaseConnection coc1
        releaseConnection coc1
        releaseConnectionOnError coc1
        cs1 <- poolCounters pool
        pcActive cs1 `shouldBe` 0

        coc2 <- acquireConnection pool
        releaseConnectionOnError coc2
        releaseConnectionOnError coc2
        releaseConnection coc2
        cs2 <- poolCounters pool
        pcActive cs2 `shouldBe` 0

        -- Pool with maxConnections=1 remains healthy after double releases
        withConnection pool (\_ -> pure (99 :: Int)) >>= (`shouldBe` 99)

  it "withRoutingTxOutcome and withSessionTxOutcome invalidate and fail over when BEGIN hits NotALeader or stale empty writers" $ liftIO $ do
    goodBeginsRef <- newIORef (0 :: Int)
    bodyCallsRef  <- newIORef (0 :: Int)
    withMockBoltServer (\tag -> case tag of
        0x11 -> atomicModifyIORef' goodBeginsRef (\c -> (c + 1, ())) >> pure (Just (RSuccess HM.empty))
        0x12 -> pure (Just (RSuccess (HM.singleton "bookmark" (PsString "bm-failover"))))
        _    -> pure (Just (RSuccess HM.empty))
      ) $ \goodPort -> do
      let goodAddr = "127.0.0.1:" <> T.pack (show goodPort)
      withMockBoltServer (\tag -> case tag of
          0x11 -> pure (Just (RFailure (Failure "Neo.ClientError.Cluster.NotALeader" "demoted leader")))
          _    -> pure (Just (RSuccess HM.empty))
        ) $ \stalePort -> do
        let staleAddr = "127.0.0.1:" <> T.pack (show stalePort)
        routeCallsRef <- newIORef (0 :: Int)
        phaseRef      <- newIORef (1 :: Int)
        let rHandler 0x66 = do
              n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
              ph <- readIORef phaseRef
              case ph of
                -- Phase 1: first table points to demoted leader, refreshed table points to good leader
                1 -> let w = if n == 1 then staleAddr else goodAddr
                     in pure $ Just $ mkRoutingTableResp 300 [goodAddr] [w] [w]
                -- Phase 2: first table has empty writers, refreshed table points to good leader
                _ -> let ws = if n == 1 then [] else [goodAddr]
                     in pure $ Just $ mkRoutingTableResp 300 [goodAddr] [goodAddr] ws
            rHandler _ = pure (Just (RSuccess HM.empty))
        withMockBoltServer rHandler $ \routerPort -> do
          vc <- mkLoopbackConfig routerPort 2000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
          -- 1. withRoutingTxOutcome fails over on BEGIN NotALeader without running callback twice
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            rpRoutingDb rp `shouldBe` Nothing
            out <- withRoutingTxOutcome rp defaultTxConfig $ \_ -> do
              atomicModifyIORef' bodyCallsRef (\c -> (c + 1, ()))
              pure (111 :: Int, CommitTx)
            case out of
              TxCommitted 111 (Just "bm-failover") -> pure ()
              other -> expectationFailure (show other)
            readIORef routeCallsRef >>= (`shouldBe` 2)
            readIORef bodyCallsRef  >>= (`shouldBe` 1)
            readIORef goodBeginsRef >>= (`shouldBe` 1)

          -- 2. withSessionTxOutcome on RoutedPool fails over on BEGIN NotALeader and updates bookmark
          writeIORef routeCallsRef 0
          writeIORef bodyCallsRef 0
          writeIORef goodBeginsRef 0
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            sess <- createRoutingSession rp defaultSessionConfig
            out <- withSessionTxOutcome sess defaultTxConfig $ \_ -> do
              atomicModifyIORef' bodyCallsRef (\c -> (c + 1, ()))
              pure (222 :: Int, CommitTx)
            case out of
              TxCommitted 222 (Just "bm-failover") -> pure ()
              other -> expectationFailure (show other)
            readIORef routeCallsRef >>= (`shouldBe` 2)
            readIORef bodyCallsRef  >>= (`shouldBe` 1)
            getLastBookmarks sess   >>= (`shouldBe` ["bm-failover"])

          -- 3. Stale cached routing table with empty writers triggers single pre-BEGIN refresh
          writeIORef phaseRef 2
          writeIORef routeCallsRef 0
          writeIORef bodyCallsRef 0
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            out <- withRoutingTxOutcome rp defaultTxConfig $ \_ -> do
              atomicModifyIORef' bodyCallsRef (\c -> (c + 1, ()))
              pure (333 :: Int, CommitTx)
            case out of
              TxCommitted 333 (Just "bm-failover") -> pure ()
              other -> expectationFailure (show other)
            readIORef routeCallsRef >>= (`shouldBe` 2)
            readIORef bodyCallsRef  >>= (`shouldBe` 1)
