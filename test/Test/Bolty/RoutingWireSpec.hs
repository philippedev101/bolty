module Test.Bolty.RoutingWireSpec
  ( routingWireSpec
  ) where

import           Test.Sandwich           hiding (Failure)

import           Control.Concurrent      (newEmptyMVar, takeMVar, threadDelay, tryPutMVar)
import           Control.Exception       (IOException, SomeException, bracket, fromException, try)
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
import           Database.Bolty.Internal (Failure(..), Response(..))

import           Test.Bolty.MockServer   (MockReply(..), MockServerOpts(..), defaultMockOpts,
                                          mkLoopbackConfig, mkRoutingTableResp, withMockBoltServer,
                                          withMockBoltServerCustom, withMockBoltServerMsg,
                                          withMockBoltServerOnGoodbye, withRefusingPort)


routingWireSpec :: TopSpec
routingWireSpec = describe "RoutingPool runtime behaviors (mock TCP)" $ do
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
          try @Error (withRoutingTxOutcome rp defaultTxConfig { txDatabase = Just "other" } (\_ -> pure ((), CommitTx))) >>= \case
            Left (WrongMessageFormat _) -> pure ()
            other -> expectationFailure (show other)

          withRoutingTxOutcome rp defaultTxConfig (\_ -> pure (5 :: Int, CommitTx)) >>= \case
            TxCommitted 5 (Just "bm-rt") -> pure ()
            other -> expectationFailure (show other)
          readIORef beginDbRef >>= (`shouldBe` Just (PsString "analytics"))

          withRoutingTxOutcome rp defaultTxConfig (\_ -> pure (6 :: Int, RollbackTx)) >>= \case
            TxRolledBack 6 -> pure ()
            other -> expectationFailure (show other)

          writeIORef commitModeRef "not-leader"
          try @Error (withRoutingTxOutcome rp defaultTxConfig (\_ -> pure (7 :: Int, CommitTx))) >>= \case
            Left (ResponseErrorFailure "Neo.ClientError.Cluster.NotALeader" _) -> pure ()
            other -> expectationFailure (show other)
          writeIORef commitModeRef "ok"
          withRoutingConnection rp ReadAccess (\_ -> pure ())
          readIORef routeCallsRef >>= (`shouldBe` 2)

          writeIORef commitModeRef "drop"
          withRoutingTxOutcome rp defaultTxConfig (\_ -> pure (8 :: Int, CommitTx)) >>= \case
            TxCommitUnconfirmed 8 _ -> pure ()
            other -> expectationFailure (show other)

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

  it "withRoutingTxOutcome invalidates and fails over when BEGIN hits NotALeader or stale empty writers" $ liftIO $ do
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
                1 -> let w = if n == 1 then staleAddr else goodAddr
                     in pure $ Just $ mkRoutingTableResp 300 [goodAddr] [w] [w]
                _ -> let ws = if n == 1 then [] else [goodAddr]
                     in pure $ Just $ mkRoutingTableResp 300 [goodAddr] [goodAddr] ws
            rHandler _ = pure (Just (RSuccess HM.empty))
        withMockBoltServer rHandler $ \routerPort -> do
          vc <- mkLoopbackConfig routerPort 2000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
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
