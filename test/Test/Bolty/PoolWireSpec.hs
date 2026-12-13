module Test.Bolty.PoolWireSpec
  ( poolWireSpec
  ) where

import           Test.Sandwich           hiding (Failure)

import           Control.Concurrent      (forkIO, newEmptyMVar, putMVar, takeMVar, threadDelay,
                                          tryTakeMVar)
import           Control.Exception       (IOException, SomeException, bracket, fromException,
                                          throwIO, try)
import           Control.Monad.IO.Class  (liftIO)
import           Data.Default            (def)
import qualified Data.HashMap.Strict     as HM
import           Data.IORef              (atomicModifyIORef', newIORef, readIORef, writeIORef)
import           Data.PackStream.Ps      (Ps(..))
import           Data.Text               (Text)
import qualified Data.Vector             as V
import qualified System.Timeout          as Timeout
import qualified Validation              as Val

import           Database.Bolty
import           Database.Bolty.Internal (Failure(..), Response(..))

import           Test.Bolty.MockServer   (MockReply(..), defaultMockOpts, mkLoopbackConfig,
                                          withMockBoltServer, withMockBoltServerCustom,
                                          withMockBoltServerMsg, withMockBoltServerOnGoodbye)


poolWireSpec :: TopSpec
poolWireSpec = describe "BoltPool runtime lifecycle (mock TCP)" $ do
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

  it "withPoolTxConfig, withTransaction', and withReadTransaction' forward TxConfig, recover stale BEGIN, reuse rolled-back conn, fail fast on NotALeader, and do not retry COMMIT timeout" $ liftIO $ do
    beginCountRef <- newIORef (0 :: Int)
    beginDictRef  <- newIORef (Nothing :: Maybe (HM.HashMap Text Ps))
    actionCountRef <- newIORef (0 :: Int)
    helloCountRef <- newIORef (0 :: Int)
    modeRef <- newIORef ("normal" :: String)
    let handler (0x01, _) = atomicModifyIORef' helloCountRef (\n -> (n + 1, ())) >> pure (Just (RSuccess HM.empty))
        handler (0x11, fs) = do
          case fs V.!? 0 of
            Just (PsDictionary m) -> writeIORef beginDictRef (Just m)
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
        -- Custom TxConfig fields forwarded on BEGIN by withPoolTxConfig
        let customTx = defaultTxConfig
              { txMode      = ReadAccess
              , txTimeout   = Just 4200
              , txMetadata  = HM.singleton "req" (PsString "p-1")
              , txDatabase  = Just "analytics"
              , txImpUser   = Just "alice"
              }
        withPoolTxConfig customTx pool (\_ -> pure (55 :: Int)) >>= (`shouldBe` 55)
        readIORef beginDictRef >>= \case
          Just m -> do
            HM.lookup "mode" m        `shouldBe` Just (PsString "r")
            HM.lookup "tx_timeout" m  `shouldBe` Just (PsInteger 4200)
            HM.lookup "tx_metadata" m `shouldBe` Just (PsDictionary (HM.singleton "req" (PsString "p-1")))
            HM.lookup "db" m          `shouldBe` Just (PsString "analytics")
            HM.lookup "imp_user" m    `shouldBe` Just (PsString "alice")
          Nothing -> expectationFailure "Expected BEGIN dictionary"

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
        readIORef beginDictRef >>= (\m -> (m >>= HM.lookup "mode") `shouldBe` Just (PsString "r"))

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

        withConnection pool (\_ -> pure (99 :: Int)) >>= (`shouldBe` 99)
