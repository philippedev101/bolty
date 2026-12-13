module Test.Bolty.SessionWireSpec
  ( sessionWireSpec
  ) where

import           Test.Sandwich           hiding (Failure)

import           Control.Exception       (IOException, bracket, throwIO, try)
import           Control.Monad.IO.Class  (liftIO)
import qualified Data.HashMap.Strict     as HM
import           Data.IORef              (atomicModifyIORef', newIORef, readIORef, writeIORef)
import           Data.PackStream.Ps      (Ps(..))
import qualified Data.Text               as T
import qualified Data.Vector             as V

import           Database.Bolty
import           Database.Bolty.Internal (Failure(..), Response(..))

import           Test.Bolty.MockServer   (MockReply(..), defaultMockOpts, mkLoopbackConfig,
                                          mkRoutingTableResp, withMockBoltServer,
                                          withMockBoltServerCustom, withMockBoltServerMsg)


sessionWireSpec :: TopSpec
sessionWireSpec = describe "Session managedTransaction (mock TCP)" $ do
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
        try @Error (withSessionTxOutcome sess defaultTxConfig { txDatabase = Just "other" } (\_ -> pure ((), CommitTx))) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure (show other)

        let cfg = defaultTxConfig
              { txTimeout   = Just 2500
              , txMetadata  = HM.singleton "trace" (PsString "abc")
              , txBookmarks = V.singleton "extra-bm"
              }
        v <- withSessionTxConfig sess cfg (\_ -> pure (42 :: Int))
        v `shouldBe` 42
        getLastBookmarks sess >>= (`shouldBe` ["sbm-1"])

        withSessionTxOutcome sess defaultTxConfig (\_ -> pure (7 :: Int, RollbackTx)) >>= \case
          TxRolledBack 7 -> pure ()
          other -> expectationFailure (show other)
        getLastBookmarks sess >>= (`shouldBe` ["sbm-1"])

        withSessionTxOutcome sess defaultTxConfig (\_ -> pure (8 :: Int, CommitTx)) >>= \case
          TxCommitted 8 (Just "sbm-2") -> pure ()
          other -> expectationFailure (show other)
        getLastBookmarks sess >>= (`shouldBe` ["sbm-2"])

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

  it "withSessionTxOutcome on RoutedPool fails over when BEGIN hits NotALeader and updates bookmark" $ liftIO $ do
    bodyCallsRef <- newIORef (0 :: Int)
    withMockBoltServer (\tag -> case tag of
        0x12 -> pure (Just (RSuccess (HM.singleton "bookmark" (PsString "bm-sess-fo"))))
        _    -> pure (Just (RSuccess HM.empty))
      ) $ \goodPort -> do
      let goodAddr = "127.0.0.1:" <> T.pack (show goodPort)
      withMockBoltServer (\tag -> case tag of
          0x11 -> pure (Just (RFailure (Failure "Neo.ClientError.Cluster.NotALeader" "demoted leader")))
          _    -> pure (Just (RSuccess HM.empty))
        ) $ \stalePort -> do
        let staleAddr = "127.0.0.1:" <> T.pack (show stalePort)
        routeCallsRef <- newIORef (0 :: Int)
        let rHandler 0x66 = do
              n <- atomicModifyIORef' routeCallsRef (\c -> (c + 1, c + 1))
              let w = if n == 1 then staleAddr else goodAddr
              pure $ Just $ mkRoutingTableResp 300 [goodAddr] [w] [w]
            rHandler _ = pure (Just (RSuccess HM.empty))
        withMockBoltServer rHandler $ \routerPort -> do
          vc <- mkLoopbackConfig routerPort 2000 Nothing
          let rpc = defaultRoutingPoolConfig { poolConfig = defaultPoolConfig { validationStrategy = NeverPing } }
          bracket (createRoutingPool vc rpc) destroyRoutingPool $ \rp -> do
            sess <- createRoutingSession rp defaultSessionConfig
            out <- withSessionTxOutcome sess defaultTxConfig $ \_ -> do
              atomicModifyIORef' bodyCallsRef (\c -> (c + 1, ()))
              pure (222 :: Int, CommitTx)
            case out of
              TxCommitted 222 (Just "bm-sess-fo") -> pure ()
              other -> expectationFailure (show other)
            readIORef routeCallsRef >>= (`shouldBe` 2)
            readIORef bodyCallsRef  >>= (`shouldBe` 1)
            getLastBookmarks sess   >>= (`shouldBe` ["bm-sess-fo"])
