module Test.Bolty.WireConnSpec
  ( wireConnSpec
  ) where

import           Test.Sandwich           hiding (Failure)

import           Control.Concurrent      (forkIO, killThread, newEmptyMVar, putMVar, takeMVar,
                                          threadDelay, tryPutMVar)
import           Control.Exception       (AsyncException(..), SomeException, bracket, finally,
                                          fromException, throwIO, try)
import           Control.Monad           (void)
import           Control.Monad.IO.Class  (liftIO)
import qualified Data.ByteString         as BS
import           Data.Default            (def)
import qualified Data.HashMap.Strict     as HM
import           Data.Int                (Int64)
import           Data.IORef              (atomicModifyIORef', newIORef, readIORef, writeIORef)
import           Data.PackStream         (PackStream(..), PackStreamError(ReservedTag), Ps(..),
                                          pack)
import qualified Data.Text               as T
import qualified Data.Vector             as V
import           Data.Word               (Word8)
import qualified System.Timeout          as Timeout
import qualified Validation              as Val

import           Database.Bolty
import           Database.Bolty.Internal (Begin(..), Failure(..), Response(..), ServerState(..),
                                          beginTx, chunkMessage, commitTx, fireStreamLogger,
                                          getState, requestDiscardIO, requestPullBatchIO,
                                          requestRunStreamWithModeDbIO, requestRunStreamWithModeIO,
                                          rollbackTx, setState, successQid, tryRollback)
import qualified Database.Bolty.ResultSet as RS

import           Test.Bolty.MockServer   (MockReply(..), MockServerOpts(..), defaultMockOpts,
                                          mkLoopbackConfig, withMockBoltServer,
                                          withMockBoltServerCustom, withSilentTcpServer)


wireConnSpec :: TopSpec
wireConnSpec = do
  pipeAndHandshakeWireTests
  connectionQueryAndStreamWireTests
  txOutcomeWireTests


-- ---------------------------------------------------------------------------
-- Pipe framing, NOOPs, timeouts, handshakes, hints, auth, telemetry
-- ---------------------------------------------------------------------------

pipeAndHandshakeWireTests :: TopSpec
pipeAndHandshakeWireTests = describe "Pipe wire protocol & handshakes (mock TCP)" $ do
  it "wire timeout throws TimeOut (not IOException)" $ liftIO $
    withSilentTcpServer $ \port -> do
      vc <- mkLoopbackConfig port 100 Nothing
      res <- try @Error (connect vc)
      case res of
        Left (TimeOut _) -> pure ()
        Left other       -> expectationFailure ("Expected TimeOut, got: " <> show other)
        Right conn       -> close conn >> expectationFailure "Expected connect to time out"

  it "receiveResponseIO skips leading and interleaved 0x0000 NOOP chunks and handles >65KB multi-chunk records" $ liftIO $ do
    let bigText = T.replicate 70_000 "A"
        recBytes = chunkMessage (pack (toPs (RRecord (V.singleton (BoltString bigText)))))
        succBytes = chunkMessage (pack (toPs (RSuccess HM.empty)))
        noop = BS.pack [0x00, 0x00]
        handler (0x10, _) = pure $ MockSendRaw (noop <> noop <> chunkMessage (pack (toPs (RSuccess (HM.singleton "fields" (PsList (V.singleton (PsString "big"))))))))
        handler (0x3F, _) = pure $ MockSendRaw (noop <> recBytes <> noop <> noop <> succBytes)
        handler _         = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 3000 Nothing
      bracket (connect vc) close $ \conn -> do
        res <- runBolt conn $ queryOneWith (field "big" Database.Bolty.text) "RETURN $big" mempty
        case res of
          Right t -> T.length t `shouldBe` 70_000
          Left e  -> expectationFailure (show e)

  it "malformed PackStream response throws CannotReadResponse PackStreamError and marks connection Defunct" $ liftIO $ do
    let badFrame = BS.pack [0x00, 0x02, 0xDF, 0xFF, 0x00, 0x00]
        handler (0x0F, _) = pure $ MockSendRaw badFrame
        handler _         = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        r <- try @Error (reset conn)
        r `shouldBe` Left (CannotReadResponse (ReservedTag 0xDF))
        getState conn >>= (`shouldBe` Defunct)

  it "negotiates Bolt 4.4, 5.0, 5.1, and 5.3+ and reports typed Version via connectionVersion" $ liftIO $ do
    let runHandshakeCase verBytes = do
          msgsRef <- newIORef ([] :: [(Word8, V.Vector Ps)])
          let opts = (defaultMockOpts (\msg -> do
                        atomicModifyIORef' msgsRef (\xs -> (xs <> [msg], ()))
                        pure $ MockSend [RSuccess (HM.singleton "hints" (PsDictionary (HM.singleton "connection.recv_timeout_seconds" (PsInteger 45))))]
                      )) { msNegotiatedBytes = verBytes }
          withMockBoltServerCustom opts $ \port -> do
            let cfg = def { host = "127.0.0.1", port = port, use_tls = False, timeout = 2000, scheme = Basic "neo4j" "pw" }
            vc <- case validateConfig cfg of
              Val.Success v -> pure v
              Val.Failure e -> fail (show e)
            bracket (connect vc) close $ \conn -> do
              let hint = connectionServerIdleTimeout conn
                  ver  = connectionVersion conn
              msgs <- readIORef msgsRef
              pure (msgs, hint, ver)

    (msgs44, hint44, ver44) <- runHandshakeCase (BS.pack [0x00, 0x00, 0x04, 0x04])
    hint44 `shouldBe` Just 45
    ver44  `shouldBe` Version { major = 4, minor = 4 }
    case msgs44 of
      [(0x01, fs)] -> case fs V.!? 0 of
        Just (PsDictionary m) -> do
          HM.lookup "patch_bolt" m `shouldBe` Just (PsList (V.singleton (PsString "utc")))
          HM.lookup "scheme" m     `shouldBe` Just (PsString "basic")
        other -> expectationFailure (show other)
      other -> expectationFailure $ "Expected single HELLO for 4.4, got tags: " <> show (map fst other)

    (msgs50, _, ver50) <- runHandshakeCase (BS.pack [0x00, 0x00, 0x00, 0x05])
    ver50 `shouldBe` Version { major = 5, minor = 0 }
    case msgs50 of
      [(0x01, fs)] -> case fs V.!? 0 of
        Just (PsDictionary m) -> do
          HM.member "patch_bolt" m `shouldBe` False
          HM.member "bolt_agent" m `shouldBe` False
          HM.lookup "scheme" m     `shouldBe` Just (PsString "basic")
        other -> expectationFailure (show other)
      other -> expectationFailure $ "Expected single HELLO for 5.0, got tags: " <> show (map fst other)

    (msgs51, _, ver51) <- runHandshakeCase (BS.pack [0x00, 0x00, 0x01, 0x05])
    ver51 `shouldBe` Version { major = 5, minor = 1 }
    case msgs51 of
      [(0x01, fs), (0x6A, _)] -> case fs V.!? 0 of
        Just (PsDictionary m) -> do
          HM.member "scheme" m     `shouldBe` False
          HM.member "bolt_agent" m `shouldBe` False
        other -> expectationFailure (show other)
      other -> expectationFailure $ "Expected HELLO+LOGON for 5.1, got tags: " <> show (map fst other)

    (msgs54, _, ver54) <- runHandshakeCase (BS.pack [0x00, 0x00, 0x04, 0x05])
    ver54 `shouldBe` Version { major = 5, minor = 4 }
    case msgs54 of
      [(0x01, fs), (0x6A, lfs)] -> do
        case fs V.!? 0 of
          Just (PsDictionary m) -> case HM.lookup "bolt_agent" m of
            Just (PsDictionary ba) -> HM.member "product" ba `shouldBe` True
            other -> expectationFailure $ "Expected bolt_agent dict, got: " <> show other
          other -> expectationFailure (show other)
        case lfs V.!? 0 of
          Just (PsDictionary lm) -> do
            HM.lookup "scheme" lm      `shouldBe` Just (PsString "basic")
            HM.lookup "principal" lm   `shouldBe` Just (PsString "neo4j")
            HM.lookup "credentials" lm `shouldBe` Just (PsString "pw")
          other -> expectationFailure (show other)
      other -> expectationFailure $ "Expected HELLO+LOGON for 5.4, got tags: " <> show (map fst other)

    let runSchemeCase sc verBytes tout = do
          msgsRef <- newIORef ([] :: [(Word8, V.Vector Ps)])
          let opts = (defaultMockOpts (\msg -> atomicModifyIORef' msgsRef (\xs -> (xs <> [msg], ())) >> pure (MockSend [RSuccess HM.empty])))
                { msNegotiatedBytes = verBytes }
          withMockBoltServerCustom opts $ \port -> do
            let cfg = def { host = "127.0.0.1", port = port, use_tls = False, timeout = tout, scheme = sc }
            vc <- case validateConfig cfg of
              Val.Success v -> pure v
              Val.Failure e -> fail (show e)
            bracket (connect vc) close (\_ -> readIORef msgsRef)

    msgsKerb54 <- runSchemeCase (Kerberos "krb-ticket-b64") (BS.pack [0x00, 0x00, 0x04, 0x05]) (maxBound `div` 1_000)
    case msgsKerb54 of
      [(0x01, _), (0x6A, lfs)] -> lfs V.!? 0 `shouldBe` Just (PsDictionary $ HM.fromList
        [ ("scheme", PsString "kerberos")
        , ("principal", PsString "")
        , ("credentials", PsString "krb-ticket-b64")
        ])
      other -> expectationFailure $ "Expected Kerberos LOGON on 5.4, got: " <> show other

    msgsBearer54 <- runSchemeCase (Bearer "jwt-tok") (BS.pack [0x00, 0x00, 0x04, 0x05]) 2000
    case msgsBearer54 of
      [(0x01, _), (0x6A, lfs)] -> lfs V.!? 0 `shouldBe` Just (PsDictionary $ HM.fromList
        [ ("scheme", PsString "bearer")
        , ("credentials", PsString "jwt-tok")
        ])
      other -> expectationFailure $ "Expected Bearer LOGON on 5.4, got: " <> show other

    msgsKerb44 <- runSchemeCase (Kerberos "krb-44") (BS.pack [0x00, 0x00, 0x04, 0x04]) 2000
    case msgsKerb44 of
      [(0x01, fs)] -> case fs V.!? 0 of
        Just (PsDictionary m) -> do
          HM.lookup "scheme" m      `shouldBe` Just (PsString "kerberos")
          HM.lookup "principal" m   `shouldBe` Just (PsString "")
          HM.lookup "credentials" m `shouldBe` Just (PsString "krb-44")
        other -> expectationFailure (show other)
      other -> expectationFailure $ "Expected Kerberos HELLO on 4.4, got: " <> show other

  it "handshake throws UnsupportedServerVersion on 0x00000000 and AuthentificationFailed on LOGON failure" $ liftIO $ do
    let optsZero = (defaultMockOpts (\_ -> pure $ MockSend [RSuccess HM.empty]))
          { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x00, 0x00] }
    withMockBoltServerCustom optsZero $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      r <- try @Error (connect vc)
      case r of
        Left (UnsupportedServerVersion 0) -> pure ()
        Left other -> expectationFailure $ "Expected UnsupportedServerVersion 0, got: " <> show other
        Right c -> close c >> expectationFailure "Expected UnsupportedServerVersion"

    let handler (0x6A, _) = pure $ MockSend [RFailure (Failure "Neo.ClientError.Security.Unauthorized" "bad creds")]
        handler _         = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      r <- try @Error (connect vc)
      case r of
        Left AuthentificationFailed -> pure ()
        Left other -> expectationFailure $ "Expected AuthentificationFailed, got: " <> show other
        Right c -> close c >> expectationFailure "Expected AuthentificationFailed"

    let helloTransient (0x01, _) = pure $ MockSend [RFailure (Failure "Neo.TransientError.General.DatabaseUnavailable" "starting up")]
        helloTransient _         = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts helloTransient) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      try @Error (connect vc) >>= \case
        Left (ResponseErrorFailure "Neo.TransientError.General.DatabaseUnavailable" _) -> pure ()
        Left other -> expectationFailure (show other)
        Right c -> close c >> expectationFailure "Expected ResponseErrorFailure"

    let logonTransient (0x6A, _) = pure $ MockSend [RFailure (Failure "Neo.TransientError.General.DatabaseUnavailable" "restarting")]
        logonTransient _         = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts logonTransient) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      try @Error (connect vc) >>= \case
        Left (ResponseErrorFailure "Neo.TransientError.General.DatabaseUnavailable" _) -> pure ()
        Left other -> expectationFailure (show other)
        Right c -> close c >> expectationFailure "Expected ResponseErrorFailure"

    let opts44Transient = (defaultMockOpts helloTransient) { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x04, 0x04] }
    withMockBoltServerCustom opts44Transient $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      try @Error (connect vc) >>= \case
        Left (ResponseErrorFailure "Neo.TransientError.General.DatabaseUnavailable" _) -> pure ()
        Left other -> expectationFailure (show other)
        Right c -> close c >> expectationFailure "Expected ResponseErrorFailure"

    let opts44AuthFail = (defaultMockOpts (\(t, _) -> pure $ MockSend [if t == 0x01 then RFailure (Failure "Neo.ClientError.Security.Unauthorized" "bad") else RSuccess HM.empty]))
          { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x04, 0x04] }
    withMockBoltServerCustom opts44AuthFail $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      try @Error (connect vc) >>= \case
        Left AuthentificationFailed -> pure ()
        Left other -> expectationFailure (show other)
        Right c -> close c >> expectationFailure "Expected AuthentificationFailed"

    let invalidReqHandler targetTag (t, _) =
          pure $ MockSend [if t == targetTag then RFailure (Failure "Neo.ClientError.Request.Invalid" "bad req") else RSuccess HM.empty]
    mapM_ (\(label, opts) -> withMockBoltServerCustom opts $ \port -> do
        vc <- mkLoopbackConfig port 2000 Nothing
        try @Error (connect vc) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Request.Invalid" "bad req") -> pure ()
          Left other -> expectationFailure $ "Expected ResponseErrorFailure on " <> label <> ", got: " <> show other
          Right c -> close c >> expectationFailure ("Expected ResponseErrorFailure on " <> label)
      )
      [ ("5.4 HELLO", defaultMockOpts (invalidReqHandler 0x01))
      , ("5.4 LOGON", defaultMockOpts (invalidReqHandler 0x6A))
      , ("4.4 HELLO", (defaultMockOpts (invalidReqHandler 0x01)) { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x04, 0x04] })
      ]

    let ignoredOn targetTag (t, _) = pure $ MockSend [if t == targetTag then RIgnored else RSuccess HM.empty]
    mapM_ (\(label, opts) -> withMockBoltServerCustom opts $ \port -> do
        vc <- mkLoopbackConfig port 2000 Nothing
        try @Error (connect vc) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          Left other -> expectationFailure $ "Expected WrongMessageFormat on " <> label <> ", got: " <> show other
          Right c -> close c >> expectationFailure ("Expected WrongMessageFormat on " <> label)
      )
      [ ("5.4 HELLO", defaultMockOpts (ignoredOn 0x01))
      , ("5.4 LOGON", defaultMockOpts (ignoredOn 0x6A))
      , ("4.4 HELLO", (defaultMockOpts (ignoredOn 0x01)) { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x04, 0x04] })
      ]

  it "sendTelemetry sends 0x54 on Bolt 5.4 when telemetry.enabled=true, skips when absent or Bolt 5.3; logoff rejected on 5.0" $ liftIO $ do
    let telHints = HM.singleton "hints" (PsDictionary (HM.singleton "telemetry.enabled" (PsBoolean True)))
    tags54 <- newIORef ([] :: [Word8])
    withMockBoltServerCustom (defaultMockOpts (\(t, _) -> do
        atomicModifyIORef' tags54 (\xs -> (xs <> [t], ()))
        pure $ MockSend [RSuccess (if t == 0x01 then telHints else HM.empty)]
      )) $ \p54 -> do
      vc <- mkLoopbackConfig p54 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        writeIORef tags54 []
        sendTelemetry conn ManagedTransactions
        readIORef tags54 >>= (`shouldBe` [0x54])

    tagsNoHint <- newIORef ([] :: [Word8])
    withMockBoltServerCustom (defaultMockOpts (\(t, _) -> atomicModifyIORef' tagsNoHint (\xs -> (xs <> [t], ())) >> pure (MockSend [RSuccess HM.empty]))) $ \pNoHint -> do
      vc <- mkLoopbackConfig pNoHint 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        writeIORef tagsNoHint []
        sendTelemetry conn ManagedTransactions
        readIORef tagsNoHint >>= (`shouldBe` [])

    tags53 <- newIORef ([] :: [Word8])
    let opts53 = (defaultMockOpts (\(t, _) -> atomicModifyIORef' tags53 (\xs -> (xs <> [t], ())) >> pure (MockSend [RSuccess (if t == 0x01 then telHints else HM.empty)])))
          { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x03, 0x05] }
    withMockBoltServerCustom opts53 $ \p53 -> do
      vc <- mkLoopbackConfig p53 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        writeIORef tags53 []
        sendTelemetry conn ManagedTransactions
        readIORef tags53 >>= (`shouldBe` [])

    let opts50 = (defaultMockOpts (\_ -> pure (MockSend [RSuccess HM.empty])))
          { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x00, 0x05] }
    withMockBoltServerCustom opts50 $ \p50 -> do
      vc <- mkLoopbackConfig p50 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        r <- try @Error (logoff conn)
        case r of
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure $ "Expected WrongMessageFormat on Bolt 5.0 logoff, got: " <> show other

  it "reset rejects Defunct/Disconnected/Authentication, ping returns False in Authentication, and async exception marks connection Defunct" $ liftIO $ do
    beginArrived <- newEmptyMVar
    stallBeginRef <- newIORef False
    let handler 0x11 = do
          st <- readIORef stallBeginRef
          if st
            then void (tryPutMVar beginArrived ()) >> threadDelay 5_000_000 >> pure (Just (RSuccess HM.empty))
            else pure (Just (RSuccess HM.empty))
        handler _ = pure (Just (RSuccess HM.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        logoff conn
        try @Error (reset conn) >>= \case
          Left (InvalidState Authentication "RESET") -> pure ()
          other -> expectationFailure (show other)
        ping conn >>= (`shouldBe` False)
        getState conn >>= (`shouldBe` Authentication)
        logon conn None
        getState conn >>= (`shouldBe` Ready)

        setState conn Defunct
        try @Error (reset conn) >>= \case
          Left (InvalidState Defunct "RESET") -> pure ()
          other -> expectationFailure (show other)
        close conn
        try @Error (reset conn) >>= \case
          Left (InvalidState Disconnected "RESET") -> pure ()
          other -> expectationFailure (show other)

      writeIORef stallBeginRef True
      bracket (connect vc) close $ \conn -> do
        doneVar <- newEmptyMVar
        tid <- forkIO $ do
          r <- try @SomeException (beginTx conn (Begin V.empty Nothing HM.empty WriteAccess Nothing Nothing))
          putMVar doneVar r
        (Timeout.timeout 2_000_000 (takeMVar beginArrived) >>= (`shouldBe` Just ()))
          `finally` killThread tid
        res <- Timeout.timeout 2_000_000 (takeMVar doneVar)
        case res of
          Just (Left e) | Just ThreadKilled <- fromException @AsyncException e -> pure ()
          other -> expectationFailure $ "Expected ThreadKilled, got: " <> show other
        getState conn >>= (`shouldBe` Defunct)


-- ---------------------------------------------------------------------------
-- Connection timedQuery, GrowVec multi-batch PULL, error paths, streaming
-- ---------------------------------------------------------------------------

connectionQueryAndStreamWireTests :: TopSpec
connectionQueryAndStreamWireTests = describe "Connection timedQuery, multi-batch PULL, callbacks & streaming primitives" $ do
  it "timedQuery accumulates >64 rows across multiple has_more=true PULL batches with qid and fires queryLogger + notificationHandler" $ liftIO $ do
    pullReqsRef <- newIORef ([] :: [Ps])
    pullBatchRef <- newIORef (0 :: Int)
    qLogsRef <- newIORef ([] :: [QueryLog])
    notifsRef <- newIORef ([] :: [Notification])
    let notifPs = PsDictionary $ HM.fromList
          [ ("code", PsString "Neo.ClientNotification.Test")
          , ("title", PsString "Test notice")
          , ("description", PsString "desc")
          , ("severity", PsString "INFORMATION")
          ]
        batchRows 1 = [RRecord (V.singleton (BoltInteger i)) | i <- [0 .. 49]]
        batchRows 2 = [RRecord (V.singleton (BoltInteger i)) | i <- [50 .. 99]]
        batchRows _ = [RRecord (V.singleton (BoltInteger i)) | i <- [100 .. 129]]
        handler (0x10, _) = pure $ MockSend [RSuccess $ HM.fromList
          [ ("fields", PsList (V.singleton (PsString "i")))
          , ("t_first", PsInteger 4)
          , ("qid", PsInteger 3)
          ]]
        handler (0x3F, fs) = do
          mapM_ (\p -> atomicModifyIORef' pullReqsRef (\xs -> (xs <> [p], ()))) (V.toList fs)
          b <- atomicModifyIORef' pullBatchRef (\c -> (c + 1, c + 1))
          let meta = if b < 3
                then HM.singleton "has_more" (PsBoolean True)
                else HM.fromList [("t_last", PsInteger 9), ("notifications", PsList (V.singleton notifPs))]
          pure $ MockSend (batchRows b <> [RSuccess meta])
        handler _ = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      let cfg = def
            { host = "127.0.0.1", port = port, use_tls = False, timeout = 3000
            , queryLogger = Just (\ql _ -> atomicModifyIORef' qLogsRef (\xs -> (xs <> [ql], ())))
            , notificationHandler = Just (\n -> atomicModifyIORef' notifsRef (\xs -> (xs <> [n], ())))
            }
      vc <- case validateConfig cfg of
        Val.Success v -> pure v
        Val.Failure e -> fail (show e)
      bracket (connect vc) close $ \conn -> do
        rows <- runBolt conn $ withBoltTransaction $
          queryWith (field "i" int64) "UNWIND range(0,129) AS i RETURN i" mempty
        rows `shouldBe` Right (V.fromList [0 .. 129 :: Int64])

        pullReqs <- readIORef pullReqsRef
        length pullReqs `shouldBe` 3
        case pullReqs !! 1 of
          PsDictionary m -> HM.lookup "qid" m `shouldBe` Just (PsInteger 3)
          other -> expectationFailure (show other)

        readIORef qLogsRef >>= \case
          [ql] -> do
            qlRowCount ql    `shouldBe` 130
            qlServerFirst ql `shouldBe` 4
            qlServerLast ql  `shouldBe` 9
          other -> expectationFailure $ "Expected 1 query log, got " <> show (length other)
        notifs <- readIORef notifsRef
        map nCode notifs `shouldBe` ["Neo.ClientNotification.Test"]

  it "timedQuery handles pipelined RUN RFailure+RIgnored (resets auto-commit, preserves Failed in explicit tx) and mid-PULL failure" $ liftIO $ do
    errLogsRef <- newIORef ([] :: [T.Text])
    modeRef <- newIORef ("run-fail" :: String)
    let errLogger qel = atomicModifyIORef' errLogsRef (\xs -> (xs <> [qelCypher qel], ()))
        handler (0x10, _) = do
          m <- readIORef modeRef
          case m of
            "run-fail" -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.SyntaxError" "bad")]
            _          -> pure $ MockSend [RSuccess (HM.singleton "fields" (PsList (V.singleton (PsString "x"))))]
        handler (0x3F, _) = do
          m <- readIORef modeRef
          case m of
            "run-fail"  -> pure $ MockSend [RIgnored]
            "pull-fail" -> pure $ MockSend
              [ RRecord (V.singleton (BoltInteger 1))
              , RFailure (Failure "Neo.TransientError.Transaction.Terminated" "killed mid-pull")
              ]
            _ -> pure $ MockSend [RSuccess HM.empty]
        handler _ = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 (Just errLogger)
      bracket (connect vc) close $ \conn -> do
        r1 <- try @Error $ runBolt conn (execute "BAD CYPHER" mempty)
        case r1 of
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` Ready)

        writeIORef modeRef "pull-fail"
        r2 <- try @Error $ runBolt conn (queryResult "RETURN 1" mempty)
        case r2 of
          Left (ResponseErrorFailure "Neo.TransientError.Transaction.Terminated" _) -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` Ready)

        writeIORef modeRef "run-fail"
        beginTx conn (Begin V.empty Nothing HM.empty WriteAccess Nothing Nothing)
        r3 <- try @Error $ runBolt conn (execute "BAD IN TX" mempty)
        case r3 of
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` Failed)
        reset conn
        getState conn >>= (`shouldBe` Ready)

        logged <- readIORef errLogsRef
        logged `shouldBe` ["BAD CYPHER", "RETURN 1", "BAD IN TX"]

  it "withTxErrorLog logs BEGIN/COMMIT/ROLLBACK failures while tryRollback cleanup does not log" $ liftIO $ do
    loggedRef <- newIORef ([] :: [T.Text])
    failTagRef <- newIORef (0x00 :: Word8)
    let errLogger qel = atomicModifyIORef' loggedRef (\xs -> (xs <> [qelCypher qel], ()))
        handler tag = do
          ft <- readIORef failTagRef
          if tag == ft
            then pure (Just (RFailure (Failure "Neo.ClientError.Transaction.Invalid" "mock tx failure")))
            else pure (Just (RSuccess HM.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 (Just errLogger)
      bracket (connect vc) close $ \conn -> do
        writeIORef failTagRef 0x11
        try @Error (beginTx conn (Begin V.empty Nothing HM.empty WriteAccess Nothing Nothing)) >>= \case
          Left (ResponseErrorFailure _ _) -> pure ()
          other -> expectationFailure (show other)

        writeIORef failTagRef 0x12
        beginTx conn (Begin V.empty Nothing HM.empty WriteAccess Nothing Nothing)
        try @Error (commitTx conn) >>= \case
          Left (ResponseErrorFailure _ _) -> pure ()
          other -> expectationFailure (show other)

        writeIORef failTagRef 0x13
        beginTx conn (Begin V.empty Nothing HM.empty WriteAccess Nothing Nothing)
        try @Error (rollbackTx conn) >>= \case
          Left (ResponseErrorFailure _ _) -> pure ()
          other -> expectationFailure (show other)

        writeIORef failTagRef 0x00
        beginTx conn (Begin V.empty Nothing HM.empty WriteAccess Nothing Nothing)
        writeIORef failTagRef 0x13
        tryRollback conn
        getState conn >>= (`shouldBe` Ready)

        readIORef loggedRef >>= (`shouldBe` ["BEGIN", "COMMIT", "ROLLBACK"])

  it "streaming primitives verify wire mode, optional db, qid, final batch, multi-frame DISCARD, invalid batchSize & fireStreamLogger" $ liftIO $ do
    runExtrasRef   <- newIORef ([] :: [Ps])
    discardReqsRef <- newIORef ([] :: [Ps])
    qLogsRef       <- newIORef ([] :: [QueryLog])
    notifsRef      <- newIORef ([] :: [Notification])
    inTxRef        <- newIORef False
    pullMoreRef    <- newIORef True
    discardStepRef <- newIORef (0 :: Int)
    let notifPs = PsDictionary $ HM.fromList
          [ ("code", PsString "Neo.ClientNotification.StreamTest")
          , ("title", PsString "Stream notice")
          , ("description", PsString "desc")
          , ("severity", PsString "INFORMATION")
          ]
        handler (0x11, _) = writeIORef inTxRef True >> pure (MockSend [RSuccess HM.empty])
        handler (0x12, _) = writeIORef inTxRef False >> pure (MockSend [RSuccess HM.empty])
        handler (0x10, fs) = do
          case fs V.!? 2 of
            Just ex -> atomicModifyIORef' runExtrasRef (\xs -> (xs <> [ex], ()))
            Nothing -> pure ()
          inTx <- readIORef inTxRef
          let base = [("fields", PsList (V.singleton (PsString "v"))), ("t_first", PsInteger 2)]
              meta = HM.fromList (if inTx then ("qid", PsInteger 5) : base else base)
          pure $ MockSend [RSuccess meta]
        handler (0x3F, _) = do
          more <- readIORef pullMoreRef
          let meta = if more
                then HM.singleton "has_more" (PsBoolean True)
                else HM.fromList [("t_last", PsInteger 11), ("notifications", PsList (V.singleton notifPs))]
          pure $ MockSend [RRecord (V.singleton (BoltInteger 10)), RSuccess meta]
        handler (0x2F, fs) = do
          mapM_ (\p -> atomicModifyIORef' discardReqsRef (\xs -> (xs <> [p], ()))) (V.toList fs)
          step <- atomicModifyIORef' discardStepRef (\c -> (c + 1, c + 1))
          if step == 1
            then pure $ MockSend [RSuccess (HM.singleton "has_more" (PsBoolean True))]
            else pure $ MockSend [RSuccess (HM.fromList [("t_last", PsInteger 7), ("notifications", PsList (V.singleton notifPs))])]
        handler _ = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      let cfg = def
            { host = "127.0.0.1", port = port, use_tls = False, timeout = 2000
            , queryLogger         = Just (\ql _ -> atomicModifyIORef' qLogsRef (\xs -> (xs <> [ql], ())))
            , notificationHandler = Just (\n -> atomicModifyIORef' notifsRef (\xs -> (xs <> [n], ())))
            }
      vc <- case validateConfig cfg of
        Val.Success v -> pure v
        Val.Failure e -> fail (show e)
      bracket (connect vc) close $ \conn -> do
        try @Error (requestPullBatchIO conn 0 Nothing False) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure $ "Expected WrongMessageFormat for batchSize=0, got: " <> show (fmap (const ()) other)
        try @Error (requestPullBatchIO conn (-2) Nothing False) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure $ "Expected WrongMessageFormat for batchSize=-2, got: " <> show (fmap (const ()) other)

        beginTx conn (Begin V.empty Nothing HM.empty ReadAccess Nothing Nothing)
        (sr, isExp) <- requestRunStreamWithModeIO conn ReadAccess "RETURN 10 AS v" HM.empty
        isExp `shouldBe` True
        successQid sr `shouldBe` Just 5
        (batch, hasMore, mMeta) <- requestPullBatchIO conn 1 (Just 5) True
        V.length batch `shouldBe` 1
        hasMore `shouldBe` True
        case mMeta of
          Nothing -> pure ()
          Just _  -> expectationFailure "Expected Nothing meta while has_more=true"
        finalMeta <- requestDiscardIO conn (Just 5) True
        fireStreamLogger conn "RETURN 10 AS v" HM.empty sr 1 finalMeta 5_000_000
        getState conn >>= (`shouldBe` TXready)
        _ <- commitTx conn
        getState conn >>= (`shouldBe` Ready)

        (srAuto, isExpAuto) <- requestRunStreamWithModeDbIO conn ReadAccess (Just "analytics") "RETURN 10 AS v" HM.empty
        isExpAuto `shouldBe` False
        successQid srAuto `shouldBe` Nothing
        (batchA, hasMoreA, _) <- requestPullBatchIO conn 1 Nothing False
        V.length batchA `shouldBe` 1
        hasMoreA `shouldBe` True
        getState conn >>= (`shouldBe` Streaming)
        _ <- requestDiscardIO conn Nothing False
        getState conn >>= (`shouldBe` Ready)

        writeIORef pullMoreRef False
        (srDone, _) <- requestRunStreamWithModeIO conn ReadAccess "RETURN 10 AS v" HM.empty
        successQid srDone `shouldBe` Nothing
        (batchDone, hasMoreDone, mMetaDone) <- requestPullBatchIO conn 10 Nothing False
        V.length batchDone `shouldBe` 1
        hasMoreDone `shouldBe` False
        case mMetaDone of
          Just m  -> m.t_last `shouldBe` 11
          Nothing -> expectationFailure "Expected Just QueryMeta when has_more=false"
        getState conn >>= (`shouldBe` Ready)

        readIORef runExtrasRef >>= \case
          [PsDictionary exTx, PsDictionary exAuto1, PsDictionary exAuto2] -> do
            exTx `shouldBe` HM.empty
            HM.lookup "mode" exAuto1 `shouldBe` Just (PsString "r")
            HM.lookup "db" exAuto1   `shouldBe` Just (PsString "analytics")
            HM.lookup "mode" exAuto2 `shouldBe` Just (PsString "r")
            HM.member "db" exAuto2   `shouldBe` False
          other -> expectationFailure (show other)

        readIORef discardReqsRef >>= \case
          [PsDictionary m1, PsDictionary m2, PsDictionary m3] -> do
            HM.lookup "qid" m1 `shouldBe` Just (PsInteger 5)
            HM.lookup "qid" m2 `shouldBe` Just (PsInteger 5)
            HM.member "qid" m3 `shouldBe` False
          other -> expectationFailure (show other)

        readIORef qLogsRef >>= \case
          [ql]  -> qlRowCount ql `shouldBe` 1
          other -> expectationFailure $ "Expected 1 query log, got " <> show (length other)
        readIORef notifsRef >>= \ns -> map nCode ns `shouldBe` ["Neo.ClientNotification.StreamTest"]


-- ---------------------------------------------------------------------------
-- TxConfig / TxDecision / TxOutcome wire tests (Connection + BoltPool)
-- ---------------------------------------------------------------------------

txOutcomeWireTests :: TopSpec
txOutcomeWireTests = describe "TxConfig / TxDecision / TxOutcome (Connection & BoltPool)" $ do
  it "withTxOutcome & withPoolTxOutcome handle CommitTx, RollbackTx (stat-gated), body failure, COMMIT failure (TxCommitUnconfirmed + Defunct), and stale BEGIN" $ liftIO $ do
    tagsRef       <- newIORef ([] :: [Word8])
    beginCountRef <- newIORef (0 :: Int)
    helloCountRef <- newIORef (0 :: Int)
    modeRef       <- newIORef ("read-ok" :: String)
    let handler (tag, _) = do
          atomicModifyIORef' tagsRef (\xs -> (xs <> [tag], ()))
          m <- readIORef modeRef
          case (tag, m) of
            (0x01, _) -> atomicModifyIORef' helloCountRef (\n -> (n + 1, ())) >> pure (MockSend [RSuccess HM.empty])
            (0x11, "drop-first-begin") -> do
              n <- atomicModifyIORef' beginCountRef (\c -> (c + 1, c + 1))
              if n == 1 then pure MockClose else pure (MockSend [RSuccess HM.empty])
            (0x10, "query-fail") -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Statement.SyntaxError" "bad")]
            (0x3F, "query-fail") -> pure $ MockSend [RIgnored]
            (0x10, _)            -> pure $ MockSend [RSuccess (HM.singleton "fields" (PsList (V.singleton (PsString "x"))))]
            (0x3F, "read-ok")    -> pure $ MockSend [RRecord (V.singleton (BoltInteger 1)), RSuccess HM.empty]
            (0x3F, "sys-update") -> pure $ MockSend [RSuccess (HM.singleton "stats" (PsDictionary (HM.singleton "system-updates" (PsInteger 1))))]
            (0x12, "commit-rfai") -> pure $ MockSend [RFailure (Failure "Neo.ClientError.Schema.ConstraintValidationFailed" "constraint")]
            (0x12, "commit-drop") -> pure MockClose
            (0x12, _)            -> pure $ MockSend [RSuccess (HM.singleton "bookmark" (PsString "bm-42"))]
            _                    -> pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      let runStatGated conn = do
            (rs, meta) <- runBolt conn $ queryResultMeta "RETURN 1 AS x" mempty
            let dec = if maybe False hasAnyUpdates (parsedStats meta) then RollbackTx else CommitTx
            pure ((rs, meta), dec)

      -- Raw Connection
      bracket (connect vc) close $ \conn -> do
        writeIORef tagsRef []
        writeIORef modeRef "read-ok"
        withTxOutcome defaultTxConfig { txMode = ReadAccess } conn runStatGated >>= \case
          TxCommitted (rs, _) (Just "bm-42") -> V.length (RS.records rs) `shouldBe` 1
          other -> expectationFailure (show other)
        readIORef tagsRef >>= (`shouldBe` [0x11, 0x10, 0x3F, 0x12])
        getState conn >>= (`shouldBe` Ready)

        -- System updates caught by hasAnyUpdates -> RollbackTx -> Ready
        writeIORef tagsRef []
        writeIORef modeRef "sys-update"
        withTxOutcome defaultTxConfig { txMode = ReadAccess } conn runStatGated >>= \case
          TxRolledBack _ -> pure ()
          other -> expectationFailure (show other)
        readIORef tagsRef >>= (`shouldBe` [0x11, 0x10, 0x3F, 0x13])
        getState conn >>= (`shouldBe` Ready)

        -- Body failure rolls back and propagates exception, leaving conn Ready
        writeIORef modeRef "query-fail"
        try @Error (withTxOutcome defaultTxConfig conn runStatGated) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` Ready)

        -- Explicit COMMIT RFailure -> propagates ResponseErrorFailure, keeps conn Ready
        writeIORef modeRef "commit-rfai"
        try @Error (withTxOutcome defaultTxConfig conn (\_ -> pure (98 :: Int, CommitTx))) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Schema.ConstraintValidationFailed" _) -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` Ready)

        -- Ambiguous wire drop on COMMIT -> TxCommitUnconfirmed + Defunct
        writeIORef modeRef "commit-drop"
        withTxOutcome defaultTxConfig conn (\_ -> pure (99 :: Int, CommitTx)) >>= \case
          TxCommitUnconfirmed 99 _ -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` Defunct)

      -- Pool variants
      let pc = defaultPoolConfig { validationStrategy = NeverPing }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        withConnection pool (\_ -> pure ())
        -- Stale idle BEGIN recovery without re-running body
        bodyCallsRef <- newIORef (0 :: Int)
        writeIORef modeRef "drop-first-begin"
        withPoolTxOutcome defaultTxConfig pool (\_ -> atomicModifyIORef' bodyCallsRef (\c -> (c + 1, ())) >> pure (7 :: Int, CommitTx)) >>= \case
          TxCommitted 7 (Just "bm-42") -> pure ()
          other -> expectationFailure (show other)
        readIORef beginCountRef >>= (`shouldBe` 2)
        readIORef bodyCallsRef >>= (`shouldBe` 1)

        -- RollbackTx returns healthy connection to pool (0 new HELLOs on reuse)
        writeIORef modeRef "read-ok"
        hellosBefore <- readIORef helloCountRef
        withPoolTxOutcome defaultTxConfig pool (\_ -> pure (8 :: Int, RollbackTx)) >>= \case
          TxRolledBack 8 -> pure ()
          other -> expectationFailure (show other)
        withConnection pool (\_ -> pure ())
        readIORef helloCountRef >>= (`shouldBe` hellosBefore)

        -- Explicit COMMIT RFailure on pool -> propagates ResponseErrorFailure and reuses healthy conn
        writeIORef modeRef "commit-rfai"
        hellosBeforeRfai <- readIORef helloCountRef
        try @Error (withPoolTxOutcome defaultTxConfig pool (\_ -> pure (10 :: Int, CommitTx))) >>= \case
          Left (ResponseErrorFailure "Neo.ClientError.Schema.ConstraintValidationFailed" _) -> pure ()
          other -> expectationFailure (show other)
        writeIORef modeRef "read-ok"
        withConnection pool (\_ -> pure ())
        readIORef helloCountRef >>= (`shouldBe` hellosBeforeRfai)

        -- Ambiguous wire drop on COMMIT -> TxCommitUnconfirmed, body NOT retried, connection discarded (new HELLO on next checkout)
        writeIORef bodyCallsRef 0
        writeIORef modeRef "commit-drop"
        hellosBeforeUnc <- readIORef helloCountRef
        withPoolTxOutcome defaultTxConfig pool (\_ -> atomicModifyIORef' bodyCallsRef (\c -> (c + 1, ())) >> pure (11 :: Int, CommitTx)) >>= \case
          TxCommitUnconfirmed 11 _ -> pure ()
          other -> expectationFailure (show other)
        readIORef bodyCallsRef >>= (`shouldBe` 1)
        writeIORef modeRef "read-ok"
        withConnection pool (\_ -> pure ())
        hellosAfterUnc <- readIORef helloCountRef
        (hellosAfterUnc > hellosBeforeUnc) `shouldBe` True

        -- Body exception rolls back, propagates, and reuses healthy connection
        hellosBeforeExc <- readIORef helloCountRef
        try @SomeException (withPoolTxOutcome defaultTxConfig pool (\_ -> throwIO (userError "abort-body") :: IO (Int, TxDecision))) >>= \case
          Left _  -> pure ()
          Right _ -> expectationFailure "Expected body exception to propagate"
        withConnection pool (\_ -> pure ())
        readIORef helloCountRef >>= (`shouldBe` hellosBeforeExc)

  it "withTxOutcome and withPoolTxOutcome propagate ThreadKilled async exceptions" $ liftIO $ do
    beginArrived <- newEmptyMVar
    let handler 0x11 = void (tryPutMVar beginArrived ()) >> threadDelay 5_000_000 >> pure (Just (RSuccess HM.empty))
        handler _    = pure (Just (RSuccess HM.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 5000 Nothing
      bracket (connect vc) close $ \conn -> do
        outcomeVar <- newEmptyMVar
        tid <- forkIO $ do
          r <- try @SomeException (void $ withTxOutcome defaultTxConfig conn (\_ -> pure ((), CommitTx)))
          putMVar outcomeVar $ case r of
            Left e | Just ThreadKilled <- fromException @AsyncException e -> "propagated" :: String
            other -> "unexpected: " <> show other
        (Timeout.timeout 2_000_000 (takeMVar beginArrived) >>= (`shouldBe` Just ()))
          `finally` killThread tid
        Timeout.timeout 2_000_000 (takeMVar outcomeVar) >>= (`shouldBe` Just "propagated")

      bracket (createPool vc (defaultPoolConfig { validationStrategy = NeverPing })) destroyPool $ \pool -> do
        outcomeVar <- newEmptyMVar
        tid <- forkIO $ do
          r <- try @SomeException (void $ withPoolTxOutcome defaultTxConfig pool (\_ -> pure ((), CommitTx)))
          putMVar outcomeVar $ case r of
            Left e | Just ThreadKilled <- fromException @AsyncException e -> "propagated" :: String
            other -> "unexpected: " <> show other
        (Timeout.timeout 2_000_000 (takeMVar beginArrived) >>= (`shouldBe` Just ()))
          `finally` killThread tid
        Timeout.timeout 2_000_000 (takeMVar outcomeVar) >>= (`shouldBe` Just "propagated")

  it "concurrent close sends GOODBYE at most once and lazy GrowVec handles 0, 1, and >64 rows cleanly" $ liftIO $ do
    goodbyesRef <- newIORef (0 :: Int)
    rowCountRef <- newIORef (0 :: Int)
    let handler (0x10, _) = pure $ MockSend [RSuccess (HM.singleton "fields" (PsList (V.singleton (PsString "n"))))]
        handler (0x3F, _) = do
          cnt <- readIORef rowCountRef
          let recs = [RRecord (V.singleton (BoltInteger (fromIntegral i))) | i <- [1..cnt]]
          pure $ MockSend (recs <> [RSuccess HM.empty])
        handler (0x02, _) = do
          atomicModifyIORef' goodbyesRef (\c -> (c + 1, ()))
          pure MockClose
        handler _ = pure $ MockSend [RSuccess HM.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      conn <- connect vc
      -- 0 rows (lazy GrowVec allocates no array)
      writeIORef rowCountRef 0
      r0 <- runBolt conn $ queryWith (field "n" int64) "RETURN n" mempty
      r0 `shouldBe` Right V.empty
      -- 1 row (small buffer)
      writeIORef rowCountRef 1
      r1 <- runBolt conn $ queryWith (field "n" int64) "RETURN n" mempty
      r1 `shouldBe` Right (V.singleton 1)
      -- 100 rows (grows past initial 16 -> 32 -> 64 -> 128 and freezes cleanly)
      writeIORef rowCountRef 100
      r100 <- runBolt conn $ queryWith (field "n" int64) "RETURN n" mempty
      r100 `shouldBe` Right (V.fromList [1..100])
      -- 65 rows (cap=128, slack=63 > 32 -> triggers shrink-freeze branch)
      writeIORef rowCountRef 65
      r65 <- runBolt conn $ queryWith (field "n" int64) "RETURN n" mempty
      r65 `shouldBe` Right (V.fromList [1..65])

      -- Concurrent close from 8 threads -> GOODBYE sent at most once, state Disconnected
      dones <- mapM (\_ -> newEmptyMVar) ([1..8] :: [Int])
      mapM_ (\mv -> forkIO (close conn `finally` putMVar mv ())) dones
      mapM_ (\mv -> Timeout.timeout 2_000_000 (takeMVar mv) >>= (`shouldBe` Just ())) dones
      getState conn >>= (`shouldBe` Disconnected)
      threadDelay 50_000
      gbs <- readIORef goodbyesRef
      (gbs <= 1) `shouldBe` True
