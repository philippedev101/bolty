module Test.Bolty.WireConnSpec
  ( wireConnSpec
  ) where

import           Test.Sandwich

import           Control.Concurrent                (forkIO, killThread, newEmptyMVar, putMVar,
                                                    takeMVar, threadDelay, tryPutMVar)
import           Control.Exception                 (AsyncException(..), SomeException, bracket,
                                                    finally, fromException, try)
import           Control.Monad                     (void)
import           Control.Monad.IO.Class            (liftIO)
import qualified Data.ByteString                   as BS
import           Data.Default                      (def)
import qualified Data.HashMap.Lazy                 as H
import           Data.IORef                        (atomicModifyIORef', newIORef, readIORef, writeIORef)
import           Data.Int                          (Int64)
import           Data.PackStream                   (pack)
import           Data.PackStream.Ps                (PackStream(..), Ps(..))
import qualified Data.Text                         as T
import qualified Data.Vector                       as V
import           Data.Word                         (Word8)
import qualified System.Timeout                    as Timeout
import qualified Validation                        as Val

import           Database.Bolty hiding             (Error)
import           Database.Bolty.Connection         (fireStreamLogger, requestDiscardIO,
                                                    requestPullBatchIO, requestRunStreamWithModeIO)
import           Database.Bolty.Connection.Pipe    (beginTx, chunkMessage, commitTx,
                                                    connectionServerIdleTimeout, getState,
                                                    rollbackTx, setState, tryRollback)
import           Database.Bolty.Connection.Type    (Error(..))
import qualified Database.Bolty.Connection.Type    as CT
import           Database.Bolty.Guarded            (ReadOutcome(..), WriteOutcome(..),
                                                    describeReadOutcome, describeWriteOutcome,
                                                    withConfirmedWriteTransaction,
                                                    withConfirmedWriteTransaction',
                                                    withReadOnlyTransaction,
                                                    withReadOnlyTransaction')
import           Database.Bolty.Logging            (QueryErrorLog(..), QueryLog(..))
import           Database.Bolty.Message.Request    (Begin(..), TelemetryApi(..))
import           Database.Bolty.Message.Response   (Response(..), successQid)
import qualified Database.Bolty.Message.Response   as Resp
import           Database.Bolty.Notification       (Notification(..))
import qualified Database.Bolty.ResultSet          as RS

import           Test.Bolty.MockServer             (MockReply(..), MockServerOpts(..),
                                                    defaultMockOpts, mkLoopbackConfig,
                                                    withMockBoltServer, withMockBoltServerCustom,
                                                    withRefusingPort, withSilentTcpServer)


wireConnSpec :: TopSpec
wireConnSpec = do
  pipeAndHandshakeWireTests
  connectionQueryAndStreamWireTests
  guardedWireTests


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
        succBytes = chunkMessage (pack (toPs (RSuccess H.empty)))
        noop = BS.pack [0x00, 0x00]
        handler (0x10, _) = pure $ MockSendRaw (noop <> noop <> chunkMessage (pack (toPs (RSuccess (H.singleton "fields" (PsList (V.singleton (PsString "big"))))))))
        handler (0x3F, _) = pure $ MockSendRaw (noop <> recBytes <> noop <> noop <> succBytes)
        handler _         = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 3000 Nothing
      bracket (connect vc) close $ \conn -> do
        res <- runBolt conn $ queryOneWith (field "big" Database.Bolty.text) "RETURN $big" mempty
        case res of
          Right t -> T.length t `shouldBe` 70_000
          Left e  -> expectationFailure (show e)

  it "malformed PackStream response throws CannotReadResponse and marks connection Defunct" $ liftIO $ do
    -- Valid Bolt chunk framing (len=2, body=[0xDF, 0xFF], end=0x0000) carrying invalid PackStream marker 0xDF
    let badFrame = BS.pack [0x00, 0x02, 0xDF, 0xFF, 0x00, 0x00]
        handler (0x0F, _) = pure $ MockSendRaw badFrame
        handler _         = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        r <- try @Error (reset conn)
        case r of
          Left (CannotReadResponse _) -> pure ()
          other -> expectationFailure $ "Expected CannotReadResponse, got: " <> show other
        getState conn >>= (`shouldBe` CT.Defunct)

  it "negotiates Bolt 4.4 (patch_bolt + HELLO auth), 5.0 (no patch_bolt, no LOGON), 5.1 (HELLO + LOGON), and 5.3+ (bolt_agent + LOGON)" $ liftIO $ do
    let runHandshakeCase verBytes = do
          msgsRef <- newIORef ([] :: [(Word8, V.Vector Ps)])
          let opts = (defaultMockOpts (\msg -> do
                        atomicModifyIORef' msgsRef (\xs -> (xs <> [msg], ()))
                        pure $ MockSend [RSuccess (H.singleton "hints" (PsDictionary (H.singleton "connection.recv_timeout_seconds" (PsInteger 45))))]
                      )) { msNegotiatedBytes = verBytes }
          withMockBoltServerCustom opts $ \port -> do
            let cfg = def { host = "127.0.0.1", port = port, use_tls = False, timeout = 2000, scheme = Basic "neo4j" "pw" }
            vc <- case validateConfig cfg of
              Val.Success v -> pure v
              Val.Failure e -> fail (show e)
            bracket (connect vc) close $ \conn -> do
              let hint = connectionServerIdleTimeout conn
              msgs <- readIORef msgsRef
              pure (msgs, hint)

    -- Bolt 4.4: HELLO only (carries scheme + patch_bolt=["utc"]), no LOGON
    (msgs44, hint44) <- runHandshakeCase (BS.pack [0x00, 0x00, 0x04, 0x04])
    hint44 `shouldBe` Just 45
    case msgs44 of
      [(0x01, fs)] -> case fs V.!? 0 of
        Just (PsDictionary m) -> do
          H.lookup "patch_bolt" m `shouldBe` Just (PsList (V.singleton (PsString "utc")))
          H.lookup "scheme" m     `shouldBe` Just (PsString "basic")
        other -> expectationFailure (show other)
      other -> expectationFailure $ "Expected single HELLO for 4.4, got tags: " <> show (map fst other)

    -- Bolt 5.0: HELLO only (carries scheme, no patch_bolt, no bolt_agent), no LOGON
    (msgs50, _) <- runHandshakeCase (BS.pack [0x00, 0x00, 0x00, 0x05])
    case msgs50 of
      [(0x01, fs)] -> case fs V.!? 0 of
        Just (PsDictionary m) -> do
          H.member "patch_bolt" m `shouldBe` False
          H.member "bolt_agent" m `shouldBe` False
          H.lookup "scheme" m     `shouldBe` Just (PsString "basic")
        other -> expectationFailure (show other)
      other -> expectationFailure $ "Expected single HELLO for 5.0, got tags: " <> show (map fst other)

    -- Bolt 5.1: HELLO (no scheme, no bolt_agent) + LOGON (carries scheme)
    (msgs51, _) <- runHandshakeCase (BS.pack [0x00, 0x00, 0x01, 0x05])
    case msgs51 of
      [(0x01, fs), (0x6A, _)] -> case fs V.!? 0 of
        Just (PsDictionary m) -> do
          H.member "scheme" m     `shouldBe` False
          H.member "bolt_agent" m `shouldBe` False
        other -> expectationFailure (show other)
      other -> expectationFailure $ "Expected HELLO+LOGON for 5.1, got tags: " <> show (map fst other)

    -- Bolt 5.4: HELLO (bolt_agent dict, no scheme) + LOGON (Basic, Bearer, Kerberos)
    (msgs54, _) <- runHandshakeCase (BS.pack [0x00, 0x00, 0x04, 0x05])
    case msgs54 of
      [(0x01, fs), (0x6A, lfs)] -> do
        case fs V.!? 0 of
          Just (PsDictionary m) -> case H.lookup "bolt_agent" m of
            Just (PsDictionary ba) -> H.member "product" ba `shouldBe` True
            other -> expectationFailure $ "Expected bolt_agent dict, got: " <> show other
          other -> expectationFailure (show other)
        case lfs V.!? 0 of
          Just (PsDictionary lm) -> do
            H.lookup "scheme" lm      `shouldBe` Just (PsString "basic")
            H.lookup "principal" lm   `shouldBe` Just (PsString "neo4j")
            H.lookup "credentials" lm `shouldBe` Just (PsString "pw")
          other -> expectationFailure (show other)
      other -> expectationFailure $ "Expected HELLO+LOGON for 5.4, got tags: " <> show (map fst other)

    -- Bolt 5.4 LOGON sends exact Kerberos & Bearer dicts; large valid timeout does not overflow deadline
    let runSchemeCase sc verBytes tout = do
          msgsRef <- newIORef ([] :: [(Word8, V.Vector Ps)])
          let opts = (defaultMockOpts (\msg -> atomicModifyIORef' msgsRef (\xs -> (xs <> [msg], ())) >> pure (MockSend [RSuccess H.empty])))
                { msNegotiatedBytes = verBytes }
          withMockBoltServerCustom opts $ \port -> do
            let cfg = def { host = "127.0.0.1", port = port, use_tls = False, timeout = tout, scheme = sc }
            vc <- case validateConfig cfg of
              Val.Success v -> pure v
              Val.Failure e -> fail (show e)
            bracket (connect vc) close (\_ -> readIORef msgsRef)

    msgsKerb54 <- runSchemeCase (Kerberos "krb-ticket-b64") (BS.pack [0x00, 0x00, 0x04, 0x05]) (maxBound `div` 1_000)
    case msgsKerb54 of
      [(0x01, _), (0x6A, lfs)] -> lfs V.!? 0 `shouldBe` Just (PsDictionary $ H.fromList
        [ ("scheme", PsString "kerberos")
        , ("principal", PsString "")
        , ("credentials", PsString "krb-ticket-b64")
        ])
      other -> expectationFailure $ "Expected Kerberos LOGON on 5.4, got: " <> show other

    msgsBearer54 <- runSchemeCase (Bearer "jwt-tok") (BS.pack [0x00, 0x00, 0x04, 0x05]) 2000
    case msgsBearer54 of
      [(0x01, _), (0x6A, lfs)] -> lfs V.!? 0 `shouldBe` Just (PsDictionary $ H.fromList
        [ ("scheme", PsString "bearer")
        , ("credentials", PsString "jwt-tok")
        ])
      other -> expectationFailure $ "Expected Bearer LOGON on 5.4, got: " <> show other

    msgsKerb44 <- runSchemeCase (Kerberos "krb-44") (BS.pack [0x00, 0x00, 0x04, 0x04]) 2000
    case msgsKerb44 of
      [(0x01, fs)] -> case fs V.!? 0 of
        Just (PsDictionary m) -> do
          H.lookup "scheme" m      `shouldBe` Just (PsString "kerberos")
          H.lookup "principal" m   `shouldBe` Just (PsString "")
          H.lookup "credentials" m `shouldBe` Just (PsString "krb-44")
        other -> expectationFailure (show other)
      other -> expectationFailure $ "Expected Kerberos HELLO on 4.4, got: " <> show other

  it "handshake throws UnsupportedServerVersion on 0x00000000 and AuthentificationFailed on LOGON failure" $ liftIO $ do
    let optsZero = (defaultMockOpts (\_ -> pure $ MockSend [RSuccess H.empty]))
          { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x00, 0x00] }
    withMockBoltServerCustom optsZero $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      r <- try @Error (connect vc)
      case r of
        Left (UnsupportedServerVersion _) -> pure ()
        Left other -> expectationFailure $ "Expected UnsupportedServerVersion, got: " <> show other
        Right c -> close c >> expectationFailure "Expected UnsupportedServerVersion"

    let handler (0x6A, _) = pure $ MockSend [RFailure (Resp.Failure "Neo.ClientError.Security.Unauthorized" "bad creds")]
        handler _         = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      r <- try @Error (connect vc)
      case r of
        Left AuthentificationFailed -> pure ()
        Left other -> expectationFailure $ "Expected AuthentificationFailed, got: " <> show other
        Right c -> close c >> expectationFailure "Expected AuthentificationFailed"

    -- Transient RFailure on 5.4 HELLO or LOGON (and 4.4 HELLO) preserves ResponseErrorFailure instead of AuthentificationFailed
    let helloTransient (0x01, _) = pure $ MockSend [RFailure (Resp.Failure "Neo.TransientError.General.DatabaseUnavailable" "starting up")]
        helloTransient _         = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts helloTransient) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      try @Error (connect vc) >>= \case
        Left (ResponseErrorFailure "Neo.TransientError.General.DatabaseUnavailable" _) -> pure ()
        Left other -> expectationFailure $ "Expected ResponseErrorFailure on 5.4 HELLO, got: " <> show other
        Right c -> close c >> expectationFailure "Expected ResponseErrorFailure"

    let logonTransient (0x6A, _) = pure $ MockSend [RFailure (Resp.Failure "Neo.TransientError.General.DatabaseUnavailable" "restarting")]
        logonTransient _         = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts logonTransient) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      try @Error (connect vc) >>= \case
        Left (ResponseErrorFailure "Neo.TransientError.General.DatabaseUnavailable" _) -> pure ()
        Left other -> expectationFailure $ "Expected ResponseErrorFailure on 5.4 LOGON, got: " <> show other
        Right c -> close c >> expectationFailure "Expected ResponseErrorFailure"

    let opts44Transient = (defaultMockOpts helloTransient) { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x04, 0x04] }
    withMockBoltServerCustom opts44Transient $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      try @Error (connect vc) >>= \case
        Left (ResponseErrorFailure "Neo.TransientError.General.DatabaseUnavailable" _) -> pure ()
        Left other -> expectationFailure $ "Expected ResponseErrorFailure on 4.4 HELLO, got: " <> show other
        Right c -> close c >> expectationFailure "Expected ResponseErrorFailure"

    -- Bolt 4.4 HELLO Unauthorized -> AuthentificationFailed; non-security RFailure -> ResponseErrorFailure
    let opts44AuthFail = (defaultMockOpts (\(t, _) -> pure $ MockSend [if t == 0x01 then RFailure (Resp.Failure "Neo.ClientError.Security.Unauthorized" "bad") else RSuccess H.empty]))
          { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x04, 0x04] }
    withMockBoltServerCustom opts44AuthFail $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      try @Error (connect vc) >>= \case
        Left AuthentificationFailed -> pure ()
        Left other -> expectationFailure $ "Expected AuthentificationFailed on 4.4 HELLO, got: " <> show other
        Right c -> close c >> expectationFailure "Expected AuthentificationFailed"

    let invalidReqHandler targetTag (t, _) =
          pure $ MockSend [if t == targetTag then RFailure (Resp.Failure "Neo.ClientError.Request.Invalid" "bad req") else RSuccess H.empty]
    -- Non-security RFailure on 5.4 HELLO, 5.4 LOGON, and 4.4 HELLO preserves ResponseErrorFailure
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

    -- Unexpected RIgnored during HELLO or LOGON throws WrongMessageFormat
    let ignoredOn targetTag (t, _) = pure $ MockSend [if t == targetTag then RIgnored else RSuccess H.empty]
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
    let telHints = H.singleton "hints" (PsDictionary (H.singleton "telemetry.enabled" (PsBoolean True)))
    tags54 <- newIORef ([] :: [Word8])
    withMockBoltServerCustom (defaultMockOpts (\(t, _) -> do
        atomicModifyIORef' tags54 (\xs -> (xs <> [t], ()))
        pure $ MockSend [RSuccess (if t == 0x01 then telHints else H.empty)]
      )) $ \p54 -> do
      vc <- mkLoopbackConfig p54 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        writeIORef tags54 []
        sendTelemetry conn ManagedTransactions
        readIORef tags54 >>= (`shouldBe` [0x54])

    -- Bolt 5.4 without telemetry.enabled hint -> no-op
    tagsNoHint <- newIORef ([] :: [Word8])
    withMockBoltServerCustom (defaultMockOpts (\(t, _) -> atomicModifyIORef' tagsNoHint (\xs -> (xs <> [t], ())) >> pure (MockSend [RSuccess H.empty]))) $ \pNoHint -> do
      vc <- mkLoopbackConfig pNoHint 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        writeIORef tagsNoHint []
        sendTelemetry conn ManagedTransactions
        readIORef tagsNoHint >>= (`shouldBe` [])

    tags53 <- newIORef ([] :: [Word8])
    let opts53 = (defaultMockOpts (\(t, _) -> atomicModifyIORef' tags53 (\xs -> (xs <> [t], ())) >> pure (MockSend [RSuccess (if t == 0x01 then telHints else H.empty)])))
          { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x03, 0x05] }
    withMockBoltServerCustom opts53 $ \p53 -> do
      vc <- mkLoopbackConfig p53 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        writeIORef tags53 []
        sendTelemetry conn ManagedTransactions
        readIORef tags53 >>= (`shouldBe` [])

    let opts50 = (defaultMockOpts (\_ -> pure (MockSend [RSuccess H.empty])))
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
            then void (tryPutMVar beginArrived ()) >> threadDelay 5_000_000 >> pure (Just (RSuccess H.empty))
            else pure (Just (RSuccess H.empty))
        handler _ = pure (Just (RSuccess H.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      bracket (connect vc) close $ \conn -> do
        logoff conn
        try @Error (reset conn) >>= \case
          Left (InvalidState CT.Authentication "RESET") -> pure ()
          other -> expectationFailure (show other)
        ping conn >>= (`shouldBe` False)
        getState conn >>= (`shouldBe` CT.Authentication)
        logon conn None
        getState conn >>= (`shouldBe` CT.Ready)

        setState conn CT.Defunct
        try @Error (reset conn) >>= \case
          Left (InvalidState CT.Defunct "RESET") -> pure ()
          other -> expectationFailure (show other)
        close conn
        try @Error (reset conn) >>= \case
          Left (InvalidState CT.Disconnected "RESET") -> pure ()
          other -> expectationFailure (show other)

      -- Async exception during wire round-trip marks connection Defunct
      writeIORef stallBeginRef True
      bracket (connect vc) close $ \conn -> do
        doneVar <- newEmptyMVar
        tid <- forkIO $ do
          r <- try @SomeException (beginTx conn (Begin V.empty Nothing H.empty WriteAccess Nothing Nothing))
          putMVar doneVar r
        (Timeout.timeout 2_000_000 (takeMVar beginArrived) >>= (`shouldBe` Just ()))
          `finally` killThread tid
        res <- Timeout.timeout 2_000_000 (takeMVar doneVar)
        case res of
          Just (Left e) | Just ThreadKilled <- fromException @AsyncException e -> pure ()
          other -> expectationFailure $ "Expected ThreadKilled, got: " <> show other
        getState conn >>= (`shouldBe` CT.Defunct)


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
    let notifPs = PsDictionary $ H.fromList
          [ ("code", PsString "Neo.ClientNotification.Test")
          , ("title", PsString "Test notice")
          , ("description", PsString "desc")
          , ("severity", PsString "INFORMATION")
          ]
        -- 130 rows split into 3 batches (50, 50, 30) to exercise GrowVec growth past 64 and multi-batch PULL
        batchRows 1 = [RRecord (V.singleton (BoltInteger i)) | i <- [0 .. 49]]
        batchRows 2 = [RRecord (V.singleton (BoltInteger i)) | i <- [50 .. 99]]
        batchRows _ = [RRecord (V.singleton (BoltInteger i)) | i <- [100 .. 129]]
        handler (0x10, _) = pure $ MockSend [RSuccess $ H.fromList
          [ ("fields", PsList (V.singleton (PsString "i")))
          , ("t_first", PsInteger 4)
          , ("qid", PsInteger 3)
          ]]
        handler (0x3F, fs) = do
          mapM_ (\p -> atomicModifyIORef' pullReqsRef (\xs -> (xs <> [p], ()))) (V.toList fs)
          b <- atomicModifyIORef' pullBatchRef (\c -> (c + 1, c + 1))
          let meta = if b < 3
                then H.singleton "has_more" (PsBoolean True)
                else H.fromList [("t_last", PsInteger 9), ("notifications", PsList (V.singleton notifPs))]
          pure $ MockSend (batchRows b <> [RSuccess meta])
        handler _ = pure $ MockSend [RSuccess H.empty]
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

        -- Follow-up PULLs (2nd and 3rd) must carry qid=3
        pullReqs <- readIORef pullReqsRef
        length pullReqs `shouldBe` 3
        case pullReqs !! 1 of
          PsDictionary m -> H.lookup "qid" m `shouldBe` Just (PsInteger 3)
          other -> expectationFailure (show other)

        -- queryLogger and notificationHandler fired once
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
            "run-fail" -> pure $ MockSend [RFailure (Resp.Failure "Neo.ClientError.Statement.SyntaxError" "bad")]
            _          -> pure $ MockSend [RSuccess (H.singleton "fields" (PsList (V.singleton (PsString "x"))))]
        handler (0x3F, _) = do
          m <- readIORef modeRef
          case m of
            "run-fail"  -> pure $ MockSend [RIgnored]
            "pull-fail" -> pure $ MockSend
              [ RRecord (V.singleton (BoltInteger 1))
              , RFailure (Resp.Failure "Neo.TransientError.Transaction.Terminated" "killed mid-pull")
              ]
            _ -> pure $ MockSend [RSuccess H.empty]
        handler _ = pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 (Just errLogger)
      bracket (connect vc) close $ \conn -> do
        -- 1. Auto-commit RUN failure -> drains RIgnored, resets to Ready, logs error
        r1 <- try @Error $ runBolt conn (execute "BAD CYPHER" mempty)
        case r1 of
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` CT.Ready)

        -- 2. Mid-PULL failure after partial RRecord -> resets to Ready, logs error
        writeIORef modeRef "pull-fail"
        r2 <- try @Error $ runBolt conn (queryResult "RETURN 1" mempty)
        case r2 of
          Left (ResponseErrorFailure "Neo.TransientError.Transaction.Terminated" _) -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` CT.Ready)

        -- 3. Explicit tx RUN failure -> must remain Failed (NOT auto-reset to Ready)
        writeIORef modeRef "run-fail"
        beginTx conn (Begin V.empty Nothing H.empty WriteAccess Nothing Nothing)
        r3 <- try @Error $ runBolt conn (execute "BAD IN TX" mempty)
        case r3 of
          Left (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) -> pure ()
          other -> expectationFailure (show other)
        getState conn >>= (`shouldBe` CT.Failed)
        reset conn
        getState conn >>= (`shouldBe` CT.Ready)

        logged <- readIORef errLogsRef
        logged `shouldBe` ["BAD CYPHER", "RETURN 1", "BAD IN TX"]

  it "withTxErrorLog logs BEGIN/COMMIT/ROLLBACK failures while tryRollback cleanup does not log" $ liftIO $ do
    loggedRef <- newIORef ([] :: [T.Text])
    failTagRef <- newIORef (0x00 :: Word8)
    let errLogger qel = atomicModifyIORef' loggedRef (\xs -> (xs <> [qelCypher qel], ()))
        handler tag = do
          ft <- readIORef failTagRef
          if tag == ft
            then pure (Just (RFailure (Resp.Failure "Neo.ClientError.Transaction.Invalid" "mock tx failure")))
            else pure (Just (RSuccess H.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 2000 (Just errLogger)
      bracket (connect vc) close $ \conn -> do
        writeIORef failTagRef 0x11
        try @Error (beginTx conn (Begin V.empty Nothing H.empty WriteAccess Nothing Nothing)) >>= \case
          Left (ResponseErrorFailure _ _) -> pure ()
          other -> expectationFailure (show other)

        writeIORef failTagRef 0x12
        beginTx conn (Begin V.empty Nothing H.empty WriteAccess Nothing Nothing)
        try @Error (commitTx conn) >>= \case
          Left (ResponseErrorFailure _ _) -> pure ()
          other -> expectationFailure (show other)

        writeIORef failTagRef 0x13
        beginTx conn (Begin V.empty Nothing H.empty WriteAccess Nothing Nothing)
        try @Error (rollbackTx conn) >>= \case
          Left (ResponseErrorFailure _ _) -> pure ()
          other -> expectationFailure (show other)

        writeIORef failTagRef 0x00
        beginTx conn (Begin V.empty Nothing H.empty WriteAccess Nothing Nothing)
        writeIORef failTagRef 0x13
        tryRollback conn
        getState conn >>= (`shouldBe` CT.Ready)

        readIORef loggedRef >>= (`shouldBe` ["BEGIN", "COMMIT", "ROLLBACK"])

  it "streaming primitives verify wire mode, explicit/auto-commit qid, final batch, multi-frame DISCARD, invalid batchSize & fireStreamLogger notifications" $ liftIO $ do
    runExtrasRef   <- newIORef ([] :: [Ps])
    discardReqsRef <- newIORef ([] :: [Ps])
    qLogsRef       <- newIORef ([] :: [QueryLog])
    notifsRef      <- newIORef ([] :: [Notification])
    inTxRef        <- newIORef False
    pullMoreRef    <- newIORef True
    discardStepRef <- newIORef (0 :: Int)
    let notifPs = PsDictionary $ H.fromList
          [ ("code", PsString "Neo.ClientNotification.StreamTest")
          , ("title", PsString "Stream notice")
          , ("description", PsString "desc")
          , ("severity", PsString "INFORMATION")
          ]
        handler (0x11, _) = writeIORef inTxRef True >> pure (MockSend [RSuccess H.empty])
        handler (0x12, _) = writeIORef inTxRef False >> pure (MockSend [RSuccess H.empty])
        handler (0x10, fs) = do
          case fs V.!? 2 of
            Just ex -> atomicModifyIORef' runExtrasRef (\xs -> (xs <> [ex], ()))
            Nothing -> pure ()
          inTx <- readIORef inTxRef
          let base = [("fields", PsList (V.singleton (PsString "v"))), ("t_first", PsInteger 2)]
              meta = H.fromList (if inTx then ("qid", PsInteger 5) : base else base)
          pure $ MockSend [RSuccess meta]
        handler (0x3F, _) = do
          more <- readIORef pullMoreRef
          let meta = if more
                then H.singleton "has_more" (PsBoolean True)
                else H.fromList [("t_last", PsInteger 11), ("notifications", PsList (V.singleton notifPs))]
          pure $ MockSend [RRecord (V.singleton (BoltInteger 10)), RSuccess meta]
        handler (0x2F, fs) = do
          mapM_ (\p -> atomicModifyIORef' discardReqsRef (\xs -> (xs <> [p], ()))) (V.toList fs)
          step <- atomicModifyIORef' discardStepRef (\c -> (c + 1, c + 1))
          -- First DISCARD responds with has_more=true once to exercise multi-frame DISCARD loop
          if step == 1
            then pure $ MockSend [RSuccess (H.singleton "has_more" (PsBoolean True))]
            else pure $ MockSend [RSuccess (H.fromList [("t_last", PsInteger 7), ("notifications", PsList (V.singleton notifPs))])]
        handler _ = pure $ MockSend [RSuccess H.empty]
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
        -- 1. Invalid batchSize rejected before touching wire
        try @Error (requestPullBatchIO conn 0 Nothing False) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure $ "Expected WrongMessageFormat for batchSize=0, got: " <> show (fmap (const ()) other)
        try @Error (requestPullBatchIO conn (-2) Nothing False) >>= \case
          Left (WrongMessageFormat _) -> pure ()
          other -> expectationFailure $ "Expected WrongMessageFormat for batchSize=-2, got: " <> show (fmap (const ()) other)

        -- 2. Explicit TX streaming + multi-frame early DISCARD
        beginTx conn (Begin V.empty Nothing H.empty ReadAccess Nothing Nothing)
        (sr, isExp) <- requestRunStreamWithModeIO conn ReadAccess "RETURN 10 AS v" H.empty
        isExp `shouldBe` True
        successQid sr `shouldBe` Just 5
        (batch, hasMore, mMeta) <- requestPullBatchIO conn 1 (Just 5) True
        V.length batch `shouldBe` 1
        hasMore `shouldBe` True
        case mMeta of
          Nothing -> pure ()
          Just _  -> expectationFailure "Expected Nothing meta while has_more=true"
        finalMeta <- requestDiscardIO conn (Just 5) True
        fireStreamLogger conn "RETURN 10 AS v" H.empty sr 1 finalMeta 5_000_000
        getState conn >>= (`shouldBe` CT.TXready)
        _ <- commitTx conn
        getState conn >>= (`shouldBe` CT.Ready)

        -- 3. Auto-commit streaming (mode="r" on wire, no qid) + early DISCARD
        (srAuto, isExpAuto) <- requestRunStreamWithModeIO conn ReadAccess "RETURN 10 AS v" H.empty
        isExpAuto `shouldBe` False
        successQid srAuto `shouldBe` Nothing
        (batchA, hasMoreA, _) <- requestPullBatchIO conn 1 Nothing False
        V.length batchA `shouldBe` 1
        hasMoreA `shouldBe` True
        getState conn >>= (`shouldBe` CT.Streaming)
        _ <- requestDiscardIO conn Nothing False
        getState conn >>= (`shouldBe` CT.Ready)

        -- 4. Auto-commit streaming completing naturally (has_more=False -> Just QueryMeta, Ready)
        writeIORef pullMoreRef False
        (srDone, _) <- requestRunStreamWithModeIO conn ReadAccess "RETURN 10 AS v" H.empty
        successQid srDone `shouldBe` Nothing
        (batchDone, hasMoreDone, mMetaDone) <- requestPullBatchIO conn 10 Nothing False
        V.length batchDone `shouldBe` 1
        hasMoreDone `shouldBe` False
        case mMetaDone of
          Just m  -> Resp.t_last m `shouldBe` 11
          Nothing -> expectationFailure "Expected Just QueryMeta when has_more=false"
        getState conn >>= (`shouldBe` CT.Ready)

        -- Verify wire RUN extras: explicit tx = {}, auto-commit ReadAccess = {mode="r"}
        readIORef runExtrasRef >>= \case
          [PsDictionary exTx, PsDictionary exAuto1, PsDictionary exAuto2] -> do
            exTx `shouldBe` H.empty
            H.lookup "mode" exAuto1 `shouldBe` Just (PsString "r")
            H.lookup "mode" exAuto2 `shouldBe` Just (PsString "r")
          other -> expectationFailure (show other)

        -- Verify DISCARD frames: 2 explicit-tx frames carrying qid=5 + 1 auto-commit frame omitting qid
        readIORef discardReqsRef >>= \case
          [PsDictionary m1, PsDictionary m2, PsDictionary m3] -> do
            H.lookup "qid" m1 `shouldBe` Just (PsInteger 5)
            H.lookup "qid" m2 `shouldBe` Just (PsInteger 5)
            H.member "qid" m3 `shouldBe` False
          other -> expectationFailure (show other)

        -- Verify fireStreamLogger fired queryLogger AND notificationHandler
        readIORef qLogsRef >>= \case
          [ql]  -> qlRowCount ql `shouldBe` 1
          other -> expectationFailure $ "Expected 1 query log, got " <> show (length other)
        readIORef notifsRef >>= \ns -> map nCode ns `shouldBe` ["Neo.ClientNotification.StreamTest"]


-- ---------------------------------------------------------------------------
-- Guarded.hs mock-wire execution (ReadOK, ReadAbortedByWrite, WriteCommitted,
-- WriteAbortedMismatch, raw & pool variants, query RFailure, ThreadKilled)
-- ---------------------------------------------------------------------------

guardedWireTests :: TopSpec
guardedWireTests = describe "Database.Bolty.Guarded mock-wire execution" $ do
  it "raw and pool withReadOnlyTransaction & withConfirmedWriteTransaction handle commit, rollback, query RFailure, and destroyed pool" $ liftIO $ do
    tagsRef <- newIORef ([] :: [Word8])
    modeRef <- newIORef ("read-ok" :: String)
    let handler (tag, _) = do
          atomicModifyIORef' tagsRef (\xs -> (xs <> [tag], ()))
          m <- readIORef modeRef
          case (tag, m) of
            (0x10, "query-fail") -> pure $ MockSend [RFailure (Resp.Failure "Neo.ClientError.Statement.SyntaxError" "bad")]
            (0x3F, "query-fail") -> pure $ MockSend [RIgnored]
            (0x10, _)            -> pure $ MockSend [RSuccess (H.singleton "fields" (PsList (V.singleton (PsString "x"))))]
            (0x3F, "read-ok")    -> pure $ MockSend [RRecord (V.singleton (BoltInteger 1)), RSuccess H.empty]
            (0x3F, "write-3")    -> pure $ MockSend [RSuccess (H.singleton "stats" (PsDictionary (H.fromList [("nodes-created", PsInteger 2), ("labels-added", PsInteger 1), ("contains-updates", PsBoolean True)])))]
            _                    -> pure $ MockSend [RSuccess H.empty]
    withMockBoltServerCustom (defaultMockOpts handler) $ \port -> do
      vc <- mkLoopbackConfig port 2000 Nothing
      -- Raw connection variants
      bracket (connect vc) close $ \conn -> do
        writeIORef tagsRef []
        writeIORef modeRef "read-ok"
        withReadOnlyTransaction conn "RETURN 1 AS x" H.empty >>= \case
          Right (ReadOK rs _) -> V.length (RS.records rs) `shouldBe` 1
          other -> expectationFailure $ either show (T.unpack . describeReadOutcome) other
        readIORef tagsRef >>= (`shouldBe` [0x11, 0x10, 0x3F, 0x12])

        writeIORef tagsRef []
        writeIORef modeRef "write-3"
        withReadOnlyTransaction conn "CREATE (:Oops)" H.empty >>= \case
          Right (ReadAbortedByWrite st) -> nodesCreated st `shouldBe` 2
          other -> expectationFailure $ either show (T.unpack . describeReadOutcome) other
        readIORef tagsRef >>= (`shouldBe` [0x11, 0x10, 0x3F, 0x13])

        -- Raw withConfirmedWriteTransaction: exact match commits, mismatch throws/catches WriteCountMismatch & rolls back
        writeIORef tagsRef []
        withConfirmedWriteTransaction conn "CREATE (:A), ()" H.empty 3 >>= \case
          Right (WriteCommitted _ _) -> pure ()
          other -> expectationFailure $ either show (T.unpack . describeWriteOutcome) other
        readIORef tagsRef >>= (`shouldBe` [0x11, 0x10, 0x3F, 0x12])

        writeIORef tagsRef []
        withConfirmedWriteTransaction conn "CREATE (:A), ()" H.empty 5 >>= \case
          Right (WriteAbortedMismatch 5 3 (Just _)) -> pure ()
          other -> expectationFailure $ either show (T.unpack . describeWriteOutcome) other
        readIORef tagsRef >>= (`shouldBe` [0x11, 0x10, 0x3F, 0x13])

        -- Query RFailure inside raw Guarded tx returns Left and leaves connection Ready
        writeIORef modeRef "query-fail"
        withReadOnlyTransaction conn "BAD" H.empty >>= \case
          Left e | Just (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) <- fromException @Error e -> pure ()
          Left e  -> expectationFailure $ "Expected SyntaxError, got: " <> show e
          Right r -> expectationFailure $ "Expected Left, got: " <> T.unpack (describeReadOutcome r)
        getState conn >>= (`shouldBe` CT.Ready)

      -- Pool variants
      let pc = defaultPoolConfig { validationStrategy = NeverPing }
      bracket (createPool vc pc) destroyPool $ \pool -> do
        withConnection pool (\_ -> pure ())
        writeIORef modeRef "read-ok"
        writeIORef tagsRef []
        withReadOnlyTransaction' pool "RETURN 1 AS x" H.empty >>= \case
          Right (ReadOK rs _) -> V.length (RS.records rs) `shouldBe` 1
          other -> expectationFailure $ either show (T.unpack . describeReadOutcome) other
        readIORef tagsRef >>= (`shouldBe` [0x11, 0x10, 0x3F, 0x12])

        writeIORef modeRef "write-3"
        writeIORef tagsRef []
        withReadOnlyTransaction' pool "CREATE (:A), ()" H.empty >>= \case
          Right (ReadAbortedByWrite _) -> pure ()
          other -> expectationFailure $ either show (T.unpack . describeReadOutcome) other
        readIORef tagsRef >>= (`shouldBe` [0x11, 0x10, 0x3F, 0x13])

        writeIORef tagsRef []
        withConfirmedWriteTransaction' pool "CREATE (:A), ()" H.empty 3 >>= \case
          Right (WriteCommitted _ _) -> pure ()
          other -> expectationFailure $ either show (T.unpack . describeWriteOutcome) other
        readIORef tagsRef >>= (`shouldBe` [0x11, 0x10, 0x3F, 0x12])

        writeIORef tagsRef []
        withConfirmedWriteTransaction' pool "CREATE (:A), ()" H.empty 5 >>= \case
          Right (WriteAbortedMismatch 5 3 (Just _)) -> pure ()
          other -> expectationFailure $ either show (T.unpack . describeWriteOutcome) other
        readIORef tagsRef >>= (`shouldBe` [0x11, 0x10, 0x3F, 0x13])

        writeIORef modeRef "query-fail"
        withConfirmedWriteTransaction' pool "BAD" H.empty 1 >>= \case
          Left e | Just (ResponseErrorFailure "Neo.ClientError.Statement.SyntaxError" _) <- fromException @Error e -> pure ()
          Left e  -> expectationFailure $ "Expected SyntaxError, got: " <> show e
          Right r -> expectationFailure $ "Expected Left, got: " <> T.unpack (describeWriteOutcome r)

    -- Pool error captured as Left in both pool variants
    withRefusingPort $ \deadPort -> do
      vcDead <- mkLoopbackConfig deadPort 500 Nothing
      pool <- createPool vcDead (defaultPoolConfig { validationStrategy = NeverPing })
      destroyPool pool
      withReadOnlyTransaction' pool "RETURN 1" H.empty >>= \case
        Left e | Just (InvalidState CT.Disconnected _) <- fromException @Error e -> pure ()
        Left e  -> expectationFailure $ "Expected InvalidState Disconnected, got: " <> show e
        Right _ -> expectationFailure "Expected Left for destroyed pool (read)"
      withConfirmedWriteTransaction' pool "CREATE ()" H.empty 1 >>= \case
        Left e | Just (InvalidState CT.Disconnected _) <- fromException @Error e -> pure ()
        Left e  -> expectationFailure $ "Expected InvalidState Disconnected, got: " <> show e
        Right _ -> expectationFailure "Expected Left for destroyed pool (write)"

  it "Guarded raw and pool transaction helpers propagate ThreadKilled async exceptions" $ liftIO $ do
    beginArrived <- newEmptyMVar
    let handler 0x11 = void (tryPutMVar beginArrived ()) >> threadDelay 5_000_000 >> pure (Just (RSuccess H.empty))
        handler _    = pure (Just (RSuccess H.empty))
    withMockBoltServer handler $ \port -> do
      vc <- mkLoopbackConfig port 5000 Nothing
      let checkAsyncConn action = bracket (connect vc) close $ \conn -> do
            outcomeVar <- newEmptyMVar
            tid <- forkIO $ do
              r <- try @SomeException (action conn)
              putMVar outcomeVar $ case r of
                Left e | Just ThreadKilled <- fromException @AsyncException e -> "propagated" :: String
                other -> "unexpected: " <> show (fmap (const ()) other)
            (Timeout.timeout 2_000_000 (takeMVar beginArrived) >>= (`shouldBe` Just ()))
              `finally` killThread tid
            Timeout.timeout 2_000_000 (takeMVar outcomeVar) >>= (`shouldBe` Just "propagated")
          checkAsyncPool action = bracket (createPool vc (defaultPoolConfig { validationStrategy = NeverPing })) destroyPool $ \pool -> do
            outcomeVar <- newEmptyMVar
            tid <- forkIO $ do
              r <- try @SomeException (action pool)
              putMVar outcomeVar $ case r of
                Left e | Just ThreadKilled <- fromException @AsyncException e -> "propagated" :: String
                other -> "unexpected: " <> show (fmap (const ()) other)
            (Timeout.timeout 2_000_000 (takeMVar beginArrived) >>= (`shouldBe` Just ()))
              `finally` killThread tid
            Timeout.timeout 2_000_000 (takeMVar outcomeVar) >>= (`shouldBe` Just "propagated")
      checkAsyncConn (\c -> void $ withReadOnlyTransaction c "RETURN 1" H.empty)
      checkAsyncConn (\c -> void $ withConfirmedWriteTransaction c "CREATE ()" H.empty 1)
      checkAsyncPool (\p -> void $ withReadOnlyTransaction' p "RETURN 1" H.empty)
      checkAsyncPool (\p -> void $ withConfirmedWriteTransaction' p "CREATE ()" H.empty 1)
