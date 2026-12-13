module Test.Bolty.ProtocolSpec
  ( protocolSpec
  ) where

import           Test.Sandwich

import qualified Data.ByteString         as BS
import qualified Data.ByteString.Lazy    as BSL
import           Data.Default            (def)
import qualified Data.HashMap.Strict     as HM
import           Data.Maybe              (isJust)
import           Data.PackStream         (PackStream(..), PackStreamError(..), Ps(..), pack',
                                          renderPackStreamError, structure0, structure3, unpack')
import qualified Data.Text               as T
import qualified Data.Vector             as V
import qualified Validation              as Val

import           Database.Bolty
import           Database.Bolty.Internal (Begin(..), Discard(Discard), Hello(..), Logon(..),
                                          Pull(..), Request(..), Response(..), Route(..),
                                          RouteExtra(..), RunAutoCommitTransaction(..),
                                          RunExplicitTransaction(..), RunExtra(..), ServerState(..),
                                          SuccessPull(..), SuccessRun(..),
                                          SuccessRunAutoCommitTransaction(..),
                                          SuccessRunExplicitTransaction(..), ValidatedConfig(..),
                                          boltVersionsToSpec, chunkMessage, defaultPull,
                                          defaultRunExtra, extractBookmark,
                                          makeResponseRunAutoCommitTransaction, makeSuccessPull,
                                          mkRunAutoCommit, successQid, supportsLogonLogoff,
                                          supportsTelemetry, txConfigToBegin, versionAccepted)


setUserAgent :: UserAgent -> Config -> Config
setUserAgent ua Config{..} = Config { user_agent = ua, .. }

setScheme :: Scheme -> Config -> Config
setScheme sc Config{..} = Config { scheme = sc, .. }

setRouting :: Routing -> Config -> Config
setRouting r Config{..} = Config { routing = r, .. }

protocolSpec :: TopSpec
protocolSpec = do
  configTests
  versionTests
  errorTests
  messageTests
  accessModeTests
  chunkFramingTests
  responseMetaTests


configTests :: TopSpec
configTests = describe "Config validation" $ do
  it "validates default config and preserves callbacks" $ do
    case validateConfig (def :: Config) of
      Val.Failure errs -> expectationFailure $ "Default config should validate: " <> show errs
      Val.Success vc   -> do
        isJust (queryLogger (vcConfig vc)) `shouldBe` False
        isJust (queryErrorLogger (vcConfig vc)) `shouldBe` False
        isJust (notificationHandler (vcConfig vc)) `shouldBe` False
    let cfg = (def :: Config)
          { queryLogger      = Just (\_ _ -> pure ())
          , queryErrorLogger = Just (\_ -> pure ())
          }
    case validateConfig cfg of
      Val.Failure errs -> expectationFailure $ "Config with loggers should validate: " <> show errs
      Val.Success vc   -> do
        isJust (queryLogger (vcConfig vc)) `shouldBe` True
        isJust (queryErrorLogger (vcConfig vc)) `shouldBe` True

  it "rejects empty host, empty user_agent fields, empty version list, invalid Scheme, and invalid timeout" $ do
    let expectInvalid label cfg = case validateConfig cfg of
          Val.Failure _ -> pure ()
          Val.Success _ -> expectationFailure (label <> " should be rejected")
    expectInvalid "empty host" ((def :: Config) { host = "" })
    expectInvalid "whitespace host" ((def :: Config) { host = "   " })
    expectInvalid "port = 0" ((def :: Config) { port = 0 })
    expectInvalid "empty ua name" (setUserAgent (UserAgent "" "1.0") (def :: Config))
    expectInvalid "whitespace ua name" (setUserAgent (UserAgent "   " "1.0") (def :: Config))
    expectInvalid "slash in ua name" (setUserAgent (UserAgent "my/app" "1.0") (def :: Config))
    expectInvalid "empty ua version" (setUserAgent (UserAgent "bolty" "") (def :: Config))
    expectInvalid "whitespace ua version" (setUserAgent (UserAgent "bolty" "  ") (def :: Config))
    expectInvalid "empty RoutingSpec address" (setRouting (RoutingSpec "" HM.empty) (def :: Config))
    expectInvalid "whitespace RoutingSpec address" (setRouting (RoutingSpec "  " HM.empty) (def :: Config))
    expectInvalid "empty versions" ((def :: Config) { versions = [] })
    expectInvalid "empty Basic principal" (setScheme (Basic "" "pw") (def :: Config))
    expectInvalid "empty Basic credentials" (setScheme (Basic "neo4j" "") (def :: Config))
    expectInvalid "empty Bearer token" (setScheme (Bearer "") (def :: Config))
    expectInvalid "empty Kerberos ticket" (setScheme (Kerberos "") (def :: Config))
    expectInvalid "timeout = 0" ((def :: Config) { timeout = 0 })
    expectInvalid "negative timeout" ((def :: Config) { timeout = -100 })
    expectInvalid "overflowing timeout" ((def :: Config) { timeout = maxBound })

    case validateConfig (setScheme (Kerberos "base64-ticket") (def :: Config)) of
      Val.Success _    -> pure ()
      Val.Failure errs -> expectationFailure ("Kerberos ticket should validate: " <> show errs)
    let expectedSchemes =
          [ (None, HM.fromList [("scheme", PsString "none")])
          , (Basic "neo4j" "pw", HM.fromList [("scheme", PsString "basic"), ("principal", PsString "neo4j"), ("credentials", PsString "pw")])
          , (Bearer "jwt", HM.fromList [("scheme", PsString "bearer"), ("credentials", PsString "jwt")])
          , (Kerberos "base64-ticket", HM.fromList [("scheme", PsString "kerberos"), ("principal", PsString ""), ("credentials", PsString "base64-ticket")])
          ]
    mapM_ (\(s, expectedDict) -> do
      toPs s `shouldBe` PsDictionary expectedDict
      (fromPs (PsDictionary expectedDict) == Right s) `shouldBe` True
      toPs (Logon s) `shouldBe` PsDictionary expectedDict
      case fromPs @Logon (PsDictionary expectedDict) of
        Right (Logon s') -> (s' == s) `shouldBe` True
        Left err         -> expectationFailure (T.unpack (renderPackStreamError err))
      case toPs (Hello (UserAgent "bolty" "0.5") s NoRouting False) of
        PsDictionary hm ->
          mapM_ (\(k, v) -> HM.lookup k hm `shouldBe` Just v) (HM.toList expectedDict)
        other -> expectationFailure ("Expected PsDictionary for Hello, got: " <> show other)
      ) expectedSchemes

    let expectSchemeErr dict = case fromPs @Scheme (PsDictionary dict) of
          Left _  -> pure ()
          Right _ -> expectationFailure ("Expected Scheme decode error for: " <> show dict)
    expectSchemeErr HM.empty
    expectSchemeErr (HM.singleton "scheme" (PsString "unknown"))
    expectSchemeErr (HM.singleton "scheme" (PsString "kerberos"))
    expectSchemeErr (HM.singleton "scheme" (PsString "bearer"))
    expectSchemeErr (HM.fromList [("scheme", PsString "basic"), ("principal", PsString "neo4j")])
    expectSchemeErr (HM.fromList [("scheme", PsString "basic"), ("credentials", PsString "pw")])


versionTests :: TopSpec
versionTests = describe "Version negotiation & helpers" $ do
  it "accepts Bolt 4.4 and 5.0..5.4, rejects < 4.4 and 5.5" $ do
    let expectValid v = case validateConfig ((def :: Config) { versions = [v] }) of
          Val.Failure errs -> expectationFailure $ T.unpack (formatVersion v) <> " should validate: " <> show errs
          Val.Success _    -> pure ()
        expectInvalid v = case validateConfig ((def :: Config) { versions = [v] }) of
          Val.Failure _ -> pure ()
          Val.Success _ -> expectationFailure $ T.unpack (formatVersion v) <> " should be rejected"
    mapM_ expectValid [Version 4 4, Version 0 5, Version 1 5, Version 2 5, Version 3 5, Version 4 5]
    mapM_ expectInvalid [Version 0 3, Version 1 4, Version 3 4, Version 5 5]

  it "default config offers 5.4 down to 4.4 and formatVersion/decodeVersion/encodeVersion round-trip" $ do
    let vs = versions (def :: Config)
    any (\v -> v == Version { major = 5, minor = 4 }) vs `shouldBe` True
    any (\v -> v == Version { major = 4, minor = 4 }) vs `shouldBe` True
    formatVersion Version { major = 5, minor = 4 } `shouldBe` "5.4"
    formatVersion Version { major = 4, minor = 4 } `shouldBe` "4.4"
    decodeVersion 0x00000405 `shouldBe` Version { major = 5, minor = 4 }
    encodeVersion Version { major = 5, minor = 4 } `shouldBe` 0x00000405
    decodeVersion (encodeVersion Version { major = 4, minor = 4 }) `shouldBe` Version { major = 4, minor = 4 }
    show Version { major = 5, minor = 4 } `shouldBe` "Version {minor = 4, major = 5}"

  it "boltVersionsToSpec formats rejected versions numerically and deduplicates" $ do
    case boltVersionsToSpec [Version 0 3] of
      Val.Failure [err] -> T.isPrefixOf "3.0:" err `shouldBe` True
      other             -> expectationFailure $ "Expected single Failure, got: " <> show other
    boltVersionsToSpec [Version 4 5, Version 4 5, Version 3 5, Version 3 5]
      `shouldBe` boltVersionsToSpec [Version 4 5, Version 3 5]

  it "versionAccepted rejects 0x00000000 and non-zero upper 16 bits, accepts offered ranges, avoids Word8 underflow" $ do
    let specs = case boltVersionsToSpec [Version 4 5, Version 3 5, Version 2 5, Version 1 5, Version 0 5, Version 4 4] of
                  Val.Success ws -> ws
                  Val.Failure e  -> error (show e)
    versionAccepted 0 specs          `shouldBe` False
    versionAccepted 0x48545450 specs `shouldBe` False
    versionAccepted 0x00010405 specs `shouldBe` False
    versionAccepted 0x01000405 specs `shouldBe` False
    versionAccepted 0x00000405 specs `shouldBe` True
    versionAccepted 0x00000005 specs `shouldBe` True
    versionAccepted 0x00000404 specs `shouldBe` True
    versionAccepted 0x00000304 specs `shouldBe` False
    versionAccepted 0x00000505 specs `shouldBe` False
    versionAccepted 0x00000005 [0x00050105] `shouldBe` True
    versionAccepted 0x00000205 [0x00050105] `shouldBe` False

  it "supportsLogonLogoff (>= 5.1) and supportsTelemetry (>= 5.4)" $ do
    supportsLogonLogoff Version { major = 4, minor = 4 } `shouldBe` False
    supportsLogonLogoff Version { major = 5, minor = 0 } `shouldBe` False
    supportsLogonLogoff Version { major = 5, minor = 1 } `shouldBe` True
    supportsLogonLogoff Version { major = 5, minor = 4 } `shouldBe` True
    supportsTelemetry   Version { major = 4, minor = 4 } `shouldBe` False
    supportsTelemetry   Version { major = 5, minor = 0 } `shouldBe` False
    supportsTelemetry   Version { major = 5, minor = 3 } `shouldBe` False
    supportsTelemetry   Version { major = 5, minor = 4 } `shouldBe` True


errorTests :: TopSpec
errorTests = describe "Error equality and renderError" $ do
  it "derives Eq on Error and renders every Error constructor cleanly" $ do
    (CannotReadResponse UnexpectedEOF == CannotReadResponse UnexpectedEOF) `shouldBe` True
    (CannotReadResponse UnexpectedEOF == CannotReadResponse InvalidUtf8) `shouldBe` False
    T.isInfixOf "reading" (renderError (TimeOut "reading")) `shouldBe` True
    T.isInfixOf "authentication" (renderError AuthentificationFailed) `shouldBe` True
    T.isInfixOf "0x00000000" (renderError (UnsupportedServerVersion 0)) `shouldBe` True
    T.isInfixOf "RESET" (renderError ResetFailed) `shouldBe` True
    T.isInfixOf "unexpected end" (renderError (CannotReadResponse UnexpectedEOF)) `shouldBe` True
    T.isInfixOf "RECORD" (renderError ResponseErrorRecords) `shouldBe` True
    T.isInfixOf "oops" (renderError (WrongMessageFormat "oops")) `shouldBe` True
    T.isInfixOf "IGNORED" (renderError ResponseErrorIgnored) `shouldBe` True
    renderError (ResponseErrorFailure "Neo.Err" "boom") `shouldBe` "Neo.Err: boom"
    T.isInfixOf "Defunct" (renderError (InvalidState Defunct "RUN")) `shouldBe` True
    T.isInfixOf "no routers" (renderError (RoutingTableError "no routers")) `shouldBe` True


messageTests :: TopSpec
messageTests = describe "Bolt message serialization & fromPs round-trips" $ do
  it "HELLO encodes None/Basic/Routing/patch_bolt and round-trips through Request fromPs" $ do
    let hNone = Hello (UserAgent "bolty" "2.0") None NoRouting False
    case toPs (RHello hNone) of
      PsStructure 0x01 fs -> case V.head fs of
        PsDictionary m -> do
          HM.lookup "user_agent" m `shouldBe` Just (PsString "bolty/2.0")
          HM.lookup "scheme" m     `shouldBe` Just (PsString "none")
          HM.member "routing" m    `shouldBe` False
          HM.member "patch_bolt" m `shouldBe` False
        _ -> expectationFailure "expected dictionary"
      _ -> expectationFailure "expected HELLO structure"

    let hBasic = Hello (UserAgent "bolty" "2.0") (Basic "neo4j" "password") Routing True
    case toPs (RHello hBasic) of
      PsStructure 0x01 fs -> case V.head fs of
        PsDictionary m -> do
          HM.lookup "scheme" m      `shouldBe` Just (PsString "basic")
          HM.lookup "principal" m   `shouldBe` Just (PsString "neo4j")
          HM.lookup "credentials" m `shouldBe` Just (PsString "password")
          HM.lookup "routing" m     `shouldBe` Just (PsDictionary HM.empty)
          HM.lookup "patch_bolt" m  `shouldBe` Just (PsList (V.singleton (PsString "utc")))
        _ -> expectationFailure "expected dictionary"
      _ -> expectationFailure "expected HELLO structure"

    case (unpack' (pack' (RHello hBasic)) :: Either PackStreamError Request) of
      Right (RHello h') -> do
        (h'.user_agent == UserAgent "bolty" "2.0")  `shouldBe` True
        (h'.scheme     == Basic "neo4j" "password") `shouldBe` True
        (h'.routing    == Routing)                  `shouldBe` True
        h'.patchBolt `shouldBe` True
      Left e  -> expectationFailure $ "RHello unpack failed: " <> T.unpack (renderPackStreamError e)
      Right _ -> expectationFailure "Expected RHello constructor"

  it "GOODBYE (0x02), RESET (0x0F), LOGON (0x6A), LOGOFF (0x6B), and TELEMETRY (0x54) round-trip through Request fromPs" $ do
    toPs RGoodbye `shouldBe` structure0 0x02
    toPs RReset   `shouldBe` structure0 0x0F
    toPs RLogoff  `shouldBe` structure0 0x6B
    case (unpack' (pack' RGoodbye) :: Either PackStreamError Request) of
      Right RGoodbye -> pure ()
      _              -> expectationFailure "Expected RGoodbye"
    case (unpack' (pack' RReset) :: Either PackStreamError Request) of
      Right RReset -> pure ()
      _            -> expectationFailure "Expected RReset"
    case (unpack' (pack' RLogoff) :: Either PackStreamError Request) of
      Right RLogoff -> pure ()
      _             -> expectationFailure "Expected RLogoff"

    let logonReq = RLogon (Logon (Basic "neo4j" "pass"))
    case (unpack' (pack' logonReq) :: Either PackStreamError Request) of
      Right (RLogon (Logon sc)) -> (sc == Basic "neo4j" "pass") `shouldBe` True
      Left e  -> expectationFailure $ "RLogon unpack failed: " <> T.unpack (renderPackStreamError e)
      Right _ -> expectationFailure "Expected RLogon"

    mapM_ (\(api, expectedInt) -> do
        let req = RTelemetry api
        case toPs req of
          PsStructure 0x54 fs -> fs `shouldBe` V.singleton (PsInteger expectedInt)
          other -> expectationFailure $ "Expected 0x54 structure, got: " <> show other
        case (unpack' (pack' req) :: Either PackStreamError Request) of
          Right (RTelemetry api') -> api' `shouldBe` api
          Left e  -> expectationFailure $ "RTelemetry unpack failed: " <> T.unpack (renderPackStreamError e)
          Right _ -> expectationFailure "Expected RTelemetry"
      )
      [ (ManagedTransactions,  0)
      , (ExplicitTransactions, 1)
      , (ImplicitTransactions, 2)
      , (ExecuteQuery,         3)
      ]

  it "ROUTE (0x66) round-trips address, bookmarks, and extra through Request fromPs" $ do
    let route = Route (HM.singleton "address" (PsString "localhost:7687"))
                      (V.fromList ["bk1", "bk2"])
                      (RouteExtra (Just "neo4j") (Just "alice"))
    case (unpack' (pack' (RRoute route)) :: Either PackStreamError Request) of
      Right (RRoute Route{routing, bookmarks, extra}) -> do
        routing        `shouldBe` HM.singleton "address" (PsString "localhost:7687")
        bookmarks      `shouldBe` V.fromList ["bk1", "bk2"]
        extra.db       `shouldBe` Just "neo4j"
        extra.imp_user `shouldBe` Just "alice"
      Left e  -> expectationFailure $ "RRoute unpack failed: " <> T.unpack (renderPackStreamError e)
      Right _ -> expectationFailure "Expected RRoute"

  it "SUCCESS response round-trips through Response fromPs" $ do
    let meta = HM.fromList [("server", PsString "Neo4j/5.26.0"), ("connection_id", PsString "bolt-1")]
    case (unpack' (pack' (RSuccess meta)) :: Either PackStreamError Response) of
      Right (RSuccess meta') -> meta' `shouldBe` meta
      Left e  -> expectationFailure $ "RSuccess unpack failed: " <> T.unpack (renderPackStreamError e)
      Right _ -> expectationFailure "Expected RSuccess"

  it "UserAgent, Routing, TxConfig/Begin, RUN, Pull, and Discard encode cleanly and round-trip" $ do
    let ua = UserAgent "bolty" "2.0"
        encUa = pack' ua
    BS.head encUa `shouldBe` 0x89
    ((unpack' encUa :: Either PackStreamError UserAgent) == Right ua) `shouldBe` True
    let expectBadUa ps = case fromPs @UserAgent ps of
          Left _  -> pure ()
          Right v -> expectationFailure ("Expected UserAgent decode error for " <> show ps <> ", got: " <> show v)
    expectBadUa (PsString "no-slash")
    expectBadUa (PsString "/1.0")
    expectBadUa (PsString "bolty/")
    expectBadUa (PsInteger 1)

    mapM_ (\r -> ((fromPs (toPs r) :: Either PackStreamError Routing) == Right r) `shouldBe` True)
      [ NoRouting
      , Routing
      , RoutingSpec "core1:7687" HM.empty
      , RoutingSpec "core1:7687" (HM.singleton "region" "eu")
      ]
    case fromPs @Routing (PsDictionary (HM.fromList [("routing", PsDictionary HM.empty), ("extra", PsInteger 1)])) of
      Left _  -> pure ()
      Right _ -> expectationFailure "Expected Routing decode error on extra sibling key"

    let txCfg = defaultTxConfig
          { txMode      = ReadAccess
          , txTimeout   = Just 2500
          , txMetadata  = HM.singleton "app" (PsString "timey")
          , txBookmarks = V.singleton "bm-1"
          , txDatabase  = Just "analytics"
          , txImpUser   = Just "alice"
          }
        bFull = txConfigToBegin txCfg
    case (unpack' (pack' bFull) :: Either PackStreamError Begin) of
      Right b' -> do
        b'.mode        `shouldBe` ReadAccess
        b'.tx_timeout  `shouldBe` Just 2500
        b'.tx_metadata `shouldBe` HM.singleton "app" (PsString "timey")
        b'.bookmarks   `shouldBe` V.singleton "bm-1"
        b'.db          `shouldBe` Just "analytics"
        b'.imp_user    `shouldBe` Just "alice"
      Left e -> expectationFailure (T.unpack (renderPackStreamError e))

    let b = Begin V.empty Nothing HM.empty WriteAccess Nothing Nothing
    case toPs b of
      PsDictionary m -> do
        HM.member "tx_timeout" m `shouldBe` False
        HM.member "db" m         `shouldBe` False
        HM.member "imp_user" m   `shouldBe` False
        HM.lookup "mode" m       `shouldBe` Just (PsString "w")
      other -> expectationFailure $ "Expected PsDictionary, got: " <> show other
    case (unpack' (pack' b) :: Either PackStreamError Begin) of
      Right b' -> do
        b'.mode `shouldBe` WriteAccess
        b'.db   `shouldBe` Nothing
      Left e -> expectationFailure (T.unpack (renderPackStreamError e))

    let racReq = RRunAutoCommitTransaction (mkRunAutoCommit "RETURN 1" HM.empty)
    case toPs racReq of
      PsStructure 0x10 fs -> case fs V.! 2 of
        PsDictionary extra -> do
          HM.member "db" extra         `shouldBe` False
          HM.member "tx_timeout" extra `shouldBe` False
          HM.member "imp_user" extra   `shouldBe` False
        other -> expectationFailure $ "Expected extra dict, got: " <> show other
      other -> expectationFailure $ "Expected 0x10 structure, got: " <> show other
    case (unpack' (pack' racReq) :: Either PackStreamError Request) of
      Right (RRunAutoCommitTransaction rac) -> do
        rac.query `shouldBe` "RETURN 1"
        rac.mode  `shouldBe` WriteAccess
      _ -> expectationFailure "Expected RRunAutoCommitTransaction"

    let rexReq = RRunExplicitTransaction (RunExplicitTransaction "RETURN 1" HM.empty defaultRunExtra)
    case toPs rexReq of
      PsStructure 0x10 fs -> fs V.! 2 `shouldBe` PsDictionary HM.empty
      other -> expectationFailure $ "Expected 0x10 structure, got: " <> show other
    case (unpack' (pack' rexReq) :: Either PackStreamError Request) of
      Right (RRunExplicitTransaction rx) -> rx.query `shouldBe` "RETURN 1"
      _ -> expectationFailure "Expected RRunExplicitTransaction"

    defaultPull.n `shouldBe` 1000
    mapM_ (\p -> case (unpack' (pack' p) :: Either PackStreamError Pull) of
        Right p' -> (p'.n, p'.qid) `shouldBe` (p.n, p.qid)
        Left e   -> expectationFailure (T.unpack (renderPackStreamError e))
      ) [ defaultPull, Pull (-1) Nothing, Pull 1000 (Just 7) ]

    let dAuto = Discard (-1) Nothing
        dTx   = Discard (-1) (Just 4)
    case toPs dAuto of
      PsDictionary m -> HM.member "qid" m `shouldBe` False
      other -> expectationFailure $ "Expected PsDictionary, got: " <> show other
    case toPs dTx of
      PsDictionary m -> HM.lookup "qid" m `shouldBe` Just (PsInteger 4)
      other -> expectationFailure $ "Expected PsDictionary, got: " <> show other
    case (unpack' (pack' (RDiscard dAuto)) :: Either PackStreamError Request) of
      Right (RDiscard (Discard dn dqid)) -> (dn, dqid) `shouldBe` (-1, Nothing)
      _ -> expectationFailure "Expected RDiscard (auto)"
    case (unpack' (pack' (RDiscard dTx)) :: Either PackStreamError Request) of
      Right (RDiscard (Discard dn dqid)) -> (dn, dqid) `shouldBe` (-1, Just 4)
      _ -> expectationFailure "Expected RDiscard (explicit tx)"


accessModeTests :: TopSpec
accessModeTests = describe "AccessMode" $ do
  it "encodes, round-trips, enumerates, and rejects invalid shapes" $ do
    toPs ReadAccess  `shouldBe` PsString "r"
    toPs WriteAccess `shouldBe` PsString "w"
    (fromPs (toPs ReadAccess)  :: Either PackStreamError AccessMode) `shouldBe` Right ReadAccess
    (fromPs (toPs WriteAccess) :: Either PackStreamError AccessMode) `shouldBe` Right WriteAccess
    [minBound .. maxBound] `shouldBe` [ReadAccess, WriteAccess]
    let expectErr ps = case (fromPs ps :: Either PackStreamError AccessMode) of
          Left _  -> pure ()
          Right a -> expectationFailure $ "Expected Left, got: " <> show a
    mapM_ expectErr [PsString "x", PsString "", PsInteger 1]

  it "Begin, RunExtra, and autocommit RUN default absent mode to WriteAccess and reject invalid mode" $ do
    let baseDict = HM.fromList
          [ ("bookmarks", toPs (V.empty :: V.Vector T.Text))
          , ("tx_metadata", PsDictionary HM.empty)
          ]
    case (fromPs (PsDictionary baseDict) :: Either PackStreamError Begin) of
      Right b -> b.mode `shouldBe` WriteAccess
      Left e  -> expectationFailure (T.unpack (renderPackStreamError e))
    case (fromPs (PsDictionary (HM.insert "mode" (PsString "r") baseDict)) :: Either PackStreamError Begin) of
      Right b -> b.mode `shouldBe` ReadAccess
      Left e  -> expectationFailure (T.unpack (renderPackStreamError e))
    case (fromPs (PsDictionary (HM.insert "mode" (PsString "x") baseDict)) :: Either PackStreamError Begin) of
      Left _  -> pure ()
      Right b -> expectationFailure $ "Expected Left, got mode=" <> show b.mode

    case (fromPs (PsDictionary baseDict) :: Either PackStreamError RunExtra) of
      Right r -> r.mode `shouldBe` WriteAccess
      Left e  -> expectationFailure (T.unpack (renderPackStreamError e))
    case (fromPs (PsDictionary (HM.insert "mode" (PsString "r") baseDict)) :: Either PackStreamError RunExtra) of
      Right r -> r.mode `shouldBe` ReadAccess
      Left e  -> expectationFailure (T.unpack (renderPackStreamError e))
    case (fromPs (PsDictionary (HM.insert "mode" (PsString "X") baseDict)) :: Either PackStreamError RunExtra) of
      Left _  -> pure ()
      Right r -> expectationFailure $ "Expected Left, got mode=" <> show r.mode

    let runReq = structure3 0x10 (PsString "RETURN 1") (PsDictionary HM.empty) (PsDictionary baseDict)
    case (fromPs runReq :: Either PackStreamError Request) of
      Right (RRunAutoCommitTransaction rac) -> rac.mode `shouldBe` WriteAccess
      Left e  -> expectationFailure (T.unpack (renderPackStreamError e))
      Right _ -> expectationFailure "Expected RRunAutoCommitTransaction"

    let runReqR = structure3 0x10 (PsString "RETURN 1") (PsDictionary HM.empty) (PsDictionary (HM.insert "mode" (PsString "r") baseDict))
    case (fromPs runReqR :: Either PackStreamError Request) of
      Right (RRunAutoCommitTransaction rac) -> rac.mode `shouldBe` ReadAccess
      Left e  -> expectationFailure (T.unpack (renderPackStreamError e))
      Right _ -> expectationFailure "Expected RRunAutoCommitTransaction (ReadAccess)"

    let runReqBad = structure3 0x10 (PsString "RETURN 1") (PsDictionary HM.empty) (PsDictionary (HM.insert "mode" (PsString "x") baseDict))
    case (fromPs runReqBad :: Either PackStreamError Request) of
      Left _  -> pure ()
      Right _ -> expectationFailure "Expected Left for invalid mode in autocommit RUN"


chunkFramingTests :: TopSpec
chunkFramingTests = describe "Bolt chunk framing (chunkMessage)" $ do
  let unchunk :: BS.ByteString -> Either String BS.ByteString
      unchunk = go []
        where
          go acc bs
            | BS.length bs < 2 = Left "truncated chunk header"
            | otherwise =
                let sz   = fromIntegral (BS.index bs 0) * 256 + fromIntegral (BS.index bs 1)
                    rest = BS.drop 2 bs
                in if sz == 0
                     then if BS.null rest
                            then Right (BS.concat (reverse acc))
                            else Left "trailing bytes after 0x0000 terminator"
                     else if BS.length rest < sz
                            then Left "truncated chunk body"
                            else go (BS.take sz rest : acc) (BS.drop sz rest)

  it "frames empty, <65KB, exact 65535, 65536 (2 chunks), and 150000 (3 chunks) losslessly" $ do
    let f0 = chunkMessage BSL.empty
    f0 `shouldBe` BS.pack [0x00, 0x00]
    unchunk f0 `shouldBe` Right BS.empty

    let p1 = BS.replicate 100 0x41
        f1 = chunkMessage (BSL.fromStrict p1)
    BS.take 2 f1 `shouldBe` BS.pack [0x00, 0x64]
    BS.drop (BS.length f1 - 2) f1 `shouldBe` BS.pack [0x00, 0x00]
    unchunk f1 `shouldBe` Right p1

    let p2 = BS.replicate 65535 0x42
        f2 = chunkMessage (BSL.fromStrict p2)
    BS.length f2 `shouldBe` (2 + 65535 + 2)
    BS.take 2 f2 `shouldBe` BS.pack [0xFF, 0xFF]
    unchunk f2 `shouldBe` Right p2

    let p3 = BS.replicate 65536 0x43
        f3 = chunkMessage (BSL.fromStrict p3)
    BS.length f3 `shouldBe` (2 + 65535 + 2 + 1 + 2)
    BS.take 2 (BS.drop (2 + 65535) f3) `shouldBe` BS.pack [0x00, 0x01]
    unchunk f3 `shouldBe` Right p3

    let p4 = BS.pack [fromIntegral (i `mod` 251) | i <- [0 .. 149999 :: Int]]
        f4 = chunkMessage (BSL.fromStrict p4)
    BS.length f4 `shouldBe` (2 + 65535 + 2 + 65535 + 2 + 18930 + 2)
    unchunk f4 `shouldBe` Right p4


responseMetaTests :: TopSpec
responseMetaTests = describe "Response metadata & bookmarks" $ do
  it "makeSuccessPull accepts absent optional fields and rejects mistyped fields" $ do
    case makeSuccessPull V.empty HM.empty of
      Right sp -> do
        let qi = infos sp
        qi.t_last `shouldBe` 0
        qi.type_  `shouldBe` ""
        qi.db     `shouldBe` ""
      Left e -> expectationFailure (T.unpack e)
    case makeSuccessPull V.empty (HM.singleton "t_last" (PsString "bad")) of
      Left _  -> pure ()
      Right _ -> expectationFailure "Expected Left for mistyped t_last"

  it "makeResponseRunAutoCommitTransaction distinguishes AutoCommit vs ExplicitTransaction qid" $ do
    case makeResponseRunAutoCommitTransaction HM.empty of
      Right sr@(AutoCommitTransaction r) -> do
        r.fields  `shouldBe` V.empty
        r.t_first `shouldBe` 0
        successQid sr `shouldBe` Nothing
      _ -> expectationFailure "Expected AutoCommitTransaction"
    let meta = HM.fromList
          [ ("fields", PsList (V.singleton (PsString "x")))
          , ("t_first", PsInteger 5)
          , ("qid", PsInteger 7)
          ]
    case makeResponseRunAutoCommitTransaction meta of
      Right sr@(ExplicitTransaction r) -> do
        r.qid     `shouldBe` 7
        r.t_first `shouldBe` 5
        successQid sr `shouldBe` Just 7
      _ -> expectationFailure "Expected ExplicitTransaction"

  it "extractBookmark extracts string bookmark and ignores missing or non-string" $ do
    extractBookmark (HM.singleton "bookmark" (PsString "FB:kcwQ123")) `shouldBe` Just "FB:kcwQ123"
    extractBookmark (HM.singleton "server" (PsString "Neo4j/5.26"))   `shouldBe` Nothing
    extractBookmark (HM.singleton "bookmark" (PsInteger 42))         `shouldBe` Nothing
