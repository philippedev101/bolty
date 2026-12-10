module Integration.ProtocolV5Spec
  ( authSchemeTests
  , logonLogoffTestSuite
  , telemetryTestSuite
  , serverHintTestSuite
  ) where

import           Test.Sandwich

import           Control.Exception                 (SomeException, bracket, try)
import           Control.Monad                     (void)
import           Control.Monad.IO.Class            (liftIO)
import qualified Data.Vector                       as V
import qualified Validation                        as Val

import           Database.Bolty
import           Database.Bolty.Connection         (queryIO)
import           Database.Bolty.Value.Helpers      (supportsLogonLogoff, versionMajor, versionMinor)

import           Integration.Harness               (isAuthFailed, mkGetConfig, mkWithConn,
                                                    neo4j5Config, noAuthConfig, withCleanLabel)


authSchemeTests :: TopSpec
authSchemeTests = do
  let wpNoAuth = mkWithConn noAuthConfig

  describe "Auth schemes" $ do
    it "connects with None scheme to no-auth server" $ do
      result <- liftIO $ wpNoAuth $ \p -> queryIO p "RETURN 1 AS n"
      asInt (V.head $ V.head result) `shouldBe` Just 1

    it "None scheme and wrong Basic password both fail with AuthentificationFailed on auth-required server" $ do
      cfg <- liftIO neo4j5Config
      let checkFail sc = case validateConfig (cfg { scheme = sc }) of
            Val.Failure errs -> liftIO $ fail $ "Config invalid: " <> show errs
            Val.Success vc -> do
              result :: Either SomeException () <- liftIO $ try $ bracket (connect vc) close (\p -> void $ queryIO p "RETURN 1")
              case result of
                Left e | isAuthFailed e -> pure ()
                Left e  -> expectationFailure $ "Expected AuthentificationFailed, got: " <> show e
                Right _ -> expectationFailure "Expected authentication to fail"
      checkFail None
      checkFail (Basic "neo4j" "wrongpassword")


logonLogoffTestSuite :: TopSpec
logonLogoffTestSuite = do
  let getConf = mkGetConfig neo4j5Config
      wp :: (Connection -> IO a) -> IO a
      wp = mkWithConn neo4j5Config

  describe "LOGON/LOGOFF (Bolt 5.1+)" $ do
    it "connects with 5.1+ handshake and runs queries + transactions" $ do
      cfg <- liftIO getConf
      liftIO $ bracket (connect cfg) close $ \pipe -> do
        let ver = connectionVersion pipe
        versionMajor ver `shouldBe` 5
        (versionMinor ver >= 1) `shouldBe` True
        r <- queryIO pipe "RETURN 42 AS n"
        asInt (V.head $ V.head r) `shouldBe` Just 42
      liftIO $ withCleanLabel neo4j5Config "TestLogonTx" $ \lbl -> do
        wp $ \p -> withTransaction p $ \conn -> void $ queryIO conn ("CREATE (n:" <> lbl <> " {value: 1})")
        r <- wp $ \p -> queryIO p ("MATCH (n:" <> lbl <> ") RETURN n.value AS v")
        asInt (V.head $ V.head r) `shouldBe` Just 1

    it "logoff + logon re-authenticates on Basic auth and no-auth servers" $ do
      cfg <- liftIO getConf
      liftIO $ bracket (connect cfg) close $ \pipe -> do
        supportsLogonLogoff (connectionVersion pipe) `shouldBe` True
        r1 <- queryIO pipe "RETURN 1 AS n"
        asInt (V.head $ V.head r1) `shouldBe` Just 1
        logoff pipe
        logon pipe (Basic "neo4j" "testpassword")
        r2 <- queryIO pipe "RETURN 2 AS n"
        asInt (V.head $ V.head r2) `shouldBe` Just 2

      naCfg <- liftIO $ mkGetConfig noAuthConfig
      liftIO $ bracket (connect naCfg) close $ \pipe -> do
        supportsLogonLogoff (connectionVersion pipe) `shouldBe` True
        r1 <- queryIO pipe "RETURN 1 AS n"
        asInt (V.head $ V.head r1) `shouldBe` Just 1
        logoff pipe
        logon pipe None
        r2 <- queryIO pipe "RETURN 2 AS n"
        asInt (V.head $ V.head r2) `shouldBe` Just 2


telemetryTestSuite :: TopSpec
telemetryTestSuite = do
  let getConf = mkGetConfig neo4j5Config

  describe "Telemetry" $ do
    it "sendTelemetry and session telemetry do not break operations" $ do
      cfg <- liftIO getConf
      liftIO $ bracket (connect cfg) close $ \pipe -> do
        sendTelemetry pipe ManagedTransactions
        r <- queryIO pipe "RETURN 1 AS n"
        asInt (V.head $ V.head r) `shouldBe` Just 1

      liftIO $ bracket (createPool cfg defaultPoolConfig) destroyPool $ \pool -> do
        session <- createSession pool defaultSessionConfig
        r1 <- writeTransaction session $ \conn -> queryIO conn "RETURN 42 AS n"
        asInt (V.head $ V.head r1) `shouldBe` Just 42
        r2 <- readTransaction session $ \conn -> queryIO conn "RETURN 99 AS n"
        asInt (V.head $ V.head r2) `shouldBe` Just 99


serverHintTestSuite :: TopSpec
serverHintTestSuite = do
  let getConf = mkGetConfig neo4j5Config

  describe "Server hints" $ do
    it "reports positive server idle timeout (when sent) and pool works with hint" $ do
      cfg <- liftIO getConf
      sto <- liftIO $ bracket (connect cfg) close (pure . connectionServerIdleTimeout)
      -- Neo4j Community defaults may omit connection.recv_timeout_seconds; if sent it must be positive
      maybe True (> 0) sto `shouldBe` True
      liftIO $ bracket (createPool cfg defaultPoolConfig) destroyPool $ \pool -> do
        r <- withConnection pool $ \p -> queryIO p "RETURN 1 AS n"
        asInt (V.head $ V.head r) `shouldBe` Just 1
