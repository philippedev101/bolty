{-# LANGUAGE OverloadedStrings #-}

module Main where

import           Control.Monad.IO.Class            (liftIO)
import           Test.Sandwich

import           Data.Default                      (def)
import qualified Data.Vector                       as V
import qualified Validation                        as Val

import           Database.Bolty
import           Data.PackStream.Ps                (Ps(..))


-- | Neo4j test config: localhost:7687 with basic auth neo4j/testpassword, no TLS
testConfig :: Config
testConfig = def
  { host    = "127.0.0.1"
  , port    = 7687
  , scheme  = Basic "neo4j" "testpassword"
  , use_tls = False
  }


-- | Helper to get a validated config or fail the test
getConfig :: IO ValidatedConfig
getConfig = case validateConfig testConfig of
  Val.Failure errs -> fail $ "Config invalid: " <> show errs
  Val.Success cfg  -> pure cfg


integrationTests :: TopSpec
integrationTests = describe "Integration tests (Neo4j)" $ do

  it "connects and disconnects" $ do
    cfg <- liftIO getConfig
    pipe <- liftIO $ connect cfg
    liftIO $ close pipe

  it "runs RETURN 1 and gets result" $ do
    cfg <- liftIO getConfig
    pipe <- liftIO $ connect cfg
    result <- liftIO $ run pipe $ query "RETURN 1 AS n"
    liftIO $ close pipe
    V.length result `shouldBe` 1
    let record = V.head result
    V.length record `shouldBe` 1
    case asInt (V.head record) of
      Just n  -> n `shouldBe` 1
      Nothing -> expectationFailure $ "Expected integer, got: " <> show (V.head record)

  it "runs RETURN with string" $ do
    cfg <- liftIO getConfig
    pipe <- liftIO $ connect cfg
    result <- liftIO $ run pipe $ query "RETURN 'hello' AS greeting"
    liftIO $ close pipe
    V.length result `shouldBe` 1
    let record = V.head result
    case asText (V.head record) of
      Just t  -> t `shouldBe` "hello"
      Nothing -> expectationFailure $ "Expected text, got: " <> show (V.head record)

  it "runs UNWIND to get multiple rows" $ do
    cfg <- liftIO getConfig
    pipe <- liftIO $ connect cfg
    result <- liftIO $ run pipe $ query "UNWIND range(1, 5) AS n RETURN n"
    liftIO $ close pipe
    V.length result `shouldBe` 5

  it "runs query with full metadata" $ do
    cfg <- liftIO getConfig
    pipe <- liftIO $ connect cfg
    result <- liftIO $ run pipe $ query' "RETURN 42 AS answer"
    liftIO $ close pipe
    V.length (records result) `shouldBe` 1


main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions integrationTests
