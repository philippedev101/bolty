{-# LANGUAGE OverloadedStrings #-}

module Main where

import Test.Sandwich
import Data.Default (def)
import qualified Database.Bolty as B (Config, validateConfig, connect)
import qualified Validation as V
import Control.Monad.IO.Class (liftIO)

basic :: TopSpec
basic = do
  describe "Arithmetic" $ do
    it "adds" $ do
      (2 + 2) `shouldBe` 4
      (2 + 3) `shouldBe` 5

    it "subtracts" $ do
      (3 - 2) `shouldBe` 0
      warn "This test might not be right..."

  describe "Strings" $
    it "concatenates" $
      ("abc" <> "def") `shouldBe` "abcdef"

connect :: TopSpec
connect = do
  describe "Connect" $ do
    let config :: B.Config = def
    case B.validateConfig config of
      V.Failure err -> expectationFailure $ show err
      V.Success vconf -> do
        it "connects" $ do
          pipe <- B.connect vconf
          pure ()


main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions connect





-- instance Default Config where
--   def = Config { host = "127.0.0.1"
--                , port = 7687
--                , scheme = None
--                , use_tls = True
--                , versions = [Version{major = 5, minor = 0}, Version{major = 4, minor = 4}, Version{major = 4, minor = 3}, Version{major = 4, minor = 2}, Version{major = 4, minor = 1}]
--                , timeout = 10_000
--                , routing = NoRouting
--                , user_agent = UserAgent{name = "bolty", version = "5.0" }
--                }


-- validateConfig :: Config -> V.Validation [T.Text] ValidatedConfig

-- connect :: MonadPipe m => HasCallStack => ValidatedConfig -> m Pipe