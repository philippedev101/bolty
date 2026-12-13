module Integration.DecodePoolSpec
  ( decodeTestSuite
  , poolConfigTestSuite
  ) where

import           Test.Sandwich

import           Control.Concurrent                (threadDelay)
import           Control.Exception                 (IOException, SomeException, bracket,
                                                    fromException, try)
import           Control.Monad                     (void)
import           Control.Monad.IO.Class            (liftIO)
import           Data.Default                      (def)
import qualified Data.HashMap.Strict               as H
import           Data.Int                          (Int64)
import           Data.IORef                        (modifyIORef', newIORef, readIORef)
import           Data.Maybe                        (isJust)
import qualified Data.Text                         as T
import qualified Data.Vector                       as V
import           Effectful                         (runEff)
import qualified Effectful.State.Static.Local      as EState

import           Data.PackStream.Ps                (Ps(..))
import           Database.Bolty
import           Database.Bolty.Decode             (DecodeError(..))
import           Database.Bolty.Internal           (queryIO)
import qualified Database.Bolty.Mtl                as Mtl

import           Integration.Harness               (PersonResult(..), mkGetConfig, mkWithConn,
                                                    neo4j5Config, withClosedPort)


decodeTestSuite :: TopSpec
decodeTestSuite = do
  let wp :: (Connection -> IO a) -> IO a
      wp = mkWithConn neo4j5Config

  describe "Record decoding & single-row queries (integration)" $ do
    it "queryWith, query (FromBolt), queryResult, queryMeta, and type mismatch decoding" $ do
      liftIO $ wp $ \conn -> runBolt conn $ do
        r1 <- queryWith (column 0 int64) "RETURN 1 AS n" mempty
        liftIO $ r1 `shouldBe` Right (V.singleton 1)

        r2 <- queryWith (column 0 int64) "RETURN $x AS n" (H.singleton "x" (PsInteger 42))
        liftIO $ r2 `shouldBe` Right (V.singleton 42)

        r3 <- queryWith (field "name" Database.Bolty.text) "RETURN 'hello' AS name" mempty
        liftIO $ r3 `shouldBe` Right (V.singleton "hello")

        rBad <- queryWith (field "n" Database.Bolty.text) "RETURN 1 AS n" mempty
        liftIO $ case rBad of
          Left (TypeMismatch _ _) -> pure ()
          other -> expectationFailure $ "Expected TypeMismatch, got: " <> show other

        rApp <- queryWith ((,) <$> field "name" Database.Bolty.text <*> field "age" int64)
          "RETURN 'Alice' AS name, 30 AS age" mempty
        liftIO $ rApp `shouldBe` Right (V.singleton ("Alice" :: T.Text, 30 :: Int64))

        rFrom <- query @PersonResult "RETURN 'Alice' AS name, 30 AS age" mempty
        liftIO $ rFrom `shouldBe` Right (V.singleton (PersonResult "Alice" 30))

        rsOnly <- queryResult "RETURN 'Alice' AS name, 30 AS age" mempty
        liftIO $ decodeResultSet (field "name" Database.Bolty.text) rsOnly `shouldBe` Right (V.singleton "Alice")

        (eMetaRows, qMeta) <- queryMeta @PersonResult "RETURN 'Alice' AS name, 30 AS age" mempty
        liftIO $ eMetaRows `shouldBe` Right (V.singleton (PersonResult "Alice" 30))
        liftIO $ (qMeta.t_last >= 0) `shouldBe` True

        (rs, meta) <- queryResultMeta "RETURN 'Alice' AS name, 30 AS age" mempty
        liftIO $ decodeResultSet (field "name" Database.Bolty.text) rs `shouldBe` Right (V.singleton "Alice")
        liftIO $ decodeResultSet (field "age" int64) rs `shouldBe` Right (V.singleton 30)
        liftIO $ (meta.t_last >= 0) `shouldBe` True

    it "queryOne, queryOneWith, queryMaybe, and queryMaybeWith work against live Neo4j" $ do
      liftIO $ wp $ \conn -> runBolt conn $ do
        rOne <- queryOne @PersonResult "RETURN 'Alice' AS name, 30 AS age" mempty
        liftIO $ rOne `shouldBe` Right (PersonResult "Alice" 30)

        rOneEmpty <- queryOneWith (field "n" int64) "UNWIND [] AS n RETURN n" mempty
        liftIO $ rOneEmpty `shouldBe` Left EmptyResultSet

        rMaybeSome <- queryMaybeWith (field "n" int64) "RETURN 7 AS n" mempty
        liftIO $ rMaybeSome `shouldBe` Right (Just 7)

        rMaybeNone <- queryMaybe @PersonResult "UNWIND [] AS x RETURN 'a' AS name, 1 AS age" mempty
        liftIO $ rMaybeNone `shouldBe` Right Nothing

        rMissingZero <- queryWith (field "missing_col" int64) "UNWIND [] AS x RETURN 1 AS n" mempty
        liftIO $ rMissingZero `shouldBe` Left (MissingField "missing_col")


poolConfigTestSuite :: TopSpec
poolConfigTestSuite = do
  let getConf = mkGetConfig neo4j5Config

  describe "Pool configuration & Bolty/Mtl live stacks" $ do
    it "pool works with maxConnections 1..3, acquire/release/error-release, and poolCounters" $ do
      cfg <- liftIO getConf
      liftIO $ bracket (createPool cfg (defaultPoolConfig { maxConnections = 1 })) destroyPool $ \pool -> do
        r1 <- withConnection pool $ \p -> queryIO p "RETURN 1 AS n"
        r2 <- withConnection pool $ \p -> queryIO p "RETURN 2 AS n"
        (asInt (V.head $ V.head r1), asInt (V.head $ V.head r2)) `shouldBe` (Just 1, Just 2)
        withTransaction' pool $ \conn -> void $ queryIO conn "RETURN 1"

      liftIO $ bracket (createPool cfg (defaultPoolConfig { maxConnections = 3 })) destroyPool $ \pool -> do
        pc0 <- poolCounters pool
        pcTotalAcqs pc0 `shouldBe` 0
        (r1, r2) <- bracket (acquireConnection pool) releaseConnection $ \coc1 ->
          bracket (acquireConnection pool) releaseConnectionOnError $ \coc2 -> do
            r1' <- queryIO (cocConnection coc1) "RETURN 1 AS n"
            r2' <- queryIO (cocConnection coc2) "RETURN 2 AS n"
            pure (r1', r2')
        (asInt (V.head $ V.head r1), asInt (V.head $ V.head r2)) `shouldBe` (Just 1, Just 2)
        r3 <- withConnection pool $ \p -> queryIO p "RETURN 99 AS n"
        asInt (V.head $ V.head r3) `shouldBe` Just 99
        pcEnd <- poolCounters pool
        pcTotalAcqs pcEnd `shouldBe` 3
        pcActive pcEnd `shouldBe` 0

    it "createPool succeeds against unreachable port and fires PoolConnectFailed once per failed connect" $ do
      eventsRef <- liftIO $ newIORef ([] :: [SomeException])
      let logger (PoolConnectFailed e) = modifyIORef' eventsRef (e :)
          logger _                     = pure ()
      (afterProbe, res, afterCheckout) <- liftIO $ withClosedPort $ \closedPort -> do
        cfg <- mkGetConfig (pure def { host = "127.0.0.1", port = closedPort, scheme = None, use_tls = False })
        bracket (createPool cfg defaultPoolConfig { poolEventLogger = Just logger }) destroyPool $ \pool -> do
          afterProbe' <- readIORef eventsRef
          res' <- try @SomeException $ withConnection pool $ \p -> queryIO p "RETURN 1"
          afterCheckout' <- readIORef eventsRef
          pure (afterProbe', res', afterCheckout')
      length afterProbe `shouldBe` 1
      case res of
        Right _ -> expectationFailure "Expected withConnection against closed port to fail"
        Left _  -> pure ()
      length afterCheckout `shouldBe` 2
      all (isJust . fromException @IOException) afterCheckout `shouldBe` True

    it "maxLifetime triggers PoolLifetimeRecycle on aged connection" $ do
      recyclesRef <- liftIO $ newIORef (0 :: Int)
      let logger PoolLifetimeRecycle = modifyIORef' recyclesRef (+ 1)
          logger _                   = pure ()
      cfg <- liftIO getConf
      let pc = defaultPoolConfig { maxLifetime = 0.15, poolEventLogger = Just logger }
      liftIO $ bracket (createPool cfg pc) destroyPool $ \pool -> do
        _ <- withConnection pool $ \p -> queryIO p "RETURN 1"
        threadDelay 220_000
        void $ withConnection pool $ \p -> queryIO p "RETURN 2"
      recycles <- liftIO $ readIORef recyclesRef
      (recycles >= 1) `shouldBe` True

    it "Bolty static effect + State + withBoltReadTransaction and Database.Bolty.Mtl work live" $ do
      cfg <- liftIO getConf
      ((rowEff, stVal), rowMtl) <- liftIO $ bracket (createPool cfg defaultPoolConfig) destroyPool $ \pool -> do
        rEff <- withConnection pool $ \conn ->
          runEff $ EState.runState (10 :: Int) $ runBolty conn $ withBoltReadTransaction $ do
            EState.modify @Int (+ 5)
            queryOneWith (field "n" int64) "RETURN 42 AS n" mempty
        rMtl <- withConnection pool $ \conn ->
          Mtl.runBoltMtl conn $ Mtl.withReadTransactionMtl $
            Mtl.queryOneWith (field "n" int64) "RETURN 99 AS n" mempty
        pure (rEff, rMtl)
      rowEff `shouldBe` Right 42
      stVal `shouldBe` 15
      rowMtl `shouldBe` Right 99
