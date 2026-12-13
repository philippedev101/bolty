{-# OPTIONS_GHC -Wno-orphans #-}
module Test.Bolty.AesonSpec
  ( aesonSpec
  ) where

import           Test.Sandwich

import           Control.Monad.IO.Class      (liftIO)
import qualified Data.Aeson                  as Aeson
import           Data.Aeson                  (fromJSON, toJSON)
import qualified Data.Aeson.KeyMap           as KM
import qualified Data.Aeson.Types            as Aeson (Result(..), parseEither)
import qualified Data.ByteString             as BS
import qualified Data.HashMap.Lazy           as H
import           Data.Int                    (Int64)
import qualified Data.Text                   as T
import qualified Data.Text.Encoding          as TE
import qualified Data.Vector                 as V
import           Test.QuickCheck             (Arbitrary(..), Gen, chooseInt, elements, isSuccess,
                                              maxSuccess, oneof, quickCheckWithResult, stdArgs)
import qualified Test.QuickCheck             as QC

import           Data.PackStream.Integer     (toPSInteger)
import           Data.PackStream.Ps          (PackStream(..), Ps(..))
import           Database.Bolty hiding       (Error)
import           Database.Bolty.Value.Type   (Date(..), DateTime(..), DateTimeZoneId(..),
                                              Duration(..), LocalDateTime(..), LocalTime(..),
                                              Node(..), Path(..), Point2D(..), Point3D(..),
                                              Relationship(..), Time(..), UnboundRelationship(..))


-- ---------------------------------------------------------------------------
-- QuickCheck generators
-- ---------------------------------------------------------------------------

arbitraryPs :: Gen Ps
arbitraryPs = oneof
  [ pure PsNull
  , PsBoolean <$> arbitrary
  , PsInteger . toPSInteger <$> (arbitrary :: Gen Int64)
  , PsFloat <$> arbitraryFractionalDouble
  , PsString . T.pack <$> arbitrary
  , PsBytes . BS.pack <$> arbitrary
  , PsList . V.fromList <$> listOfSmall arbitraryPs
  , PsDictionary . H.fromList <$> listOfSmall ((,) <$> (T.pack <$> arbitrary) <*> arbitraryPs)
  ]

arbitraryFiniteDouble :: Gen Double
arbitraryFiniteDouble = do
  d <- arbitrary
  pure $ if isNaN d || isInfinite d then 0.0 else d

listOfSmall :: Gen a -> Gen [a]
listOfSmall g = do
  n <- chooseInt (0, 3)
  sequence (replicate n g)

arbitraryProperties :: Gen (H.HashMap T.Text Ps)
arbitraryProperties = H.fromList <$> listOfSmall ((,) <$> (T.pack <$> arbitrary) <*> arbitraryPs)

arbitraryFractionalDouble :: Gen Double
arbitraryFractionalDouble = do
  d <- arbitrary
  let d' = if isNaN d || isInfinite d then 1.5 else d
  pure $ if d' == fromIntegral (round d' :: Int64) then d' + 0.5 else d'

arbitrarySafeKey :: Gen T.Text
arbitrarySafeKey = T.pack <$> elements
  ["a", "b", "name", "value", "foo", "bar", "x", "count", "data", "key"]

instance Arbitrary Node where
  arbitrary = Node <$> arbitrary <*> (V.fromList <$> listOfSmall (T.pack <$> arbitrary))
                   <*> arbitraryProperties <*> (T.pack <$> arbitrary)

instance Arbitrary Relationship where
  arbitrary = Relationship <$> arbitrary <*> arbitrary <*> arbitrary
    <*> (T.pack <$> arbitrary) <*> arbitraryProperties <*> (T.pack <$> arbitrary)
    <*> (T.pack <$> arbitrary) <*> (T.pack <$> arbitrary)

instance Arbitrary UnboundRelationship where
  arbitrary = UnboundRelationship <$> arbitrary <*> (T.pack <$> arbitrary)
    <*> arbitraryProperties <*> (T.pack <$> arbitrary)

instance Arbitrary Path where
  arbitrary = Path <$> (V.fromList <$> listOfSmall arbitrary)
                   <*> (V.fromList <$> listOfSmall arbitrary)
                   <*> (V.fromList <$> listOfSmall arbitrary)

instance Arbitrary Date where
  arbitrary = Date <$> arbitrary

instance Arbitrary Time where
  arbitrary = Time <$> arbitrary <*> arbitrary

instance Arbitrary LocalTime where
  arbitrary = LocalTime <$> arbitrary

instance Arbitrary DateTime where
  arbitrary = DateTime <$> arbitrary <*> arbitrary <*> arbitrary

instance Arbitrary DateTimeZoneId where
  arbitrary = DateTimeZoneId <$> arbitrary <*> arbitrary <*> (T.pack <$> arbitrary)

instance Arbitrary LocalDateTime where
  arbitrary = LocalDateTime <$> arbitrary <*> arbitrary

instance Arbitrary Duration where
  arbitrary = Duration <$> arbitrary <*> arbitrary <*> arbitrary <*> arbitrary

instance Arbitrary Point2D where
  arbitrary = Point2D <$> arbitrary <*> arbitraryFiniteDouble <*> arbitraryFiniteDouble

instance Arbitrary Point3D where
  arbitrary = Point3D <$> arbitrary <*> arbitraryFiniteDouble <*> arbitraryFiniteDouble <*> arbitraryFiniteDouble

instance Arbitrary Bolt where
  arbitrary = oneof
    [ pure BoltNull
    , BoltBoolean <$> arbitrary
    , BoltInteger . toPSInteger <$> (arbitrary :: Gen Int64)
    , BoltFloat <$> arbitraryFractionalDouble
    , BoltBytes . BS.pack <$> arbitrary
    , BoltString . T.pack <$> arbitrary
    , BoltList . V.fromList <$> listOfSmall arbitrary
    , BoltDictionary . H.fromList <$> listOfSmall ((,) <$> arbitrarySafeKey <*> arbitrary)
    , BoltNode <$> arbitrary
    , BoltRelationship <$> arbitrary
    , BoltUnboundRelationship <$> arbitrary
    , BoltPath <$> arbitrary
    , BoltDate <$> arbitrary
    , BoltTime <$> arbitrary
    , BoltLocalTime <$> arbitrary
    , BoltDateTime <$> arbitrary
    , BoltDateTimeZoneId <$> arbitrary
    , BoltLocalDateTime <$> arbitrary
    , BoltDuration <$> arbitrary
    , BoltPoint2D <$> arbitrary
    , BoltPoint3D <$> arbitrary
    ]

assertQC :: QC.Result -> IO ()
assertQC r
  | isSuccess r = pure ()
  | otherwise   = expectationFailure $ "QuickCheck: " <> show r


-- ---------------------------------------------------------------------------
-- Spec
-- ---------------------------------------------------------------------------

aesonSpec :: TopSpec
aesonSpec = describe "Aeson JSON interop (ToJSON / FromJSON / parsePs / propsToAeson)" $ do
  it "ToJSON and FromJSON handle primitives, NaN/Inf, base64 bytes, and complex wrappers" $ do
    toJSON BoltNull                `shouldBe` Aeson.Null
    toJSON (BoltBoolean True)      `shouldBe` Aeson.Bool True
    toJSON (BoltInteger 42)        `shouldBe` Aeson.Number 42
    toJSON (BoltFloat 3.14)        `shouldBe` Aeson.Number 3.14
    toJSON (BoltFloat (0 / 0))     `shouldBe` Aeson.Null
    toJSON (BoltFloat (1 / 0))     `shouldBe` Aeson.Null
    toJSON (BoltString "hello")    `shouldBe` Aeson.String "hello"
    toJSON (BoltBytes "Hello")     `shouldBe` Aeson.object ["bytes" Aeson..= ("SGVsbG8=" :: T.Text)]
    fromJSON (Aeson.object ["bytes" Aeson..= ("SGVsbG8=" :: T.Text)]) `shouldBe` Aeson.Success (BoltBytes "Hello")
    fromJSON (Aeson.object ["node" Aeson..= (42 :: Int)]) `shouldBe`
      Aeson.Success (BoltDictionary (H.singleton "node" (BoltInteger 42)))
    fromJSON (Aeson.object ["bytes" Aeson..= (42 :: Int)]) `shouldBe`
      Aeson.Success (BoltDictionary (H.singleton "bytes" (BoltInteger 42)))
    fromJSON (Aeson.object []) `shouldBe` Aeson.Success (BoltDictionary H.empty)

  it "aesonValue decoder decodes primitives and graph values" $ do
    runDecode aesonValue BoltNull             `shouldBe` Right Aeson.Null
    runDecode aesonValue (BoltInteger 42)     `shouldBe` Right (Aeson.Number 42)
    runDecode aesonValue (BoltString "hi")    `shouldBe` Right (Aeson.String "hi")
    let n = Node 1 V.empty H.empty ""
    case runDecode aesonValue (BoltNode n) of
      Right _ -> pure ()
      Left e  -> expectationFailure (show e)

  it "QuickCheck: fromJSON . toJSON === id for Bolt, Node, Relationship, and Path" $ do
    rBolt <- liftIO $ quickCheckWithResult stdArgs { maxSuccess = 1000 } $ \(bolt :: Bolt) ->
      fromJSON (toJSON bolt) == Aeson.Success bolt
    liftIO $ assertQC rBolt
    rNode <- liftIO $ quickCheckWithResult stdArgs { maxSuccess = 300 } $ \(n :: Node) ->
      fromJSON (toJSON n) == Aeson.Success n
    liftIO $ assertQC rNode
    rRel <- liftIO $ quickCheckWithResult stdArgs { maxSuccess = 300 } $ \(r :: Relationship) ->
      fromJSON (toJSON r) == Aeson.Success r
    liftIO $ assertQC rRel
    rPath <- liftIO $ quickCheckWithResult stdArgs { maxSuccess = 300 } $ \(p :: Path) ->
      fromJSON (toJSON p) == Aeson.Success p
    liftIO $ assertQC rPath

  it "parsePs / psToAeson and propsToAeson / propsFromAeson round-trip scalars, bytes, and temporal/spatial structures" $ do
    -- Direct psToAeson / parsePs round-trip across scalars and lists
    let scalars = PsList $ V.fromList
          [ PsNull
          , PsBoolean True
          , PsBoolean False
          , PsInteger (toPSInteger (42 :: Int64))
          , PsInteger (toPSInteger (-7 :: Int64))
          , PsFloat 1.5
          , PsString "hello"
          , PsBytes "raw-bytes"
          ]
    Aeson.parseEither parsePs (psToAeson scalars) `shouldBe` Right scalars

    let d  = Date 19737
        dt = DateTime 1705321800 123456789 3600
        dz = DateTimeZoneId 1705321800 500000000 "Europe/Paris"
        lt = LocalTime 45000000000000
        ld = LocalDateTime 1705321800 1000
        tm = Time 45000000000000 3600
        du = Duration 1 2 3 4
        p2 = Point2D 4326 4.9 52.3
        p3 = Point3D 4979 4.9 52.3 10.0
        props = H.fromList
          [ ("null", PsNull)
          , ("bool", PsBoolean True)
          , ("int",  PsInteger (toPSInteger (-7 :: Int64)))
          , ("flt",  PsFloat 1.5)
          , ("str",  PsString "hi")
          , ("d",    toPs d)
          , ("dt",  toPs dt)
          , ("dz",  toPs dz)
          , ("lt",  toPs lt)
          , ("ld",  toPs ld)
          , ("tm",  toPs tm)
          , ("du",  toPs du)
          , ("p2",  toPs p2)
          , ("p3",  toPs p3)
          , ("b",   PsBytes "hello")
          , ("arr", PsList (V.fromList [toPs d, toPs p2]))
          ]
        nodeVal = Node 1 (V.singleton "Event") props "4:abc:1"
    fromJSON (toJSON nodeVal) `shouldBe` Aeson.Success nodeVal
    -- propsToAeson / propsFromAeson round-trip
    let obj = propsToAeson props
    Aeson.parseEither propsFromAeson obj `shouldBe` Right props
    -- Plain dictionary with non-structure under "date" falls back to PsDictionary
    let plainObj = Aeson.Object (KM.fromList [("date", Aeson.String "2024-01-15")])
    Aeson.parseEither parsePs plainObj `shouldBe` Right (PsDictionary (H.singleton "date" (PsString "2024-01-15")))
    -- Invalid base64 or extra keys fall back to PsDictionary
    case Aeson.parseEither parsePs (Aeson.Object (KM.fromList [("bytes", Aeson.String "not base 64!!!")])) of
      Right (PsDictionary _) -> pure ()
      other -> expectationFailure $ "Expected PsDictionary fallback, got: " <> show other
    case Aeson.parseEither parsePs (Aeson.Object (KM.fromList [("bytes", Aeson.String "aGVsbG8="), ("extra", Aeson.String "noise")])) of
      Right (PsDictionary m) -> H.size m `shouldBe` 2
      other -> expectationFailure $ "Expected 2-key PsDictionary, got: " <> show other

  it "parsePs and FromJSON Bolt preserve extra keys on single-key typed-looking objects" $ do
    let dateWithExtra = Aeson.object
          [ "date" Aeson..= Aeson.object ["days" Aeson..= (30 :: Int), "label" Aeson..= ("Net 30" :: T.Text)] ]
        pointWithExtra = Aeson.object
          [ "point2d" Aeson..= Aeson.object
              [ "srid" Aeson..= (4326 :: Int), "x" Aeson..= (1.0 :: Double), "y" Aeson..= (2.0 :: Double), "name" Aeson..= ("HQ" :: T.Text) ]
          ]
        pathWithExtra = Aeson.object
          [ "path" Aeson..= Aeson.object
              [ "nodes" Aeson..= [Aeson.object
                  [ "id" Aeson..= (1 :: Int), "labels" Aeson..= ([] :: [T.Text])
                  , "properties" Aeson..= Aeson.object [], "element_id" Aeson..= ("e1" :: T.Text), "extra" Aeson..= (1 :: Int) ]]
              , "relationships" Aeson..= ([] :: [Aeson.Value])
              , "indices" Aeson..= ([] :: [Int])
              ]
          ]
    case Aeson.parseEither parsePs dateWithExtra of
      Right (PsDictionary outer) -> case H.lookup "date" outer of
        Just (PsDictionary inner) -> H.lookup "label" inner `shouldBe` Just (PsString "Net 30")
        other -> expectationFailure (show other)
      other -> expectationFailure (show other)
    case fromJSON @Bolt dateWithExtra of
      Aeson.Success (BoltDictionary outer) -> case H.lookup "date" outer of
        Just (BoltDictionary inner) -> H.lookup "label" inner `shouldBe` Just (BoltString "Net 30")
        other -> expectationFailure (show other)
      other -> expectationFailure (show other)
    case Aeson.parseEither parsePs pointWithExtra of
      Right (PsDictionary outer) -> case H.lookup "point2d" outer of
        Just (PsDictionary inner) -> H.lookup "name" inner `shouldBe` Just (PsString "HQ")
        other -> expectationFailure (show other)
      other -> expectationFailure (show other)
    case fromJSON @Bolt pathWithExtra of
      Aeson.Success (BoltDictionary outer) -> H.member "path" outer `shouldBe` True
      other -> expectationFailure (show other)

  it "parsePs handles 2^63 boundary, huge exponents in O(1), and deeply nested malformed JSON in linear time" $ do
    let decodeJson s = case Aeson.eitherDecodeStrict (TE.encodeUtf8 s) of
          Left err -> error err
          Right v  -> v
    case Aeson.parseEither parsePs (decodeJson "9223372036854775808") of
      Right (PsFloat d) -> (d > 0) `shouldBe` True
      other -> expectationFailure $ "Expected positive PsFloat for 2^63, got: " <> show other
    case Aeson.parseEither parsePs (decodeJson "1e100000000") of
      Right (PsFloat d) -> isInfinite d `shouldBe` True
      other -> expectationFailure $ "Expected PsFloat Infinity, got: " <> show other
    case fromJSON @Bolt (decodeJson "1e100000000") of
      Aeson.Success (BoltFloat d) -> isInfinite d `shouldBe` True
      other -> expectationFailure $ "Expected BoltFloat Infinity, got: " <> show other

    let mkNested :: Int -> Aeson.Value
        mkNested 0 = Aeson.Null
        mkNested n = Aeson.object
          [ "node" Aeson..= Aeson.object
              [ "id" Aeson..= (1 :: Int), "labels" Aeson..= ([] :: [T.Text])
              , "properties" Aeson..= Aeson.object ["p" Aeson..= mkNested (n - 1)]
              , "element_id" Aeson..= (0 :: Int)
              ]
          ]
        deepVal = mkNested 35
    case Aeson.parseEither parsePs deepVal of
      Right (PsDictionary _) -> pure ()
      other -> expectationFailure (show other)
    case fromJSON @Bolt deepVal of
      Aeson.Success (BoltDictionary _) -> pure ()
      other -> expectationFailure (show other)
