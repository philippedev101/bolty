{-# OPTIONS_GHC -Wno-orphans #-}
module Test.Bolty.AesonSpec
  ( aesonSpec
  ) where

import           Test.Sandwich

import           Control.Monad.IO.Class    (liftIO)
import           Data.Aeson                (fromJSON, toJSON)
import qualified Data.Aeson                as Aeson
import qualified Data.Aeson.KeyMap         as KM
import qualified Data.Aeson.Types          as Aeson (Result(..), parseEither)
import qualified Data.ByteString           as BS
import qualified Data.HashMap.Strict       as HM
import           Data.Int                  (Int64)
import           Data.PackStream           (PackStream(..), Ps(..), structure1)
import qualified Data.Text                 as T
import qualified Data.Text.Encoding        as TE
import qualified Data.Vector               as V
import           Test.QuickCheck           (Arbitrary(..), Gen, chooseInt, elements, isSuccess,
                                            maxSuccess, oneof, quickCheckWithResult, stdArgs)
import qualified Test.QuickCheck           as QC

import           Database.Bolty hiding     (Error)
import           Database.Bolty.Value.Type (Date(..), DateTime(..), DateTimeZoneId(..),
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
  , PsInteger <$> (arbitrary :: Gen Int64)
  , PsFloat <$> arbitraryFractionalDouble
  , PsString . T.pack <$> arbitrary
  , PsBytes . BS.pack <$> arbitrary
  , PsList . V.fromList <$> listOfSmall arbitraryPs
  , PsDictionary . HM.fromList <$> listOfSmall ((,) <$> (T.pack <$> arbitrary) <*> arbitraryPs)
  ]

arbitraryFiniteDouble :: Gen Double
arbitraryFiniteDouble = do
  d <- arbitrary
  pure $ if isNaN d || isInfinite d then 0.0 else d

listOfSmall :: Gen a -> Gen [a]
listOfSmall g = do
  n <- chooseInt (0, 3)
  sequence (replicate n g)

arbitraryProperties :: Gen (HM.HashMap T.Text Ps)
arbitraryProperties = HM.fromList <$> listOfSmall ((,) <$> (T.pack <$> arbitrary) <*> arbitraryPs)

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
    , BoltInteger <$> (arbitrary :: Gen Int64)
    , BoltFloat <$> arbitraryFractionalDouble
    , BoltBytes . BS.pack <$> arbitrary
    , BoltString . T.pack <$> arbitrary
    , BoltList . V.fromList <$> listOfSmall arbitrary
    , BoltDictionary . HM.fromList <$> listOfSmall ((,) <$> arbitrarySafeKey <*> arbitrary)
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
    , do
        tag <- elements [0xF0, 0xFE, 0xFF]
        fs  <- V.fromList <$> listOfSmall (oneof [pure BoltNull, BoltInteger <$> arbitrary, BoltString . T.pack <$> arbitrary])
        pure $ either (error . show) Prelude.id (mkBoltStructure tag fs)
    ]

assertQC :: QC.Result -> IO ()
assertQC r
  | isSuccess r = pure ()
  | otherwise   = expectationFailure $ "QuickCheck: " <> show r


-- ---------------------------------------------------------------------------
-- Spec
-- ---------------------------------------------------------------------------

aesonSpec :: TopSpec
aesonSpec = describe "Aeson JSON interop (Database.Bolty.Aeson, ToJSON/FromJSON)" $ do
  it "ToJSON and FromJSON handle primitives, NaN/Inf, base64 bytes, BoltStructure, and complex wrappers" $ do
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
      Aeson.Success (BoltDictionary (HM.singleton "node" (BoltInteger 42)))
    fromJSON (Aeson.object ["bytes" Aeson..= (42 :: Int)]) `shouldBe`
      Aeson.Success (BoltDictionary (HM.singleton "bytes" (BoltInteger 42)))
    fromJSON (Aeson.object []) `shouldBe` Aeson.Success (BoltDictionary HM.empty)

    -- BoltStructure round-trips via {"structure": {"tag": ..., "fields": [...]}}; >15 fields falls back to BoltDictionary
    let unk = either (error . show) Prelude.id (mkBoltStructure 0xFE (V.fromList [BoltInteger 1, BoltString "ok"]))
    fromJSON (toJSON unk) `shouldBe` Aeson.Success unk
    let tooMany = Aeson.object
          [ "structure" Aeson..= Aeson.object
              [ "tag" Aeson..= (0xFE :: Int)
              , "fields" Aeson..= replicate 16 (Aeson.Number 1)
              ]
          ]
    case fromJSON @Bolt tooMany of
      Aeson.Success (BoltDictionary m) -> HM.member "structure" m `shouldBe` True
      other -> expectationFailure (show other)

  it "aesonValue decoder decodes primitives and graph values" $ do
    runDecode aesonValue BoltNull          `shouldBe` Right Aeson.Null
    runDecode aesonValue (BoltInteger 42)  `shouldBe` Right (Aeson.Number 42)
    runDecode aesonValue (BoltString "hi") `shouldBe` Right (Aeson.String "hi")
    let n = Node 1 V.empty HM.empty ""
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

  it "parsePs / psToAeson and propsToAeson / propsFromAeson round-trip scalars, bytes, temporal/spatial, and unknown structures" $ do
    let scalars = PsList $ V.fromList
          [ PsNull
          , PsBoolean True
          , PsBoolean False
          , PsInteger 42
          , PsInteger (-7)
          , PsFloat 1.5
          , PsString "hello"
          , PsBytes "raw-bytes"
          ]
    Aeson.parseEither parsePs (psToAeson scalars) `shouldBe` Right scalars

    let d   = Date 19737
        dt  = DateTime 1705321800 123456789 3600
        dz  = DateTimeZoneId 1705321800 500000000 "Europe/Paris"
        lt  = LocalTime 45000000000000
        ld  = LocalDateTime 1705321800 1000
        tm  = Time 45000000000000 3600
        du  = Duration 1 2 3 4
        p2  = Point2D 4326 4.9 52.3
        p3  = Point3D 4979 4.9 52.3 10.0
        unk = structure1 0xFE (PsString "custom")
        props = HM.fromList
          [ ("null", PsNull)
          , ("bool", PsBoolean True)
          , ("int",  PsInteger (-7))
          , ("flt",  PsFloat 1.5)
          , ("str",  PsString "hi")
          , ("d",    toPs d)
          , ("dt",   toPs dt)
          , ("dz",   toPs dz)
          , ("lt",   toPs lt)
          , ("ld",   toPs ld)
          , ("tm",   toPs tm)
          , ("du",   toPs du)
          , ("p2",   toPs p2)
          , ("p3",   toPs p3)
          , ("b",    PsBytes "hello")
          , ("unk",  unk)
          , ("arr",  PsList (V.fromList [toPs d, toPs p2]))
          ]
        nodeVal = Node 1 (V.singleton "Event") props "4:abc:1"
    fromJSON (toJSON nodeVal) `shouldBe` Aeson.Success nodeVal
    let obj = propsToAeson props
    Aeson.parseEither propsFromAeson obj `shouldBe` Right props

    let plainObj = Aeson.Object (KM.fromList [("date", Aeson.String "2024-01-15")])
    Aeson.parseEither parsePs plainObj `shouldBe` Right (PsDictionary (HM.singleton "date" (PsString "2024-01-15")))
    case Aeson.parseEither parsePs (Aeson.Object (KM.fromList [("bytes", Aeson.String "not base 64!!!")])) of
      Right (PsDictionary _) -> pure ()
      other -> expectationFailure $ "Expected PsDictionary fallback, got: " <> show other
    case Aeson.parseEither parsePs (Aeson.Object (KM.fromList [("bytes", Aeson.String "aGVsbG8="), ("extra", Aeson.String "noise")])) of
      Right (PsDictionary m) -> HM.size m `shouldBe` 2
      other -> expectationFailure $ "Expected 2-key PsDictionary, got: " <> show other

  it "aesonToPsPlain / parsePsPlain / propsFromAesonPlain never interpret single-key magic objects" $ do
    let bytesLike = Aeson.object ["bytes" Aeson..= ("SGVsbG8=" :: T.Text)]
        dateLike  = Aeson.object ["date" Aeson..= Aeson.object ["days" Aeson..= (19737 :: Int)]]
        structLike = Aeson.object ["structure" Aeson..= Aeson.object ["tag" Aeson..= (0xFE :: Int), "fields" Aeson..= ([] :: [Int])]]
    aesonToPsPlain bytesLike `shouldBe` PsDictionary (HM.singleton "bytes" (PsString "SGVsbG8="))
    aesonToPsPlain dateLike `shouldBe`
      PsDictionary (HM.singleton "date" (PsDictionary (HM.singleton "days" (PsInteger 19737))))
    aesonToPsPlain structLike `shouldBe`
      PsDictionary (HM.singleton "structure" (PsDictionary (HM.fromList [("tag", PsInteger 0xFE), ("fields", PsList V.empty)])))
    Aeson.parseEither parsePsPlain bytesLike `shouldBe` Right (aesonToPsPlain bytesLike)
    Aeson.parseEither propsFromAesonPlain (Aeson.object ["payload" Aeson..= bytesLike]) `shouldBe`
      Right (HM.singleton "payload" (PsDictionary (HM.singleton "bytes" (PsString "SGVsbG8="))))
    -- Non-object rejected by propsFromAesonPlain
    case Aeson.parseEither propsFromAesonPlain (Aeson.String "not-an-object") of
      Left _  -> pure ()
      Right _ -> expectationFailure "Expected Left for non-object"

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
      Right (PsDictionary outer) -> case HM.lookup "date" outer of
        Just (PsDictionary inner) -> HM.lookup "label" inner `shouldBe` Just (PsString "Net 30")
        other -> expectationFailure (show other)
      other -> expectationFailure (show other)
    case fromJSON @Bolt dateWithExtra of
      Aeson.Success (BoltDictionary outer) -> case HM.lookup "date" outer of
        Just (BoltDictionary inner) -> HM.lookup "label" inner `shouldBe` Just (BoltString "Net 30")
        other -> expectationFailure (show other)
      other -> expectationFailure (show other)
    case Aeson.parseEither parsePs pointWithExtra of
      Right (PsDictionary outer) -> case HM.lookup "point2d" outer of
        Just (PsDictionary inner) -> HM.lookup "name" inner `shouldBe` Just (PsString "HQ")
        other -> expectationFailure (show other)
      other -> expectationFailure (show other)
    case fromJSON @Bolt pathWithExtra of
      Aeson.Success (BoltDictionary outer) -> HM.member "path" outer `shouldBe` True
      other -> expectationFailure (show other)

  it "ToJSON PlanNode and ProfileNode emit expected structured JSON" $ do
    let plan = PlanNode "ProduceResults" (HM.singleton "runtime" (PsString "SLOTTED")) (V.singleton "n") 12.5 V.empty
        prof = ProfileNode "ProduceResults" (HM.singleton "k" (PsInteger 7)) (V.singleton "n") 12.5 42 10 5 2 1234 V.empty
    case toJSON plan of
      Aeson.Object o -> do
        KM.lookup "operator" o       `shouldBe` Just (Aeson.String "ProduceResults")
        KM.lookup "estimated_rows" o `shouldBe` Just (Aeson.Number 12.5)
        KM.lookup "identifiers" o    `shouldBe` Just (Aeson.Array (V.singleton (Aeson.String "n")))
        KM.lookup "arguments" o      `shouldBe` Just (Aeson.object ["runtime" Aeson..= ("SLOTTED" :: T.Text)])
        KM.lookup "children" o       `shouldBe` Just (Aeson.Array V.empty)
      other -> expectationFailure (show other)
    case toJSON prof of
      Aeson.Object o -> do
        KM.lookup "operator" o          `shouldBe` Just (Aeson.String "ProduceResults")
        KM.lookup "estimated_rows" o    `shouldBe` Just (Aeson.Number 12.5)
        KM.lookup "db_hits" o           `shouldBe` Just (Aeson.Number 42)
        KM.lookup "rows" o              `shouldBe` Just (Aeson.Number 10)
        KM.lookup "page_cache_hits" o   `shouldBe` Just (Aeson.Number 5)
        KM.lookup "page_cache_misses" o `shouldBe` Just (Aeson.Number 2)
        KM.lookup "time_us" o           `shouldBe` Just (Aeson.Number 1234)
        KM.lookup "arguments" o         `shouldBe` Just (Aeson.object ["k" Aeson..= (7 :: Int)])
      other -> expectationFailure (show other)
    -- toEncoding matches toJSON for PlanNode and ProfileNode
    Aeson.decode (Aeson.encode plan) `shouldBe` Just (toJSON plan)
    Aeson.decode (Aeson.encode prof) `shouldBe` Just (toJSON prof)

  it "parsePs and aesonToPsPlain handle 2^63 boundary, huge exponents in O(1), and deeply nested malformed JSON in linear time" $ do
    let decodeJson s = case Aeson.eitherDecodeStrict (TE.encodeUtf8 s) of
          Left err -> error err
          Right v  -> v
    case Aeson.parseEither parsePs (decodeJson "9223372036854775808") of
      Right (PsFloat d) -> (d > 0) `shouldBe` True
      other -> expectationFailure $ "Expected positive PsFloat for 2^63, got: " <> show other
    case aesonToPsPlain (decodeJson "1e100000000") of
      PsFloat d -> isInfinite d `shouldBe` True
      other -> expectationFailure $ "Expected PsFloat Infinity, got: " <> show other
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

    -- Deeply nested >15-field "structure" objects must not backtrack exponentially
    let mkBadStruct :: Int -> Aeson.Value
        mkBadStruct 0 = Aeson.Null
        mkBadStruct n = Aeson.object
          [ "structure" Aeson..= Aeson.object
              [ "tag" Aeson..= (0xFE :: Int)
              , "fields" Aeson..= (mkBadStruct (n - 1) : replicate 15 (Aeson.Number 1))
              ]
          ]
        deepBadStruct = mkBadStruct 25
    case fromJSON @Bolt deepBadStruct of
      Aeson.Success (BoltDictionary _) -> pure ()
      other -> expectationFailure (show other)
