module Test.Bolty.DecodeSpec
  ( decodeSpec
  ) where

import           Test.Sandwich

import qualified Data.ByteString               as BS
import qualified Data.HashMap.Lazy             as H
import           Data.Int                      (Int64)
import           Data.Maybe                    (fromMaybe)
import qualified Data.Text                     as T
import qualified Data.UUID.Types               as UUID
import qualified Data.Vector                   as V

import           Data.PackStream.Ps            (PackStream(..), Ps(..))
import qualified Data.PackStream.Result        as R
import           Database.Bolty hiding         (Error)
import           Database.Bolty.Decode         (DecodeError(..), boltToPs, decodeRow, decodeRows,
                                                nodeLabels, nodeProperties, nodeProperty,
                                                nodePropertyOptional, psToBolt)
import           Database.Bolty.Record         (lookupField)
import qualified Database.Bolty.ResultSet      as RS
import           Database.Bolty.Value.Helpers  (sigLocalDateTime, sigNode, sigRel, sigURel)
import           Database.Bolty.Value.Type     (Date(..), DateTime(..), DateTimeZoneId(..),
                                                Duration(..), LocalDateTime(..), LocalTime(..),
                                                Node(..), Path(..), Point2D(..), Point3D(..),
                                                Relationship(..), Time(..),
                                                UnboundRelationship(..))


decodeSpec :: TopSpec
decodeSpec = do
  structureAndBoltTests
  extractorAndRecordTests
  combinatorDecodeTests
  resultSetTests


structureAndBoltTests :: TopSpec
structureAndBoltTests = describe "PackStream structures, Bolt 4.4 compat, and psToBolt/boltToPs" $ do
  let sampleNode = Node 42 (V.fromList ["Person", "Employee"])
                     (H.fromList [("name", PsString "Alice"), ("age", PsInteger 30)])
                     "4:abc:42"
      sampleRel  = Relationship 1 10 20 "KNOWS"
                     (H.fromList [("since", PsInteger 2020)])
                     "4:abc:1" "4:abc:10" "4:abc:20"
      sampleUrel = UnboundRelationship 5 "LIKES" H.empty "4:abc:5"
      samplePath = Path (V.fromList [sampleNode]) (V.singleton sampleUrel) (V.fromList [1, 1])

  it "sigLocalDateTime tag is 0x64 (not 0x66)" $
    sigLocalDateTime `shouldBe` 0x64

  it "round-trips all 13 Neo4j structures through PackStream and psToBolt / boltToPs" $ do
    (fromPs (toPs sampleNode) :: R.Result Node) `shouldBe` R.Success sampleNode
    (fromPs (toPs sampleRel)  :: R.Result Relationship) `shouldBe` R.Success sampleRel
    (fromPs (toPs sampleUrel) :: R.Result UnboundRelationship) `shouldBe` R.Success sampleUrel
    (fromPs (toPs samplePath) :: R.Result Path) `shouldBe` R.Success samplePath
    let bolts =
          [ BoltNode sampleNode
          , BoltRelationship sampleRel
          , BoltUnboundRelationship sampleUrel
          , BoltPath samplePath
          , BoltDate (Date 19738)
          , BoltTime (Time 43200000000000 3600)
          , BoltLocalTime (LocalTime 43200000000000)
          , BoltDateTime (DateTime 1705312800 0 3600)
          , BoltDateTimeZoneId (DateTimeZoneId 1705312800 0 "Europe/Paris")
          , BoltLocalDateTime (LocalDateTime 1705312800 500000000)
          , BoltDuration (Duration 14 10 3600 0)
          , BoltPoint2D (Point2D 7203 1.5 2.5)
          , BoltPoint3D (Point3D 9157 1.0 2.0 3.0)
          ]
    mapM_ (\b -> do
        let ps = boltToPs b
        (fromPs ps :: R.Result Bolt) `shouldBe` R.Success b
        psToBolt ps `shouldBe` b
      ) bolts
    psToBolt (PsStructure 0xFF V.empty) `shouldBe` BoltNull

  it "decodes Bolt 4.4 3-field Node, 5-field Relationship, and 3-field UnboundRelationship with empty element_id" $ do
    let node44 = PsStructure sigNode $ V.fromList
          [ PsInteger 7
          , PsList (V.singleton (PsString "User"))
          , PsDictionary (H.singleton "k" (PsString "v"))
          ]
    (fromPs node44 :: R.Result Node) `shouldBe`
      R.Success (Node 7 (V.singleton "User") (H.singleton "k" (PsString "v")) "")

    let rel44 = PsStructure sigRel $ V.fromList
          [ PsInteger 1, PsInteger 2, PsInteger 3
          , PsString "FOLLOWS"
          , PsDictionary H.empty
          ]
    (fromPs rel44 :: R.Result Relationship) `shouldBe`
      R.Success (Relationship 1 2 3 "FOLLOWS" H.empty "" "" "")

    let urel44 = PsStructure sigURel $ V.fromList
          [ PsInteger 9
          , PsString "TAGGED"
          , PsDictionary H.empty
          ]
    (fromPs urel44 :: R.Result UnboundRelationship) `shouldBe`
      R.Success (UnboundRelationship 9 "TAGGED" H.empty "")


extractorAndRecordTests :: TopSpec
extractorAndRecordTests = describe "Bolt extractors & Record lookupField" $ do
  it "extractors match their constructor and return Nothing otherwise" $ do
    asText (BoltString "hello")   `shouldBe` Just "hello"
    asText (BoltInteger 42)       `shouldBe` Nothing
    asInt (BoltInteger 42)        `shouldBe` Just 42
    asInt (BoltString "hello")    `shouldBe` Nothing
    asBool (BoltBoolean True)     `shouldBe` Just True
    asBool BoltNull               `shouldBe` Nothing
    asFloat (BoltFloat 3.14)      `shouldBe` Just 3.14
    asFloat (BoltInteger 3)       `shouldBe` Nothing
    asNull BoltNull               `shouldBe` Just ()
    asNull (BoltInteger 0)        `shouldBe` Nothing
    let v = V.fromList [BoltInteger 1, BoltInteger 2]
        m = H.singleton "key" (BoltString "value")
    asList (BoltList v)           `shouldBe` Just v
    asDict (BoltDictionary m)     `shouldBe` Just m

  it "lookupField handles present, missing, and empty record" $ do
    let cols = V.fromList ["name", "age", "city"]
        rec  = V.fromList [BoltString "Alice", BoltInteger 30, BoltString "Paris"]
    lookupField cols "name" rec     `shouldBe` Just (BoltString "Alice")
    lookupField cols "city" rec     `shouldBe` Just (BoltString "Paris")
    lookupField cols "email" rec    `shouldBe` Nothing
    lookupField cols "name" V.empty `shouldBe` Nothing


combinatorDecodeTests :: TopSpec
combinatorDecodeTests = describe "Record & value decoders" $ do
  let cols = V.fromList ["name", "age", "active"]
      rec  = V.fromList [BoltString "Alice", BoltInteger 30, BoltBoolean True]

  it "primitive, container, and graph decoders succeed and report TypeMismatch" $ do
    runDecode Database.Bolty.bool (BoltBoolean True)  `shouldBe` Right True
    runDecode Database.Bolty.int (BoltInteger 42)     `shouldBe` Right 42
    runDecode int64 (BoltInteger 42)                  `shouldBe` Right (42 :: Int64)
    runDecode Database.Bolty.float (BoltFloat 3.14)   `shouldBe` Right 3.14
    runDecode Database.Bolty.text (BoltString "hi")   `shouldBe` Right "hi"
    runDecode bytes (BoltBytes (BS.pack [1, 2, 3]))   `shouldBe` Right (BS.pack [1, 2, 3])
    runDecode (nullable Database.Bolty.text) BoltNull `shouldBe` Right Nothing
    runDecode (nullable Database.Bolty.text) (BoltString "x") `shouldBe` Right (Just "x")
    runDecode (Database.Bolty.list int64) (BoltList (V.fromList [BoltInteger 1, BoltInteger 2]))
      `shouldBe` Right (V.fromList [1, 2])
    let dm = H.singleton "k" (BoltInteger 9)
    runDecode dict (BoltDictionary dm) `shouldBe` Right dm

    let n = Node 1 (V.fromList ["Person", "Admin"])
              (H.fromList [("name", PsString "Alice"), ("age", PsInteger 30)]) "4:e:1"
        r = Relationship 2 1 3 "KNOWS" H.empty "4:e:2" "4:e:1" "4:e:3"
        p = Path (V.singleton n) V.empty V.empty
    runDecode node (BoltNode n)             `shouldBe` Right n
    runDecode relationship (BoltRelationship r) `shouldBe` Right r
    runDecode path (BoltPath p)             `shouldBe` Right p

    case runDecode Database.Bolty.bool (BoltString "x") of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch, got: " <> show other

  it "nodeProperty, nodePropertyOptional, nodeLabels, and nodeProperties decode BoltNode" $ do
    let n = Node 1 (V.fromList ["Person", "Admin"])
              (H.fromList [("name", PsString "Alice"), ("age", PsInteger 30), ("nick", PsNull)]) "4:e:1"
    runDecode (nodeProperty "name" Database.Bolty.text) (BoltNode n) `shouldBe` Right "Alice"
    runDecode (nodeProperty "missing" Database.Bolty.text) (BoltNode n) `shouldBe` Left (MissingField "missing")
    runDecode (nodePropertyOptional "age" int64) (BoltNode n) `shouldBe` Right (Just 30)
    runDecode (nodePropertyOptional "missing" int64) (BoltNode n) `shouldBe` Right Nothing
    runDecode (nodePropertyOptional "nick" (nullable Database.Bolty.text)) (BoltNode n) `shouldBe` Right (Just Nothing)
    case runDecode (nodePropertyOptional "nick" Database.Bolty.text) (BoltNode n) of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure (show other)
    runDecode nodeLabels (BoltNode n) `shouldBe` Right (V.fromList ["Person", "Admin"])
    case runDecode nodeProperties (BoltNode n) of
      Right props -> H.lookup "name" props `shouldBe` Just (PsString "Alice")
      Left e -> expectationFailure (show e)

  it "uuid decodes valid UUID strings and rejects invalid strings and non-strings" $ do
    let txt = "550e8400-e29b-41d4-a716-446655440000"
    runDecode uuid (BoltString txt) `shouldBe` Right (fromMaybe (error "bad uuid") (UUID.fromText txt))
    case runDecode uuid (BoltString "not-a-uuid") of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch, got: " <> show other
    case runDecode uuid (BoltInteger 1) of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch, got: " <> show other

  it "temporal decoders handle native Bolt values, ISO-8601 strings, and reject out-of-range nanos" $ do
    (show <$> runDecode utcTime (BoltDateTime (DateTime 1705321800 123456789 3600)))
      `shouldBe` Right "2024-01-15 12:30:00.123456789 UTC"
    (show <$> runDecode utcTime (BoltDateTimeZoneId (DateTimeZoneId 1705321800 500000000 "Europe/Paris")))
      `shouldBe` Right "2024-01-15 12:30:00.5 UTC"
    (show <$> runDecode utcTime (BoltLocalDateTime (LocalDateTime 1705321800 1000)))
      `shouldBe` Right "2024-01-15 12:30:00.000001 UTC"
    (show <$> runDecode utcTime (BoltString "2024-01-15T12:30:00Z"))
      `shouldBe` Right "2024-01-15 12:30:00 UTC"

    (show <$> runDecode day (BoltDate (Date 19737)))        `shouldBe` Right "2024-01-15"
    (show <$> runDecode day (BoltString "2024-01-15"))      `shouldBe` Right "2024-01-15"

    (show <$> runDecode timeOfDay (BoltLocalTime (LocalTime 45000123456789))) `shouldBe` Right "12:30:00.123456789"
    (show <$> runDecode timeOfDay (BoltTime (Time 45000000000000 3600)))      `shouldBe` Right "12:30:00"
    (show <$> runDecode timeOfDay (BoltString "12:30:00"))                    `shouldBe` Right "12:30:00"
    -- Out-of-range nanos (< 0 or >= 86400e9) must return Left TypeMismatch
    case runDecode timeOfDay (BoltLocalTime (LocalTime (-1))) of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch for negative nanos, got: " <> show other
    case runDecode timeOfDay (BoltLocalTime (LocalTime 86_400_000_000_000)) of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch for >= 24h nanos, got: " <> show other

  it "column, field, decodeRows, and Applicative RowDecoder handle bounds and missing fields" $ do
    decodeRow (column 0 Database.Bolty.text) cols rec `shouldBe` Right "Alice"
    decodeRow (column (-1) Database.Bolty.text) cols rec `shouldBe` Left (IndexOutOfBounds (-1) 3)
    decodeRow (column 5 Database.Bolty.text) cols rec `shouldBe` Left (IndexOutOfBounds 5 3)
    decodeRow (field "missing" Database.Bolty.text) cols rec `shouldBe` Left (MissingField "missing")
    decodeRow (field "b" int64) (V.fromList ["a", "b"]) (V.fromList [BoltInteger 1])
      `shouldBe` Left (IndexOutOfBounds 1 1)
    let dec = (,) <$> field "name" Database.Bolty.text <*> field "age" int64
    decodeRow dec cols rec `shouldBe` Right ("Alice", 30)
    decodeRows dec cols (V.fromList [rec, rec]) `shouldBe` Right (V.fromList [("Alice", 30), ("Alice", 30)])


resultSetTests :: TopSpec
resultSetTests = describe "ResultSet" $ do
  let cols = V.fromList ["name", "age"]
      mkRec n a = V.fromList [BoltString n, BoltInteger a]
      rs = ResultSet cols $ V.fromList [mkRec "Alice" 30, mkRec "Bob" 25, mkRec "Carol" 35]

  describe "decodeResultSet & decodeHead" $ do
    it "decodes all rows and handles empty/error result sets" $ do
      let dec = (,) <$> field "name" Database.Bolty.text <*> field "age" int64
      decodeResultSet dec rs `shouldBe` Right (V.fromList [("Alice", 30), ("Bob", 25), ("Carol", 35)])
      decodeResultSet dec (ResultSet cols V.empty) `shouldBe` Right V.empty
      decodeResultSet (field "email" Database.Bolty.text) rs `shouldBe` Left (MissingField "email")

    it "decodeHead returns EmptyResultSet on 0 rows, decodes row 0 on 1+ rows, and propagates decode errors" $ do
      let dec = (,) <$> field "name" Database.Bolty.text <*> field "age" int64
      decodeHead dec (ResultSet cols V.empty) `shouldBe` Left EmptyResultSet
      decodeHead dec rs `shouldBe` Right ("Alice", 30)
      -- Row 1 has a bad type, but decodeHead only decodes row 0 (O(1))
      let badTailRs = ResultSet cols $ V.fromList [mkRec "Alice" 30, V.fromList [BoltInteger 99, BoltString "bad"]]
      decodeHead dec badTailRs `shouldBe` Right ("Alice", 30)
      decodeHead (field "email" Database.Bolty.text) rs `shouldBe` Left (MissingField "email")

  describe "groupByField" $ do
    let groupCols = V.fromList ["parent", "child"]
        mkGroupRec p c = V.fromList [p, c]
        keyDec = field "parent" (nullable Database.Bolty.text)

    it "groups consecutive runs, drops NULL keys without breaking runs, and preserves field names" $ do
      let groupRs = ResultSet groupCols $ V.fromList
            [ mkGroupRec (BoltString "A") (BoltString "c1")
            , mkGroupRec BoltNull         (BoltString "c2")
            , mkGroupRec (BoltString "A") (BoltString "c3")
            , mkGroupRec (BoltString "B") (BoltString "c4")
            , mkGroupRec (BoltString "A") (BoltString "c5")
            ]
      case groupByField keyDec groupRs of
        Right groups -> do
          V.length groups `shouldBe` 3
          fst (groups V.! 0) `shouldBe` "A"
          RS.fields (snd (groups V.! 0)) `shouldBe` groupCols
          decodeResultSet (field "child" Database.Bolty.text) (snd (groups V.! 0))
            `shouldBe` Right (V.fromList ["c1", "c3"])
          fst (groups V.! 1) `shouldBe` "B"
          fst (groups V.! 2) `shouldBe` "A"
        Left e -> expectationFailure (show e)

    it "handles empty, all-NULL, and decode errors" $ do
      groupByField keyDec (ResultSet groupCols V.empty) `shouldBe` Right V.empty
      groupByField keyDec (ResultSet groupCols (V.fromList [mkGroupRec BoltNull (BoltString "c1")]))
        `shouldBe` Right V.empty
      groupByField (field "missing" (nullable Database.Bolty.text)) rs
        `shouldBe` Left (MissingField "missing")
