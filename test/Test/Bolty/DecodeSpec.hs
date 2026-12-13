module Test.Bolty.DecodeSpec
  ( decodeSpec
  ) where

import           Test.Sandwich

import qualified Data.ByteString           as BS
import qualified Data.HashMap.Strict       as HM
import           Data.Int                  (Int64)
import           Data.Maybe                (fromMaybe)
import           Data.PackStream           (PackStream(..), PackStreamError(StructureTooLarge),
                                            Ps(..), structure0, structure1, structure3, structure5)
import qualified Data.Text                 as T
import qualified Data.Time.LocalTime       as TLocal
import qualified Data.UUID.Types           as UUID
import qualified Data.Vector               as V

import           Database.Bolty hiding     (Error)
import           Database.Bolty.Decode     (DecodeError(..), boltToPs, compileRowDecoder,
                                            decodeRow, decodeRows, decodeRowsEither, nodeLabels,
                                            nodeProperties, nodeProperty, nodePropertyOptional,
                                            psToBolt)
import           Database.Bolty.Internal   (sigLocalDateTime, sigNode, sigRel, sigURel)
import           Database.Bolty.Record     (lookupField)
import           Database.Bolty.Value.Type (Date(..), DateTime(..), DateTimeZoneId(..),
                                            Duration(..), LocalDateTime(..), LocalTime(..),
                                            Node(..), Path(..), Point2D(..), Point3D(..),
                                            Relationship(..), Time(..), UnboundRelationship(..))


decodeSpec :: TopSpec
decodeSpec = do
  structureAndBoltTests
  extractorAndRecordTests
  combinatorDecodeTests
  temporalAndSpatialDecodeTests
  compiledRowDecoderAndResultSetTests


structureAndBoltTests :: TopSpec
structureAndBoltTests = describe "PackStream structures, Bolt 4.4 compat, and lossless BoltStructure" $ do
  let sampleNode = Node 42 (V.fromList ["Person", "Employee"])
                     (HM.fromList [("name", PsString "Alice"), ("age", PsInteger 30)])
                     "4:abc:42"
      sampleRel  = Relationship 1 10 20 "KNOWS"
                     (HM.fromList [("since", PsInteger 2020)])
                     "4:abc:1" "4:abc:10" "4:abc:20"
      sampleUrel = UnboundRelationship 5 "LIKES" HM.empty "4:abc:5"
      samplePath = Path (V.fromList [sampleNode]) (V.singleton sampleUrel) (V.fromList [1, 1])

  it "sigLocalDateTime tag is 0x64 (not 0x66)" $
    sigLocalDateTime `shouldBe` 0x64

  it "round-trips all 13 Neo4j structures and unknown BoltStructure losslessly" $ do
    (fromPs (toPs sampleNode) :: Either PackStreamError Node) `shouldBe` Right sampleNode
    (fromPs (toPs sampleRel)  :: Either PackStreamError Relationship) `shouldBe` Right sampleRel
    (fromPs (toPs sampleUrel) :: Either PackStreamError UnboundRelationship) `shouldBe` Right sampleUrel
    (fromPs (toPs samplePath) :: Either PackStreamError Path) `shouldBe` Right samplePath
    let unknownStruct = case mkBoltStructure 0xFF (V.fromList [BoltInteger 7, BoltString "future"]) of
          Right b  -> b
          Left err -> error (show err)
        bolts =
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
          , unknownStruct
          ]
    mapM_ (\b -> do
        let ps = boltToPs b
        (fromPs ps :: Either PackStreamError Bolt) `shouldBe` Right b
        psToBolt ps `shouldBe` b
      ) bolts
    -- Unknown empty structure preserved losslessly (not collapsed to BoltNull)
    asStructure (psToBolt (structure0 0xFF)) `shouldBe` Just (0xFF, V.empty)
    -- Malformed known structure preserved losslessly by psToBolt
    asStructure (psToBolt (structure1 sigNode (PsString "bad"))) `shouldBe`
      Just (sigNode, V.singleton (BoltString "bad"))
    -- mkBoltStructure enforces PackStream's 0..15 field limit
    mkBoltStructure 0xFF (V.replicate 16 BoltNull) `shouldBe` Left (StructureTooLarge 16)

  it "decodes Bolt 4.4 3-field Node, 5-field Relationship, and 3-field UnboundRelationship with empty element_id" $ do
    let node44 = structure3 sigNode
          (PsInteger 7)
          (PsList (V.singleton (PsString "User")))
          (PsDictionary (HM.singleton "k" (PsString "v")))
    (fromPs node44 :: Either PackStreamError Node) `shouldBe`
      Right (Node 7 (V.singleton "User") (HM.singleton "k" (PsString "v")) "")

    let rel44 = structure5 sigRel
          (PsInteger 1) (PsInteger 2) (PsInteger 3)
          (PsString "FOLLOWS")
          (PsDictionary HM.empty)
    (fromPs rel44 :: Either PackStreamError Relationship) `shouldBe`
      Right (Relationship 1 2 3 "FOLLOWS" HM.empty "" "" "")

    let urel44 = structure3 sigURel
          (PsInteger 9)
          (PsString "TAGGED")
          (PsDictionary HM.empty)
    (fromPs urel44 :: Either PackStreamError UnboundRelationship) `shouldBe`
      Right (UnboundRelationship 9 "TAGGED" HM.empty "")


extractorAndRecordTests :: TopSpec
extractorAndRecordTests = describe "Bolt extractors & Record lookupField" $ do
  it "extractors match every Bolt constructor and return Nothing otherwise" $ do
    asText (BoltString "hello")       `shouldBe` Just "hello"
    asText (BoltInteger 42)           `shouldBe` Nothing
    asInt (BoltInteger 42)            `shouldBe` Just 42
    asInt (BoltString "hello")        `shouldBe` Nothing
    asBool (BoltBoolean True)         `shouldBe` Just True
    asBool BoltNull                   `shouldBe` Nothing
    asFloat (BoltFloat 3.14)          `shouldBe` Just 3.14
    asFloat (BoltInteger 3)           `shouldBe` Nothing
    asNull BoltNull                   `shouldBe` Just ()
    asNull (BoltInteger 0)            `shouldBe` Nothing
    asBytes (BoltBytes "ab")          `shouldBe` Just "ab"
    asDate (BoltDate (Date 1))        `shouldBe` Just (Date 1)
    asTime (BoltTime (Time 1 0))      `shouldBe` Just (Time 1 0)
    asLocalTime (BoltLocalTime (LocalTime 1)) `shouldBe` Just (LocalTime 1)
    asDateTime (BoltDateTime (DateTime 1 2 3)) `shouldBe` Just (DateTime 1 2 3)
    asDateTimeZoneId (BoltDateTimeZoneId (DateTimeZoneId 1 2 "UTC")) `shouldBe` Just (DateTimeZoneId 1 2 "UTC")
    asLocalDateTime (BoltLocalDateTime (LocalDateTime 1 2)) `shouldBe` Just (LocalDateTime 1 2)
    asDuration (BoltDuration (Duration 1 2 3 4)) `shouldBe` Just (Duration 1 2 3 4)
    asPoint2D (BoltPoint2D (Point2D 4326 1 2)) `shouldBe` Just (Point2D 4326 1 2)
    asPoint3D (BoltPoint3D (Point3D 4979 1 2 3)) `shouldBe` Just (Point3D 4979 1 2 3)
    let urel = UnboundRelationship 5 "R" HM.empty ""
    asUnboundRelationship (BoltUnboundRelationship urel) `shouldBe` Just urel
    let v = V.fromList [BoltInteger 1, BoltInteger 2]
        m = HM.singleton "key" (BoltString "value")
    asList (BoltList v)               `shouldBe` Just v
    asDict (BoltDictionary m)         `shouldBe` Just m

  it "lookupField handles present, missing, and empty record" $ do
    let cols = V.fromList ["name", "age", "city"]
        rec  = V.fromList [BoltString "Alice", BoltInteger 30, BoltString "Paris"]
    lookupField cols "name" rec     `shouldBe` Just (BoltString "Alice")
    lookupField cols "city" rec     `shouldBe` Just (BoltString "Paris")
    lookupField cols "email" rec    `shouldBe` Nothing
    lookupField cols "name" V.empty `shouldBe` Nothing


combinatorDecodeTests :: TopSpec
combinatorDecodeTests = describe "Record & value decoders" $ do
  it "primitive, container, raw, refine, failDecode, and graph decoders work and render DecodeError" $ do
    runDecode raw (BoltInteger 7)                     `shouldBe` Right (BoltInteger 7)
    runDecode (failDecode @Int "bad enum") BoltNull   `shouldBe` Left (DecodeFailure "bad enum")
    let posInt = refine (\n -> if n > 0 then Right n else Left "must be > 0") Database.Bolty.int
    runDecode posInt (BoltInteger 5)                  `shouldBe` Right 5
    runDecode posInt (BoltInteger 0)                  `shouldBe` Left (DecodeFailure "must be > 0")
    runDecode Database.Bolty.bool (BoltBoolean True)  `shouldBe` Right True
    runDecode Database.Bolty.int (BoltInteger 42)     `shouldBe` Right (42 :: Int)
    runDecode int64 (BoltInteger 42)                  `shouldBe` Right (42 :: Int64)
    runDecode Database.Bolty.float (BoltFloat 3.14)   `shouldBe` Right 3.14
    runDecode Database.Bolty.text (BoltString "hi")   `shouldBe` Right "hi"
    runDecode bytes (BoltBytes (BS.pack [1, 2, 3]))   `shouldBe` Right (BS.pack [1, 2, 3])
    runDecode (nullable Database.Bolty.text) BoltNull `shouldBe` Right Nothing
    runDecode (nullable Database.Bolty.text) (BoltString "x") `shouldBe` Right (Just "x")
    runDecode (Database.Bolty.list int64) (BoltList (V.fromList [BoltInteger 1, BoltInteger 2]))
      `shouldBe` Right (V.fromList [1, 2])
    let dm = HM.singleton "k" (BoltInteger 9)
    runDecode dict (BoltDictionary dm) `shouldBe` Right dm

    let n = Node 1 (V.fromList ["Person", "Admin"])
              (HM.fromList [("name", PsString "Alice"), ("age", PsInteger 30)]) "4:e:1"
        r = Relationship 2 1 3 "KNOWS" HM.empty "4:e:2" "4:e:1" "4:e:3"
        p = Path (V.singleton n) V.empty V.empty
    runDecode node (BoltNode n)                 `shouldBe` Right n
    runDecode relationship (BoltRelationship r) `shouldBe` Right r
    runDecode path (BoltPath p)                 `shouldBe` Right p

    case runDecode Database.Bolty.bool (BoltString "x") of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch, got: " <> show other

    renderDecodeError (TypeMismatch "Int" "String") `shouldBe` "TypeMismatch {expected = \"Int\", got = \"String\"}"
    renderDecodeError (MissingField "x")            `shouldBe` "MissingField \"x\""
    renderDecodeError (IndexOutOfBounds 3 1)        `shouldBe` "IndexOutOfBounds 3 1"
    renderDecodeError EmptyResultSet                `shouldBe` "EmptyResultSet"
    renderDecodeError (DecodeFailure "boom")        `shouldBe` "DecodeFailure \"boom\""

  it "nodeProperty, nodePropertyOptional, nodeLabels, and nodeProperties decode BoltNode" $ do
    let n = Node 1 (V.fromList ["Person", "Admin"])
              (HM.fromList [("name", PsString "Alice"), ("age", PsInteger 30), ("nick", PsNull)]) "4:e:1"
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
      Right props -> HM.lookup "name" props `shouldBe` Just (PsString "Alice")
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


temporalAndSpatialDecodeTests :: TopSpec
temporalAndSpatialDecodeTests = describe "Strict temporal & spatial decoders" $ do
  it "utcTime accepts DateTime/DateTimeZoneId/ISO-8601, rejects LocalDateTime and invalid nanos" $ do
    (show <$> runDecode utcTime (BoltDateTime (DateTime 1705321800 123456789 3600)))
      `shouldBe` Right "2024-01-15 12:30:00.123456789 UTC"
    (show <$> runDecode utcTime (BoltDateTimeZoneId (DateTimeZoneId 1705321800 500000000 "Europe/Paris")))
      `shouldBe` Right "2024-01-15 12:30:00.5 UTC"
    (show <$> runDecode utcTime (BoltString "2024-01-15T12:30:00Z"))
      `shouldBe` Right "2024-01-15 12:30:00 UTC"
    (show <$> runDecode utcTime (BoltString "2024-01-15T13:30:00+01:00"))
      `shouldBe` Right "2024-01-15 12:30:00 UTC"
    -- Timezone-less ISO-8601 string must be rejected by utcTime
    case runDecode utcTime (BoltString "2024-01-15T12:30:00") of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch for tz-less ISO8601 in utcTime, got: " <> show other
    -- Strict: timezone-less BoltLocalDateTime MUST be rejected by utcTime
    case runDecode utcTime (BoltLocalDateTime (LocalDateTime 1705321800 0)) of
      Left (TypeMismatch _ "LocalDateTime") -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch for LocalDateTime in utcTime, got: " <> show other
    -- Out-of-range nanos (< 0 or >= 1e9) must fail with DecodeFailure
    case runDecode utcTime (BoltDateTime (DateTime 1705321800 (-1) 0)) of
      Left (DecodeFailure _) -> pure ()
      other -> expectationFailure $ "Expected DecodeFailure for negative nanos, got: " <> show other
    case runDecode utcTime (BoltDateTime (DateTime 1705321800 1_000_000_000 0)) of
      Left (DecodeFailure _) -> pure ()
      other -> expectationFailure $ "Expected DecodeFailure for >= 1e9 nanos, got: " <> show other
    case runDecode utcTime (BoltDateTimeZoneId (DateTimeZoneId 1705321800 1_000_000_000 "UTC")) of
      Left (DecodeFailure _) -> pure ()
      other -> expectationFailure $ "Expected DecodeFailure for DateTimeZoneId >= 1e9 nanos, got: " <> show other
    -- Out-of-range tz_offset_seconds rejected even in utcTime
    case runDecode utcTime (BoltDateTime (DateTime 1705321800 0 70_000)) of
      Left (DecodeFailure _) -> pure ()
      other -> expectationFailure $ "Expected DecodeFailure for out-of-range tz_offset_seconds in utcTime, got: " <> show other

  it "zonedTime decodes DateTime preserving offset, rejects DateTimeZoneId/LocalDateTime/bad offsets" $ do
    -- 1705321800 UTC is 2024-01-15 12:30:00 UTC; with +01:00 offset -> 13:30:00 +0100
    (show <$> runDecode zonedTime (BoltDateTime (DateTime 1705321800 123456789 3600)))
      `shouldBe` Right "2024-01-15 13:30:00.123456789 +0100"
    (show <$> runDecode zonedTime (BoltString "2024-01-15T13:30:00+01:00"))
      `shouldBe` Right "2024-01-15 13:30:00 +0100"
    (show <$> runDecode zonedTime (BoltString "2024-01-15T12:30:00Z"))
      `shouldBe` Right "2024-01-15 12:30:00 UTC"
    case runDecode zonedTime (BoltString "2024-01-15T12:30:00") of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch for tz-less ISO8601 in zonedTime, got: " <> show other
    case runDecode zonedTime (BoltDateTimeZoneId (DateTimeZoneId 1705321800 0 "Europe/Paris")) of
      Left (TypeMismatch _ "DateTimeZoneId") -> pure ()
      other -> expectationFailure (show other)
    case runDecode zonedTime (BoltLocalDateTime (LocalDateTime 1705321800 0)) of
      Left (TypeMismatch _ "LocalDateTime") -> pure ()
      other -> expectationFailure (show other)
    case runDecode zonedTime (BoltDateTime (DateTime 1705321800 0 90)) of
      Left (DecodeFailure _) -> pure ()
      other -> expectationFailure $ "Expected DecodeFailure for sub-minute offset, got: " <> show other
    case runDecode zonedTime (BoltDateTime (DateTime 1705321800 0 70000)) of
      Left (DecodeFailure _) -> pure ()
      other -> expectationFailure $ "Expected DecodeFailure for out-of-range offset, got: " <> show other

  it "localDateTime decodes LocalDateTime (including pre-1970) and rejects zoned values" $ do
    (show <$> runDecode localDateTime (BoltLocalDateTime (LocalDateTime 1705321800 987654321)))
      `shouldBe` Right "2024-01-15 12:30:00.987654321"
    (show <$> runDecode localDateTime (BoltLocalDateTime (LocalDateTime (-1) 500000000)))
      `shouldBe` Right "1969-12-31 23:59:59.5"
    (show <$> runDecode localDateTime (BoltString "2024-01-15T12:30:00"))
      `shouldBe` Right "2024-01-15 12:30:00"
    case runDecode localDateTime (BoltDateTime (DateTime 1705321800 0 0)) of
      Left (TypeMismatch _ "DateTime") -> pure ()
      other -> expectationFailure (show other)
    case runDecode localDateTime (BoltLocalDateTime (LocalDateTime 0 1_000_000_000)) of
      Left (DecodeFailure _) -> pure ()
      other -> expectationFailure (show other)

  it "day, timeOfDay (rejecting BoltTime), offsetTime, dateTimeZoneId, duration, point2D, and point3D work strictly" $ do
    (show <$> runDecode day (BoltDate (Date 19737)))   `shouldBe` Right "2024-01-15"
    (show <$> runDecode day (BoltString "2024-01-15")) `shouldBe` Right "2024-01-15"

    (show <$> runDecode timeOfDay (BoltLocalTime (LocalTime 45000123456789))) `shouldBe` Right "12:30:00.123456789"
    (show <$> runDecode timeOfDay (BoltString "12:30:00"))                    `shouldBe` Right "12:30:00"
    -- Strict: offset-bearing BoltTime MUST be rejected by timeOfDay
    case runDecode timeOfDay (BoltTime (Time 45000000000000 3600)) of
      Left (TypeMismatch _ "Time") -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch for BoltTime in timeOfDay, got: " <> show other
    case runDecode timeOfDay (BoltLocalTime (LocalTime (-1))) of
      Left (DecodeFailure _) -> pure ()
      other -> expectationFailure $ "Expected DecodeFailure for negative nanos, got: " <> show other
    case runDecode timeOfDay (BoltLocalTime (LocalTime 86_400_000_000_000)) of
      Left (DecodeFailure _) -> pure ()
      other -> expectationFailure $ "Expected DecodeFailure for >= 24h nanos, got: " <> show other

    -- offsetTime handles BoltTime and ISO-8601 offset strings, rejects LocalTime and bad strings
    case runDecode offsetTime (BoltTime (Time 45000000000000 3600)) of
      Right (tod, tz) -> do
        show tod `shouldBe` "12:30:00"
        TLocal.timeZoneMinutes tz `shouldBe` 60
      Left e -> expectationFailure (show e)
    case runDecode offsetTime (BoltString "12:30:00.5+02:30") of
      Right (tod, tz) -> do
        show tod `shouldBe` "12:30:00.5"
        TLocal.timeZoneMinutes tz `shouldBe` 150
      Left e -> expectationFailure (show e)
    case runDecode offsetTime (BoltString "12:30:00Z") of
      Right (tod, tz) -> do
        show tod `shouldBe` "12:30:00"
        TLocal.timeZoneMinutes tz `shouldBe` 0
      Left e -> expectationFailure (show e)
    case runDecode offsetTime (BoltString "12:30:00") of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure $ "Expected TypeMismatch for tz-less time in offsetTime, got: " <> show other
    case runDecode offsetTime (BoltLocalTime (LocalTime 45000000000000)) of
      Left (TypeMismatch _ "LocalTime") -> pure ()
      other -> expectationFailure (show other)
    case runDecode offsetTime (BoltString "2024-01-15T12:30:00Z") of
      Left (TypeMismatch _ _) -> pure ()
      other -> expectationFailure (show other)
    case runDecode offsetTime (BoltTime (Time 45000000000000 45)) of
      Left (DecodeFailure _) -> pure ()
      other -> expectationFailure (show other)

    let dtz = DateTimeZoneId 1705321800 500 "Europe/Amsterdam"
        dur = Duration 1 2 3 4
        p2  = Point2D 4326 4.9 52.3
        p3  = Point3D 4979 4.9 52.3 10.0
    runDecode dateTimeZoneId (BoltDateTimeZoneId dtz) `shouldBe` Right dtz
    runDecode duration (BoltDuration dur)             `shouldBe` Right dur
    runDecode point2D (BoltPoint2D p2)                `shouldBe` Right p2
    runDecode point3D (BoltPoint3D p3)                `shouldBe` Right p3


compiledRowDecoderAndResultSetTests :: TopSpec
compiledRowDecoderAndResultSetTests = describe "Compiled RowDecoder & ResultSet" $ do
  let cols = V.fromList ["name", "age"]
      mkRec n a = V.fromList [BoltString n, BoltInteger a]
      rs = ResultSet cols $ V.fromList [mkRec "Alice" 30, mkRec "Bob" 25, mkRec "Carol" 35]
      personDec = (,) <$> field "name" Database.Bolty.text <*> field "age" int64

  it "column, field, compileRowDecoder, refineRow, and decodeRows validate headers even on 0 rows" $ do
    let rec = mkRec "Alice" 30
    decodeRow (column 0 Database.Bolty.text) cols rec `shouldBe` Right "Alice"
    decodeRow (column (-1) Database.Bolty.text) cols rec `shouldBe` Left (IndexOutOfBounds (-1) 2)
    decodeRow (column 5 Database.Bolty.text) cols rec `shouldBe` Left (IndexOutOfBounds 5 2)
    decodeRow (field "missing" Database.Bolty.text) cols rec `shouldBe` Left (MissingField "missing")
    decodeRow (field "b" int64) (V.fromList ["a", "b"]) (V.fromList [BoltInteger 1])
      `shouldBe` Left (IndexOutOfBounds 1 1)
    decodeRow personDec cols rec `shouldBe` Right ("Alice", 30)

    -- Decision 4A: missing field and out-of-bounds column index fail fast even on 0 rows!
    decodeRows (field "typo" Database.Bolty.text) cols V.empty `shouldBe` Left (MissingField "typo")
    decodeRows (column (-1) Database.Bolty.text) cols V.empty `shouldBe` Left (IndexOutOfBounds (-1) 2)
    decodeRows (column 5 Database.Bolty.text) cols V.empty `shouldBe` Left (IndexOutOfBounds 5 2)
    decodeRows personDec cols V.empty `shouldBe` Right V.empty
    decodeResultSet (field "typo" Database.Bolty.text) (ResultSet cols V.empty) `shouldBe` Left (MissingField "typo")
    decodeHead (field "typo" Database.Bolty.text) (ResultSet cols V.empty) `shouldBe` Left (MissingField "typo")
    decodeHead personDec (ResultSet cols V.empty) `shouldBe` Left EmptyResultSet
    decodeHeadMaybe (field "typo" Database.Bolty.text) (ResultSet cols V.empty) `shouldBe` Left (MissingField "typo")
    decodeHeadMaybe personDec (ResultSet cols V.empty) `shouldBe` Right Nothing
    decodeHeadMaybe personDec rs `shouldBe` Right (Just ("Alice", 30))

    -- Compiled once, applied to multiple rows
    case compileRowDecoder personDec cols of
      Left e -> expectationFailure (show e)
      Right run -> do
        run (mkRec "Alice" 30) `shouldBe` Right ("Alice", 30)
        run (mkRec "Bob" 25)   `shouldBe` Right ("Bob", 25)

    -- refineRow validates cross-column invariants
    let adultDec = refineRow (\(n, a) -> if a >= 18 then Right n else Left "minor") personDec
    decodeRow adultDec cols (mkRec "Alice" 30) `shouldBe` Right "Alice"
    decodeRow adultDec cols (mkRec "Kid" 12)   `shouldBe` Left (DecodeFailure "minor")

  it "decodeResultSet, decodeHead, decodeRowsEither, and decodeResultSetEither handle mixed good/bad rows" $ do
    decodeResultSet personDec rs `shouldBe` Right (V.fromList [("Alice", 30), ("Bob", 25), ("Carol", 35)])
    decodeHead personDec rs `shouldBe` Right ("Alice", 30)
    let badRow = V.fromList [BoltInteger 99, BoltString "bad"]
        mixedRs = ResultSet cols $ V.fromList [mkRec "Alice" 30, badRow, mkRec "Bob" 25]
    -- decodeHead decodes row 0 in O(1)
    decodeHead personDec mixedRs `shouldBe` Right ("Alice", 30)
    -- decodeResultSetEither / decodeRowsEither keep bad rows paired with DecodeError
    decodeResultSetEither (field "missing" Database.Bolty.text) mixedRs `shouldBe` Left (MissingField "missing")
    case decodeResultSetEither personDec mixedRs of
      Right res -> do
        V.length res `shouldBe` 3
        res V.! 0 `shouldBe` Right ("Alice", 30)
        case res V.! 1 of
          Left (r, TypeMismatch "String" "Integer") -> r `shouldBe` badRow
          other -> expectationFailure (show other)
        res V.! 2 `shouldBe` Right ("Bob", 25)
      Left e -> expectationFailure (show e)
    decodeRowsEither personDec cols V.empty `shouldBe` Right V.empty
