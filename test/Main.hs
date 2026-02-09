{-# LANGUAGE OverloadedStrings #-}

module Main where

import           Test.Sandwich

import           Data.Default                      (def)
import qualified Data.HashMap.Lazy                 as H
import qualified Data.Text                         as T
import qualified Data.Vector                       as V
import qualified Validation                        as Val

import           Data.PackStream.Ps                (Ps(..), PackStream(..))
import           Data.PackStream                   (pack, unpack)
import qualified Data.PackStream.Result            as R
import           Database.Bolty hiding             (Error)


-- = Config validation tests

configTests :: TopSpec
configTests = describe "Config validation" $ do
  it "validates default config" $ do
    case validateConfig (def :: Config) of
      Val.Failure errs -> expectationFailure $ "Default config should validate: " <> show errs
      Val.Success _    -> pure ()

  it "rejects empty host" $ do
    let cfg = (def :: Config) { host = "" }
    case validateConfig cfg of
      Val.Failure _ -> pure ()
      Val.Success _ -> expectationFailure "Empty host should be rejected"

  it "rejects empty user agent name" $ do
    let cfg = (def :: Config) { user_agent = UserAgent "" "1.0" }
    case validateConfig cfg of
      Val.Failure _ -> pure ()
      Val.Success _ -> expectationFailure "Empty user agent name should be rejected"

  it "rejects empty user agent version" $ do
    let cfg = (def :: Config) { user_agent = UserAgent "bolty" "" }
    case validateConfig cfg of
      Val.Failure _ -> pure ()
      Val.Success _ -> expectationFailure "Empty user agent version should be rejected"

  it "rejects empty version list" $ do
    let cfg = (def :: Config) { versions = [] }
    case validateConfig cfg of
      Val.Failure _ -> pure ()
      Val.Success _ -> expectationFailure "Empty version list should be rejected"


-- = Version validation tests

versionTests :: TopSpec
versionTests = describe "Version validation" $ do
  it "rejects minor version for major < 4" $ do
    let cfg = (def :: Config) { versions = [Version 1 3] }
    case validateConfig cfg of
      Val.Failure _ -> pure ()
      Val.Success _ -> expectationFailure "Minor version on major < 4 should be rejected"

  it "accepts version 4.1" $ do
    let cfg = (def :: Config) { versions = [Version 1 4] }
    case validateConfig cfg of
      Val.Failure errs -> expectationFailure $ "Version 4.1 should validate: " <> show errs
      Val.Success _    -> pure ()

  it "accepts version 5.0" $ do
    let cfg = (def :: Config) { versions = [Version 0 5] }
    case validateConfig cfg of
      Val.Failure errs -> expectationFailure $ "Version 5.0 should validate: " <> show errs
      Val.Success _    -> pure ()


-- = Bolt value extractor tests

extractorTests :: TopSpec
extractorTests = describe "Bolt value extractors" $ do
  it "asText extracts text" $ do
    asText (BoltString "hello") `shouldBe` Just "hello"

  it "asText returns Nothing for non-text" $ do
    asText (BoltInteger 42) `shouldBe` Nothing

  it "asInt extracts integer" $ do
    asInt (BoltInteger 42) `shouldBe` Just 42

  it "asInt returns Nothing for non-integer" $ do
    asInt (BoltString "hello") `shouldBe` Nothing

  it "asBool extracts boolean" $ do
    asBool (BoltBoolean True) `shouldBe` Just True
    asBool (BoltBoolean False) `shouldBe` Just False

  it "asBool returns Nothing for non-boolean" $ do
    asBool BoltNull `shouldBe` Nothing

  it "asFloat extracts float" $ do
    asFloat (BoltFloat 3.14) `shouldBe` Just 3.14

  it "asNull extracts null" $ do
    asNull BoltNull `shouldBe` Just ()

  it "asNull returns Nothing for non-null" $ do
    asNull (BoltInteger 0) `shouldBe` Nothing

  it "asList extracts list" $ do
    let v = V.fromList [BoltInteger 1, BoltInteger 2]
    asList (BoltList v) `shouldBe` Just v

  it "asDict extracts dictionary" $ do
    let m = H.fromList [("key", BoltString "value")]
    asDict (BoltDictionary m) `shouldBe` Just m


-- = Record accessor tests

recordTests :: TopSpec
recordTests = describe "Record accessors" $ do
  let columns = V.fromList ["name", "age", "city"]
  let record  = V.fromList [BoltString "Alice", BoltInteger 30, BoltString "Paris"]

  it "lookupField finds existing field" $ do
    lookupField columns "name" record `shouldBe` Just (BoltString "Alice")
    lookupField columns "age" record `shouldBe` Just (BoltInteger 30)
    lookupField columns "city" record `shouldBe` Just (BoltString "Paris")

  it "lookupField returns Nothing for missing field" $ do
    lookupField columns "email" record `shouldBe` Nothing

  it "lookupField returns Nothing for empty record" $ do
    lookupField columns "name" V.empty `shouldBe` Nothing


-- = PackStream round-trip tests

packstreamRoundTripTests :: TopSpec
packstreamRoundTripTests = describe "PackStream round-trips" $ do
  it "round-trips PsNull" $ do
    unpack (pack PsNull) `shouldBe` Right PsNull

  it "round-trips PsBoolean True" $ do
    unpack (pack (PsBoolean True)) `shouldBe` Right (PsBoolean True)

  it "round-trips PsBoolean False" $ do
    unpack (pack (PsBoolean False)) `shouldBe` Right (PsBoolean False)

  it "round-trips PsInteger small" $ do
    unpack (pack (PsInteger 42)) `shouldBe` Right (PsInteger 42)

  it "round-trips PsInteger negative" $ do
    unpack (pack (PsInteger (-100))) `shouldBe` Right (PsInteger (-100))

  it "round-trips PsInteger zero" $ do
    unpack (pack (PsInteger 0)) `shouldBe` Right (PsInteger 0)

  it "round-trips PsFloat" $ do
    unpack (pack (PsFloat 3.14)) `shouldBe` Right (PsFloat 3.14)

  it "round-trips PsString" $ do
    unpack (pack (PsString "hello world")) `shouldBe` Right (PsString "hello world")

  it "round-trips PsString empty" $ do
    unpack (pack (PsString "")) `shouldBe` Right (PsString "")

  it "round-trips PsString unicode" $ do
    unpack (pack (PsString "\x1F600 emoji")) `shouldBe` Right (PsString "\x1F600 emoji")

  it "round-trips PsList empty" $ do
    unpack (pack (PsList V.empty)) `shouldBe` Right (PsList V.empty)

  it "round-trips PsList with values" $ do
    let v = PsList $ V.fromList [PsInteger 1, PsString "two", PsBoolean True]
    unpack (pack v) `shouldBe` Right v

  it "round-trips PsDictionary empty" $ do
    unpack (pack (PsDictionary H.empty)) `shouldBe` Right (PsDictionary H.empty)

  it "round-trips PsDictionary with entries" $ do
    let d = PsDictionary $ H.fromList [("key", PsString "value"), ("num", PsInteger 42)]
    unpack (pack d) `shouldBe` Right d

  it "round-trips nested structures" $ do
    let nested = PsList $ V.fromList
          [ PsDictionary $ H.fromList [("a", PsInteger 1)]
          , PsList $ V.fromList [PsNull, PsBoolean False]
          ]
    unpack (pack nested) `shouldBe` Right nested

  -- Integer range tests
  it "round-trips PsInteger tiny positive (127)" $ do
    unpack (pack (PsInteger 127)) `shouldBe` Right (PsInteger 127)

  it "round-trips PsInteger tiny negative (-16)" $ do
    unpack (pack (PsInteger (-16))) `shouldBe` Right (PsInteger (-16))

  it "round-trips PsInteger INT_8 range (128)" $ do
    unpack (pack (PsInteger 128)) `shouldBe` Right (PsInteger 128)

  it "round-trips PsInteger INT_8 range (-128)" $ do
    unpack (pack (PsInteger (-128))) `shouldBe` Right (PsInteger (-128))

  it "round-trips PsInteger INT_16 range (1000)" $ do
    unpack (pack (PsInteger 1000)) `shouldBe` Right (PsInteger 1000)

  it "round-trips PsInteger INT_32 range (100000)" $ do
    unpack (pack (PsInteger 100000)) `shouldBe` Right (PsInteger 100000)

  it "round-trips PsInteger INT_64 range (maxBound)" $ do
    let big = PsInteger 9223372036854775807
    unpack (pack big) `shouldBe` Right big

  it "round-trips PsInteger INT_64 range (minBound)" $ do
    let small = PsInteger (-9223372036854775808)
    unpack (pack small) `shouldBe` Right small

  -- Bytes tests
  it "round-trips PsBytes empty" $ do
    unpack (pack (PsBytes "")) `shouldBe` Right (PsBytes "")

  it "round-trips PsBytes with data" $ do
    let bs = PsBytes "\x00\x01\x02\xFF"
    unpack (pack bs) `shouldBe` Right bs

  -- Structure tests
  it "round-trips PsStructure empty fields" $ do
    let s = PsStructure 0x01 V.empty
    unpack (pack s) `shouldBe` Right s

  it "round-trips PsStructure with one field (like HELLO)" $ do
    let s = PsStructure 0x01 $ V.singleton $ PsDictionary $ H.fromList
              [("user_agent", PsString "bolty/2.0"), ("scheme", PsString "none")]
    unpack (pack s) `shouldBe` Right s

  it "round-trips PsStructure with multiple fields" $ do
    let s = PsStructure 0x4E $ V.fromList  -- Node structure tag
              [ PsInteger 1                    -- id
              , PsList (V.fromList [PsString "Person"])  -- labels
              , PsDictionary (H.fromList [("name", PsString "Alice")])  -- properties
              , PsString "4:abc:1"             -- element_id
              ]
    unpack (pack s) `shouldBe` Right s

  -- Larger collection tests
  it "round-trips PsList with 16 elements (LIST_8)" $ do
    let v = PsList $ V.fromList [PsInteger (fromIntegral i) | i <- [0..15 :: Int]]
    unpack (pack v) `shouldBe` Right v

  it "round-trips Text via PackStream class" $ do
    let txt = "hello" :: T.Text
    let result = either R.Error R.Success $ unpack (pack txt)
    (fromPs =<< result) `shouldBe` R.Success txt

  it "round-trips Bool via PackStream class" $ do
    let result = either R.Error R.Success $ unpack (pack True)
    (fromPs =<< result) `shouldBe` R.Success True


-- = Main

main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions $ do
  configTests
  versionTests
  extractorTests
  recordTests
  packstreamRoundTripTests
