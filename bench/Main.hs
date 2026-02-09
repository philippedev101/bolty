{-# LANGUAGE OverloadedStrings #-}

module Main where

import           Control.DeepSeq (deepseq)
import           Criterion.Main
import qualified Data.ByteString as BS

import           Data.PackStream.Ps (Ps)
import           PackStream.TestData

import qualified PackStream.Backend.Binary           as Binary
import qualified PackStream.Backend.Cereal           as Cereal
import qualified PackStream.Backend.Persist          as Persist
import qualified PackStream.Backend.BytebuildBytesmith as BBS
import qualified PackStream.Backend.FlatparseBSB     as FlatBSB

main :: IO ()
main = do
  -- Correctness check: verify all backends round-trip correctly
  putStrLn "=== Correctness checks ==="
  checkBackend "cereal"             Cereal.encodePs  Cereal.decodePs
  checkBackend "persist"            Persist.encodePs Persist.decodePs
  checkBackend "bytebuild+bytesmith" BBS.encodePs   BBS.decodePs
  checkBackend "flatparse+BSB"      FlatBSB.encodePs FlatBSB.decodePs
  putStrLn "=== All correctness checks passed ==="
  putStrLn ""

  -- Force test data before benchmarking
  smallInt     `deepseq` pure ()
  smallString  `deepseq` pure ()
  mediumDict   `deepseq` pure ()
  bigNode      `deepseq` pure ()

  defaultMain
    [ bgroup "Encoding"
      [ bgroup "smallInt"
        [ bench "binary"             $ nf Binary.encodePs   smallInt
        , bench "cereal"             $ nf Cereal.encodePs   smallInt
        , bench "persist"            $ nf Persist.encodePs  smallInt
        , bench "bytebuild+bytesmith" $ nf BBS.encodePs    smallInt
        , bench "flatparse+BSB"      $ nf FlatBSB.encodePs smallInt
        ]
      , bgroup "smallString"
        [ bench "binary"             $ nf Binary.encodePs   smallString
        , bench "cereal"             $ nf Cereal.encodePs   smallString
        , bench "persist"            $ nf Persist.encodePs  smallString
        , bench "bytebuild+bytesmith" $ nf BBS.encodePs    smallString
        , bench "flatparse+BSB"      $ nf FlatBSB.encodePs smallString
        ]
      , bgroup "mediumDict"
        [ bench "binary"             $ nf Binary.encodePs   mediumDict
        , bench "cereal"             $ nf Cereal.encodePs   mediumDict
        , bench "persist"            $ nf Persist.encodePs  mediumDict
        , bench "bytebuild+bytesmith" $ nf BBS.encodePs    mediumDict
        , bench "flatparse+BSB"      $ nf FlatBSB.encodePs mediumDict
        ]
      , bgroup "bigNode"
        [ bench "binary"             $ nf Binary.encodePs   bigNode
        , bench "cereal"             $ nf Cereal.encodePs   bigNode
        , bench "persist"            $ nf Persist.encodePs  bigNode
        , bench "bytebuild+bytesmith" $ nf BBS.encodePs    bigNode
        , bench "flatparse+BSB"      $ nf FlatBSB.encodePs bigNode
        ]
      ]
    , bgroup "Decoding"
      [ bgroup "smallInt"
        [ bench "binary"             $ nf Binary.decodePs   smallIntBytes
        , bench "cereal"             $ nf Cereal.decodePs   smallIntBytes
        , bench "persist"            $ nf Persist.decodePs  smallIntBytes
        , bench "bytebuild+bytesmith" $ nf BBS.decodePs    smallIntBytes
        , bench "flatparse+BSB"      $ nf FlatBSB.decodePs smallIntBytes
        ]
      , bgroup "smallString"
        [ bench "binary"             $ nf Binary.decodePs   smallStringBytes
        , bench "cereal"             $ nf Cereal.decodePs   smallStringBytes
        , bench "persist"            $ nf Persist.decodePs  smallStringBytes
        , bench "bytebuild+bytesmith" $ nf BBS.decodePs    smallStringBytes
        , bench "flatparse+BSB"      $ nf FlatBSB.decodePs smallStringBytes
        ]
      , bgroup "mediumDict"
        [ bench "binary"             $ nf Binary.decodePs   mediumDictBytes
        , bench "cereal"             $ nf Cereal.decodePs   mediumDictBytes
        , bench "persist"            $ nf Persist.decodePs  mediumDictBytes
        , bench "bytebuild+bytesmith" $ nf BBS.decodePs    mediumDictBytes
        , bench "flatparse+BSB"      $ nf FlatBSB.decodePs mediumDictBytes
        ]
      , bgroup "bigNode"
        [ bench "binary"             $ nf Binary.decodePs   bigNodeBytes
        , bench "cereal"             $ nf Cereal.decodePs   bigNodeBytes
        , bench "persist"            $ nf Persist.decodePs  bigNodeBytes
        , bench "bytebuild+bytesmith" $ nf BBS.decodePs    bigNodeBytes
        , bench "flatparse+BSB"      $ nf FlatBSB.decodePs bigNodeBytes
        ]
      ]
    ]

-- | Check that a backend round-trips all test values correctly
checkBackend :: String
             -> (Ps -> BS.ByteString)
             -> (BS.ByteString -> Either String Ps)
             -> IO ()
checkBackend name encode decode = do
  check "smallInt"    smallInt    smallIntBytes
  check "smallString" smallString smallStringBytes
  check "mediumDict"  mediumDict  mediumDictBytes
  check "bigNode"     bigNode     bigNodeBytes
  putStrLn $ "  " ++ name ++ ": OK"
  where
    check label ps bytes = do
      -- Decode baseline bytes with this backend
      case decode bytes of
        Left err -> error $ name ++ "/" ++ label ++ " decode failed: " ++ err
        Right decoded
          | decoded /= ps -> error $ name ++ "/" ++ label ++ " decode mismatch"
          | otherwise     -> pure ()
      -- Encode with this backend and decode back
      case decode (encode ps) of
        Left err -> error $ name ++ "/" ++ label ++ " round-trip decode failed: " ++ err
        Right decoded
          | decoded /= ps -> error $ name ++ "/" ++ label ++ " round-trip mismatch"
          | otherwise     -> pure ()
