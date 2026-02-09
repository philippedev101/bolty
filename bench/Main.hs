{-# LANGUAGE OverloadedStrings #-}

module Main where

import           Control.DeepSeq (deepseq)
import           Criterion.Main
import qualified Data.ByteString as BS
import           Data.Hashable (hash)
import           Data.Time.Clock.POSIX (getPOSIXTime)
import           System.Environment (getArgs, withArgs)

import           Data.PackStream.Ps (Ps)
import           PackStream.TestData
import           PackStream.Arbitrary (generateTestCases)

import qualified PackStream.Backend.Binary           as Binary
import qualified PackStream.Backend.Cereal           as Cereal
import qualified PackStream.Backend.Persist          as Persist
import qualified PackStream.Backend.BytebuildBytesmith as BBS
import qualified PackStream.Backend.FlatparseBSB     as FlatBSB

-- | All backends: (name, encode, decode)
backends :: [(String, Ps -> BS.ByteString, BS.ByteString -> Either String Ps)]
backends =
  [ ("binary",              Binary.encodePs,  Binary.decodePs)
  , ("cereal",              Cereal.encodePs,  Cereal.decodePs)
  , ("persist",             Persist.encodePs, Persist.decodePs)
  , ("bytebuild+bytesmith", BBS.encodePs,    BBS.decodePs)
  , ("flatparse+BSB",       FlatBSB.encodePs, FlatBSB.decodePs)
  ]

-- | Hand-crafted test cases from TestData module
handCrafted :: [(String, Ps)]
handCrafted =
  [ ("smallInt",    smallInt)
  , ("smallString", smallString)
  , ("mediumDict",  mediumDict)
  , ("bigNode",     bigNode)
  ]

main :: IO ()
main = do
  -- Parse --seed N from args, pass the rest to criterion
  allArgs <- getArgs
  (seed, criterionArgs) <- extractSeed allArgs

  -- Generate QC test cases
  let qcCases = generateTestCases seed
      allCases = handCrafted ++ qcCases

  -- Pre-encode all cases with binary baseline
  let allEncoded :: [(String, Ps, BS.ByteString)]
      allEncoded = [ (name, ps, Binary.encodePs ps) | (name, ps) <- allCases ]

  -- Force everything
  allEncoded `deepseq` pure ()

  -- Print metadata
  putStrLn "============================================"
  putStrLn $ "Benchmark seed: " ++ show seed
  putStrLn $ "Test cases: " ++ show (length allEncoded)
  putStrLn "--------------------------------------------"
  mapM_ (\(name, _, bs) ->
    putStrLn $ "  " ++ name ++ " (" ++ show (BS.length bs) ++ " bytes)")
    allEncoded
  putStrLn "============================================"
  putStrLn ""

  -- Correctness checks
  putStrLn "=== Correctness checks ==="
  mapM_ (\(bName, encode, decode) ->
    checkBackend bName encode decode allEncoded)
    backends
  putStrLn "=== All correctness checks passed ==="
  putStrLn ""

  -- Build benchmark groups (pass only criterion args)
  withArgs criterionArgs $ defaultMain
    [ bgroup "Encoding"
      [ bgroup caseName
        [ bench bName $ nf encode ps
        | (bName, encode, _) <- backends
        ]
      | (caseName, ps, _) <- allEncoded
      ]
    , bgroup "Decoding"
      [ bgroup caseName
        [ bench bName $ nf decode bs
        | (bName, _, decode) <- backends
        ]
      | (caseName, _, bs) <- allEncoded
      ]
    ]

-- | Check that a backend round-trips all test values correctly
checkBackend :: String
             -> (Ps -> BS.ByteString)
             -> (BS.ByteString -> Either String Ps)
             -> [(String, Ps, BS.ByteString)]
             -> IO ()
checkBackend name encode decode cases = do
  mapM_ check cases
  putStrLn $ "  " ++ name ++ ": OK"
  where
    check (label, ps, bytes) = do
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

-- | Extract --seed N from args, returning (seed, remaining args).
-- If no --seed given, generates one from current time.
extractSeed :: [String] -> IO (Int, [String])
extractSeed = go []
  where
    go acc ("--seed" : n : rest) = pure (read n, reverse acc ++ rest)
    go acc (x : rest)           = go (x : acc) rest
    go acc []                   = do
      t <- getPOSIXTime
      pure (hash (show t), reverse acc)
