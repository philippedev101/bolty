{-# LANGUAGE OverloadedStrings #-}

module PackStream.Arbitrary
  ( generateTestCases
  ) where

import           Data.Int (Int64)
import qualified Data.ByteString       as BS
import qualified Data.HashMap.Lazy     as H
import qualified Data.Text             as T
import qualified Data.Vector           as V
import           Data.Word (Word8)

import           Data.PackStream.Ps      (Ps (..))
import           Data.PackStream.Integer (toPSInteger)

import           Test.QuickCheck         (Gen, choose, elements, frequency,
                                          oneof, resize, sized, vectorOf)
import           Test.QuickCheck.Gen    (unGen)
import           Test.QuickCheck.Random (mkQCGen)

-- | Arbitrary Ps generator, using 'sized' for depth control.
arbitraryPs :: Gen Ps
arbitraryPs = sized go
  where
    go :: Int -> Gen Ps
    go n
      | n <= 0    = leaf
      | otherwise = frequency
          [ (4, leaf)
          , (1, genList n)
          , (1, genDict n)
          , (1, genStruct n)
          ]

    leaf :: Gen Ps
    leaf = oneof
      [ pure PsNull
      , PsBoolean <$> elements [True, False]
      , PsInteger . toPSInteger <$> (choose (-1000, 1000) :: Gen Int64)
      , PsFloat <$> choose (-1e6, 1e6)
      , PsBytes <$> genBytes
      , PsString <$> genText
      ]

    genBytes :: Gen BS.ByteString
    genBytes = do
      len <- choose (0, 50)
      BS.pack <$> vectorOf len (choose (0, 255) :: Gen Word8)

    genText :: Gen T.Text
    genText = do
      len <- choose (0, 30)
      T.pack <$> vectorOf len (elements (['a'..'z'] ++ ['0'..'9']))

    genList :: Int -> Gen Ps
    genList n = do
      len <- choose (1, 4)
      PsList . V.fromList <$> vectorOf len (go (n `div` 4))

    genDict :: Int -> Gen Ps
    genDict n = do
      len <- choose (1, 4)
      keys <- vectorOf len genKey
      vals <- vectorOf len (go (n `div` 4))
      pure $ PsDictionary $ H.fromList $ zip keys vals

    genKey :: Gen T.Text
    genKey = do
      len <- choose (1, 10)
      T.pack <$> vectorOf len (elements ['a'..'z'])

    genStruct :: Int -> Gen Ps
    genStruct n = do
      -- Structure tags 0x00-0x7F (valid range)
      t <- choose (0x01, 0x0F)
      numFields <- choose (1, 3)
      fs <- vectorOf numFields (go (n `div` 4))
      pure $ PsStructure t (V.fromList fs)

-- | Generate named test cases deterministically from a seed.
--
-- Produces 20 cases at varying sizes:
--   5 tiny  (size 0-2)
--   5 small (size 3-5)
--   5 medium (size 8-12)
--   5 large  (size 20-30)
generateTestCases :: Int -> [(String, Ps)]
generateTestCases seed =
    concatMap (uncurry genBucket)
      [ ("tiny",   [0, 0, 1, 1, 2])
      , ("small",  [3, 3, 4, 5, 5])
      , ("medium", [8, 8, 10, 10, 12])
      , ("large",  [20, 22, 25, 27, 30])
      ]
  where
    genBucket :: String -> [Int] -> [(String, Ps)]
    genBucket prefix sizes =
      [ ( prefix ++ "_" ++ show (i :: Int)
        , unGen (resize sz arbitraryPs) (mkQCGen (seed + idx)) 30
        )
      | (i, (idx, sz)) <- zip [1..] (zip [0..] sizes)
      ]
