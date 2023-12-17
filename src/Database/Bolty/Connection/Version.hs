{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE DeriveFunctor #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE OverloadedStrings #-}

module Database.Bolty.Connection.Version
  ( boltVersionsToSpec
  , Version(..)
  ) where

import           Database.Bolty.Value.Type hiding (unpack)

import           Control.DeepSeq                 (NFData(..), rwhnf)
import           Control.Exception               (Exception (..), SomeException, handle)
import           Control.Monad.Trans             (MonadTrans (..), MonadIO (..))
import           Control.Monad.Reader            (MonadReader (..), ReaderT)
import           Control.Monad.Except            (MonadError (..), ExceptT (..))

import           Data.Default                    (Default (..))
import           Data.Map.Strict                 (Map)
import           Data.Monoid                     ()
import           Data.Text                       (Text, unpack)
import           Data.Word                       (Word16, Word32)
import           GHC.Stack                       (HasCallStack, callStack, prettyCallStack)
import           Network.Connection              (Connection)
import qualified Data.Aeson as J
import qualified Data.Aeson.Key as J
import Data.Text.Lazy.Encoding as TB
import Data.Foldable (foldl')
import Data.ByteString.Builder (toLazyByteString, word32BE)
import Data.ByteString.Lazy (toStrict)
import qualified Data.ByteString as BS
import Data.Word
import qualified Data.Text as T
import qualified Validation as V
import Data.Maybe
import TextShow
import Data.Bits
import Data.List (sort)
import Data.ByteString.Internal (w2c)



data Version = Version
  { minor :: Word8
  , major :: Word8
  }
  deriving (Eq)

instance Ord Version where
  compare Version{minor = minorA, major = majorA} Version{minor = minorB, major = majorB} =
    let compare_major = compare majorA majorB
    in if compare_major == EQ then
         compare minorA minorB
       else
         compare_major


validateVersion :: Version -> Maybe T.Text
validateVersion Version{minor, major}
  | major < 4 && minor /= 0  = Just "Major versions below 4.0 do not support specifying a minor version"
  | major == 4 && minor > 4  = Just "Bolt protocol version 4 does not have any minor versions higher than 4 (4.4 is the highest minor)"
  | major == 5 && minor == 0 = Just "The driver is not forward compatible beyond Bolt 5.0, please open a github issue."
  | major > 5                = Just "The latest support Bolt major version is 5, please open a github issue for support for later protocols"
  | otherwise                = Nothing

boltVersionsToSpec :: [Version] -> V.Validation [T.Text] [Word32]
boltVersionsToSpec [] = V.Failure ["Specify at least one protocol version"]
boltVersionsToSpec versions =
  let errors :: [(Version, T.Text)]
      errors = catMaybes $ map (\x -> fmap (\e -> (x, e)) $ validateVersion x) versions
      version_error_to_string :: (Version, T.Text) -> T.Text
      version_error_to_string (Version{minor, major}, error) = showt (BS.singleton major) <> "." <> showt (BS.singleton minor) <> ": " <> error
  in if null errors then
        V.Failure $ map version_error_to_string errors
      else
        let words = compactVersions versions
        in if length words > 4 then
             V.Failure ["Could not make a version specification, try specifying less versions"]
           else
             V.Success $ words <> (replicate (4 - (length words)) (0 :: Word32))



word8ToWord32 :: Word8 -> Word8 -> Word8 -> Word8 -> Word32
word8ToWord32 a b c d
    = (fromIntegral a `shiftL` 24)
  .|. (fromIntegral b `shiftL` 16)
  .|. (fromIntegral c `shiftL` 8)
  .|. (fromIntegral d)

-- https://neo4j.com/docs/bolt/current/bolt/handshake/#bolt-version43
-- This feature is a bit tricky. In the example "Example where the client is aware of five Bolt versions; 3, 4.0, 4.1, 4.2 and 4.3, and the server responds with 4.1"
-- If you would have a server 4.2 it wouldn't work because it ignores the "versions below" in the second byte
-- give the example of: 00 03 03 04   00 00 01 04   00 00 00 04   00 00 00 03
-- "00 03 03 04" would be interpreted as "00 00 03 04" and thus there is no match
compactVersions :: [Version] -> [Word32]
compactVersions versions = snd $ foldl' f (Nothing, []) $ reverse $ sort versions
  where versionAndBelowToWord :: (Version, Word8) -> Word32
        versionAndBelowToWord (Version{minor, major}, versions_below) = word8ToWord32 0 versions_below minor major

        f :: (Maybe (Version, Word8), [Word32]) -> Version -> (Maybe (Version, Word8), [Word32])
        f (previous, acc) current@Version{minor = minorCurrent, major = majorCurrent} =
            let supportsVersionCompression = (majorCurrent == 4 && minorCurrent >= 3) || majorCurrent > 4
            in  if not supportsVersionCompression then
                  case previous of
                    Nothing -> (Nothing, acc <> [versionAndBelowToWord (current, 0)])
                    Just p -> (Nothing, acc <> [versionAndBelowToWord p, versionAndBelowToWord (current, 0)])
                else
                  case previous of
                    Just (p@(Version{minor = minorLast, major = majorLast}), versions_below) ->
                      if majorLast == majorCurrent && majorCurrent - 1 - versions_below == minorLast then
                        (Just (p, versions_below + 1), acc)
                      else
                        (Just (current, 0), acc <> [versionAndBelowToWord (p, versions_below)])
                    Nothing -> (Just (current, 0), acc)

