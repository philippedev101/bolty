-- | Internal BOLT version negotiation helpers. Public type 'Version' and
-- helpers ('formatVersion', 'decodeVersion', 'encodeVersion') are defined in
-- "Database.Bolty.Version" and re-exported from "Database.Bolty".
module Database.Bolty.Connection.Version
  ( Version(..)
  , formatVersion
  , decodeVersion
  , encodeVersion
  , boltVersionsToSpec
  ) where

import           Data.Bits            (shiftL, (.|.))
import qualified Data.List            as L
import qualified Data.List.NonEmpty   as NE
import           Data.Maybe           (mapMaybe)
import           Data.Ord             (Down(..))
import qualified Data.Text            as T
import           Data.Word            (Word32, Word8)
import qualified Validation           as V

import           Database.Bolty.Version (Version(..), decodeVersion, encodeVersion, formatVersion)


validateVersion :: Version -> Maybe T.Text
validateVersion Version{minor, major}
  | major < 4                = Just "Bolt protocol versions below 4.4 are not supported"
  | major == 4 && minor < 4  = Just "Bolt protocol version 4.4 is the minimum supported minor; 4.0-4.3 are not supported"
  | major == 4 && minor > 4  = Just "Bolt protocol version 4 does not have any minor versions higher than 4 (4.4 is the highest minor)"
  | major == 5 && minor > 4  = Just "The driver supports up to Bolt 5.4"
  | major > 5                = Just "The latest supported Bolt major version is 5, please open a github issue for support for later protocols"
  | otherwise                = Nothing

-- | Validate and compact a list of BOLT versions into a 4-element handshake spec.
boltVersionsToSpec :: [Version] -> V.Validation [T.Text] [Word32]
boltVersionsToSpec [] = V.Failure ["Specify at least one protocol version"]
boltVersionsToSpec versions =
  let errors :: [(Version, T.Text)]
      errors = mapMaybe (\x -> (x,) <$> validateVersion x) versions
      versionErrorToText :: (Version, T.Text) -> T.Text
      versionErrorToText (ver, err) = formatVersion ver <> ": " <> err
  in if not (null errors)
       then V.Failure $ map versionErrorToText errors
       else
         let ws = compactVersions versions
         in if length ws > 4
              then V.Failure ["Could not make a version specification, try specifying less versions"]
              else V.Success $ ws <> replicate (4 - length ws) (0 :: Word32)

word8ToWord32 :: Word8 -> Word8 -> Word8 -> Word8 -> Word32
word8ToWord32 a b c d
    = (fromIntegral a `shiftL` 24)
  .|. (fromIntegral b `shiftL` 16)
  .|. (fromIntegral c `shiftL` 8)
  .|. fromIntegral d

compactVersions :: [Version] -> [Word32]
compactVersions versions =
  let dedupDesc = map NE.head (NE.group (L.sortOn Down versions))
      (trailing, acc) = L.foldl' f (Nothing, []) dedupDesc
  in acc <> maybe [] (\p -> [versionAndBelowToWord p]) trailing
  where
    versionAndBelowToWord :: (Version, Word8) -> Word32
    versionAndBelowToWord (Version{minor, major}, versionsBelow) =
      word8ToWord32 0 versionsBelow minor major

    f :: (Maybe (Version, Word8), [Word32]) -> Version -> (Maybe (Version, Word8), [Word32])
    f (previous, acc) current@Version{minor = minorCurrent, major = majorCurrent} =
      let supportsVersionCompression = (majorCurrent == 4 && minorCurrent >= 3) || majorCurrent > 4
      in if not supportsVersionCompression
           then case previous of
             Nothing -> (Nothing, acc <> [versionAndBelowToWord (current, 0)])
             Just p  -> (Nothing, acc <> [versionAndBelowToWord p, versionAndBelowToWord (current, 0)])
           else case previous of
             Just (p@Version{minor = minorLast, major = majorLast}, versionsBelow) ->
               if majorLast == majorCurrent && minorCurrent == minorLast - versionsBelow - 1
                 then (Just (p, versionsBelow + 1), acc)
                 else (Just (current, 0), acc <> [versionAndBelowToWord (p, versionsBelow)])
             Nothing -> (Just (current, 0), acc)
