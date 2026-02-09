{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE BangPatterns #-}

module PackStream.Backend.BytebuildBytesmith
  ( encodePs
  , decodePs
  ) where

import           Control.Monad (replicateM)
import           Data.Bits ((.&.), (.|.))
import qualified Data.ByteString as BS
import qualified Data.Bytes as Bytes
import qualified Data.Bytes.Builder as BB
import qualified Data.Bytes.Chunks as Chunks
import qualified Data.Bytes.Parser as BP
import qualified Data.Bytes.Parser.BigEndian as BPB
import qualified Data.HashMap.Lazy as H
import           Data.Int
import           Data.IntCast (intCast, intCastIso, intCastMaybe)
import qualified Data.Text as T
import qualified Data.Text.Encoding as T
import qualified Data.Vector as V
import           Data.Word
import           GHC.Float (castDoubleToWord64, castWord64ToDouble)

import           Data.PackStream.Ps (Ps (..))
import           Data.PackStream.Integer (PSInteger, toPSInteger, FromPSInteger (..))
import           Data.PackStream.Tags

-- | Encode via bytebuild
encodePs :: Ps -> BS.ByteString
encodePs ps = Chunks.concatByteString $ BB.run 256 (buildPs ps)

-- | Decode via bytesmith
decodePs :: BS.ByteString -> Either String Ps
decodePs bs =
  case BP.parseBytesEither (parsePs <* BP.endOfInput ()) (Bytes.fromByteString bs) of
    Right ps -> Right ps
    Left e   -> Left (show e)

-- Encoder --

buildPs :: Ps -> BB.Builder
buildPs = \case
  PsNull         -> BB.word8 TAG_Null
  PsBoolean    b -> BB.word8 (if b then TAG_true else TAG_false)
  PsInteger    n -> buildPSInteger n
  PsFloat      d -> BB.word8 TAG_Float <> BB.word64BE (castDoubleToWord64 d)
  PsString     t -> buildString t
  PsBytes      b -> buildBytesBs b
  PsList       a -> buildList a
  PsDictionary m -> buildDictionary m
  PsStructure t fs ->
    let nfields = V.length fs
    in BB.word8 (0xB0 .|. fromIntegral nfields) <> BB.word8 t <> V.foldMap buildPs fs

psIntegerToInt64 :: PSInteger -> Int64
psIntegerToInt64 n = case fromPSInteger n of
  Just i  -> i
  Nothing -> error "psIntegerToInt64: impossible"

buildPSInteger :: PSInteger -> BB.Builder
buildPSInteger n = let i = psIntegerToInt64 n in
  if | i >= -16 && i <= 127                -> BB.word8 (intCastIso (fromIntegral i :: Int8))
     | i >= -0x80 && i < 0x80             -> BB.word8 TAG_INT_8  <> BB.word8 (intCastIso (fromIntegral i :: Int8))
     | i >= -0x8000 && i < 0x8000         -> BB.word8 TAG_INT_16 <> BB.word16BE (intCastIso (fromIntegral i :: Int16))
     | i >= -0x80000000 && i < 0x80000000 -> BB.word8 TAG_INT_32 <> BB.word32BE (intCastIso (fromIntegral i :: Int32))
     | otherwise                           -> BB.word8 TAG_INT_64 <> BB.word64BE (intCastIso i)

buildString :: T.Text -> BB.Builder
buildString t =
  let bs = T.encodeUtf8 t
      len = BS.length bs
  in case toSize len of
    Nothing -> error "buildString: data exceeds 2^32-1"
    Just sz ->
      (if | sz <= 15     -> BB.word8 (TAG_STRING_SHORT .|. fromIntegral sz)
          | sz < 0x100   -> BB.word8 TAG_STRING_8  <> BB.word8    (fromIntegral sz)
          | sz < 0x10000 -> BB.word8 TAG_STRING_16 <> BB.word16BE (fromIntegral sz)
          | otherwise     -> BB.word8 TAG_STRING_32 <> BB.word32BE sz)
      <> BB.copy (Bytes.fromByteString bs)

buildBytesBs :: BS.ByteString -> BB.Builder
buildBytesBs bs =
  let len = BS.length bs
  in case toSize len of
    Nothing -> error "buildBytes: data exceeds 2^32-1"
    Just sz ->
      (if | sz < 0x100   -> BB.word8 TAG_BYTE_ARRAY_8  <> BB.word8    (fromIntegral sz)
          | sz < 0x10000 -> BB.word8 TAG_BYTE_ARRAY_16 <> BB.word16BE (fromIntegral sz)
          | otherwise     -> BB.word8 TAG_BYTE_ARRAY_32 <> BB.word32BE sz)
      <> BB.copy (Bytes.fromByteString bs)

buildList :: V.Vector Ps -> BB.Builder
buildList xs =
  let len = V.length xs
  in case toSize len of
    Nothing -> error "buildList: data exceeds 2^32-1"
    Just sz ->
      (if | sz <= 15     -> BB.word8 (TAG_LIST_SHORT .|. fromIntegral sz)
          | sz < 0x100   -> BB.word8 TAG_LIST_8  <> BB.word8    (fromIntegral sz)
          | sz < 0x10000 -> BB.word8 TAG_LIST_16 <> BB.word16BE (fromIntegral sz)
          | otherwise     -> BB.word8 TAG_LIST_32 <> BB.word32BE sz)
      <> V.foldMap buildPs xs

buildDictionary :: H.HashMap T.Text Ps -> BB.Builder
buildDictionary xs =
  let len = H.size xs
  in case toSize len of
    Nothing -> error "buildDictionary: data exceeds 2^32-1"
    Just sz ->
      (if | sz <= 15     -> BB.word8 (TAG_DICTIONARY_SHORT .|. fromIntegral sz)
          | sz < 0x100   -> BB.word8 TAG_DICTIONARY_8  <> BB.word8    (fromIntegral sz)
          | sz < 0x10000 -> BB.word8 TAG_DICTIONARY_16 <> BB.word16BE (fromIntegral sz)
          | otherwise     -> BB.word8 TAG_DICTIONARY_32 <> BB.word32BE sz)
      <> foldMap (\(k, v) -> buildString k <> buildPs v) (H.toList xs)

toSize :: Int -> Maybe Word32
toSize = intCastMaybe

-- Decoder --

parsePs :: BP.Parser () s Ps
parsePs = do
  tag <- BP.any ()
  tryNull tag (const PsNull) $
    tryBoolean    tag PsBoolean $
    tryPSInteger  tag PsInteger $
    tryFloat      tag PsFloat $
    tryString     tag PsString $
    tryBytes      tag PsBytes $
    tryList       tag PsList $
    tryDictionary tag PsDictionary $
    tryStructure  tag (uncurry PsStructure) $
    BP.fail ()

{-# INLINE tryNull #-}
tryNull :: Word8 -> (() -> a) -> BP.Parser () s a -> BP.Parser () s a
tryNull tag f cont = case tag of
  TAG_Null -> pure $! f ()
  _        -> cont

{-# INLINE tryBoolean #-}
tryBoolean :: Word8 -> (Bool -> a) -> BP.Parser () s a -> BP.Parser () s a
tryBoolean tag f cont = case tag of
  TAG_false -> pure $! f False
  TAG_true  -> pure $! f True
  _         -> cont

{-# INLINE tryFloat #-}
tryFloat :: Word8 -> (Double -> a) -> BP.Parser () s a -> BP.Parser () s a
tryFloat tag f cont = case tag of
  TAG_Float -> do
    w <- BPB.word64 ()
    pure $! f (castWord64ToDouble w)
  _         -> cont

{-# INLINE tryPSInteger #-}
tryPSInteger :: Word8 -> (PSInteger -> a) -> BP.Parser () s a -> BP.Parser () s a
tryPSInteger tag' f cont = case tag' of
  c | is_TAG_TINY_INT c -> pure $! f $! toPSInteger (intCastIso c :: Int8)
  TAG_INT_8           -> do { w <- BP.any (); pure $! f $! toPSInteger (intCastIso w :: Int8) }
  TAG_INT_16          -> do { w <- BPB.word16 (); pure $! f $! toPSInteger (intCastIso w :: Int16) }
  TAG_INT_32          -> do { w <- BPB.word32 (); pure $! f $! toPSInteger (intCastIso w :: Int32) }
  TAG_INT_64          -> do { w <- BPB.word64 (); pure $! f $! toPSInteger (intCastIso w :: Int64) }
  _                   -> cont

{-# INLINE tryString #-}
tryString :: Word8 -> (T.Text -> a) -> BP.Parser () s a -> BP.Parser () s a
tryString tag f cont = case tag of
    t | Just sz <- is_TAG_STRING_SHORT t -> cont' sz
    TAG_STRING_8                         -> cont' . intCast =<< BP.any ()
    TAG_STRING_16                        -> cont' . intCast =<< BPB.word16 ()
    TAG_STRING_32                        -> cont' =<< BPB.word32 ()
    _                                    -> cont
  where
    cont' len = do
      len' <- fromSizeM len
      bytes <- BP.take () len'
      let bs = Bytes.toByteString bytes
      case T.decodeUtf8' bs of
        Left _  -> BP.fail ()
        Right v -> pure $! f v

{-# INLINE tryBytes #-}
tryBytes :: Word8 -> (BS.ByteString -> a) -> BP.Parser () s a -> BP.Parser () s a
tryBytes tag f cont = case tag of
    TAG_BYTE_ARRAY_8  -> cont' . intCast =<< BP.any ()
    TAG_BYTE_ARRAY_16 -> cont' . intCast =<< BPB.word16 ()
    TAG_BYTE_ARRAY_32 -> cont' =<< BPB.word32 ()
    _                 -> cont
  where
    cont' len = do
      len' <- fromSizeM len
      f . Bytes.toByteString <$> BP.take () len'

{-# INLINE tryList #-}
tryList :: Word8 -> (V.Vector Ps -> a) -> BP.Parser () s a -> BP.Parser () s a
tryList tag f cont = case tag of
    t | Just sz <- is_TAG_LIST_SHORT t -> cont' sz
    TAG_LIST_8                         -> cont' . intCast =<< BP.any ()
    TAG_LIST_16                        -> cont' . intCast =<< BPB.word16 ()
    TAG_LIST_32                        -> cont' =<< BPB.word32 ()
    _                                  -> cont
  where
    cont' len = do
      len' <- fromSizeM len
      f <$> V.replicateM len' parsePs

{-# INLINE tryDictionary #-}
tryDictionary :: Word8 -> (H.HashMap T.Text Ps -> a) -> BP.Parser () s a -> BP.Parser () s a
tryDictionary tag f cont = case tag of
    t | Just sz <- is_TAG_DICTIONARY_SHORT t -> cont' sz
    TAG_DICTIONARY_8                         -> cont' . intCast =<< BP.any ()
    TAG_DICTIONARY_16                        -> cont' . intCast =<< BPB.word16 ()
    TAG_DICTIONARY_32                        -> cont' =<< BPB.word32 ()
    _                                        -> cont
  where
    cont' len = do
      len' <- fromSizeM len
      fmap (f . H.fromList) $ replicateM len' ((,) <$> parseString <*> parsePs)

parseString :: BP.Parser () s T.Text
parseString = do
  tag <- BP.any ()
  tryString tag id (BP.fail ())

{-# INLINE tryStructure #-}
tryStructure :: Word8 -> ((Word8, V.Vector Ps) -> a) -> BP.Parser () s a -> BP.Parser () s a
tryStructure tag f cont = case is_TAG_STRUCTURE tag of
  Just nfields -> do
    structTag <- BP.any ()
    nfields' <- fromSizeM nfields
    fields <- V.replicateM nfields' parsePs
    pure $! f (structTag, fields)
  Nothing -> cont

fromSizeM :: Word32 -> BP.Parser () s Int
fromSizeM sz = case intCastMaybe sz of
  Just i  -> pure i
  Nothing -> BP.fail ()
