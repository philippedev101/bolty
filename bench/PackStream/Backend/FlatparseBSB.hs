{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE PatternSynonyms #-}
{-# LANGUAGE BangPatterns #-}

module PackStream.Backend.FlatparseBSB
  ( encodePs
  , decodePs
  ) where

import           Control.Monad (replicateM)
import           Data.Bits ((.&.), (.|.), shiftL, shiftR)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Builder as BSB
import qualified Data.ByteString.Lazy as BSL
import qualified Data.HashMap.Lazy as H
import           Data.Int
import           Data.IntCast (intCast, intCastIso, intCastMaybe)
import qualified Data.Text as T
import qualified Data.Text.Encoding as T
import qualified Data.Vector as V
import           Data.Word
import           GHC.Float (castDoubleToWord64, castWord64ToDouble)

import qualified FlatParse.Basic as FP

import           Data.PackStream.Ps (Ps (..))
import           Data.PackStream.Integer (PSInteger, toPSInteger, FromPSInteger (..))
import           Data.PackStream.Tags

-- | Encode via ByteString.Builder
encodePs :: Ps -> BS.ByteString
encodePs = BSL.toStrict . BSB.toLazyByteString . buildPs

-- | Decode via flatparse
decodePs :: BS.ByteString -> Either String Ps
decodePs bs = case FP.runParser parsePs bs of
  FP.OK ps rest
    | BS.null rest -> Right ps
    | otherwise    -> Left "trailing data"
  FP.Fail         -> Left "parse failed"
  FP.Err ()       -> Left "parse error"

-- Encoder --

buildPs :: Ps -> BSB.Builder
buildPs = \case
  PsNull         -> BSB.word8 TAG_Null
  PsBoolean    b -> BSB.word8 (if b then TAG_true else TAG_false)
  PsInteger    n -> buildPSInteger n
  PsFloat      d -> BSB.word8 TAG_Float <> BSB.word64BE (castDoubleToWord64 d)
  PsString     t -> buildString t
  PsBytes      b -> buildBytesBs b
  PsList       a -> buildList a
  PsDictionary m -> buildDictionary m
  PsStructure t fs ->
    let nfields = V.length fs
    in BSB.word8 (0xB0 .|. fromIntegral nfields) <> BSB.word8 t <> V.foldMap buildPs fs

psIntegerToInt64 :: PSInteger -> Int64
psIntegerToInt64 n = case fromPSInteger n of
  Just i  -> i
  Nothing -> error "psIntegerToInt64: impossible"

buildPSInteger :: PSInteger -> BSB.Builder
buildPSInteger n = let i = psIntegerToInt64 n in
  if | i >= -16 && i <= 127                -> BSB.word8 (intCastIso (fromIntegral i :: Int8))
     | i >= -0x80 && i < 0x80             -> BSB.word8 TAG_INT_8  <> BSB.word8 (intCastIso (fromIntegral i :: Int8))
     | i >= -0x8000 && i < 0x8000         -> BSB.word8 TAG_INT_16 <> BSB.word16BE (intCastIso (fromIntegral i :: Int16))
     | i >= -0x80000000 && i < 0x80000000 -> BSB.word8 TAG_INT_32 <> BSB.word32BE (intCastIso (fromIntegral i :: Int32))
     | otherwise                           -> BSB.word8 TAG_INT_64 <> BSB.word64BE (intCastIso i)

buildString :: T.Text -> BSB.Builder
buildString t =
  let bs = T.encodeUtf8 t
      len = BS.length bs
  in case toSize len of
    Nothing -> error "buildString: data exceeds 2^32-1"
    Just sz ->
      (if | sz <= 15     -> BSB.word8 (TAG_STRING_SHORT .|. fromIntegral sz)
          | sz < 0x100   -> BSB.word8 TAG_STRING_8  <> BSB.word8    (fromIntegral sz)
          | sz < 0x10000 -> BSB.word8 TAG_STRING_16 <> BSB.word16BE (fromIntegral sz)
          | otherwise     -> BSB.word8 TAG_STRING_32 <> BSB.word32BE sz)
      <> BSB.byteString bs

buildBytesBs :: BS.ByteString -> BSB.Builder
buildBytesBs bs =
  let len = BS.length bs
  in case toSize len of
    Nothing -> error "buildBytes: data exceeds 2^32-1"
    Just sz ->
      (if | sz < 0x100   -> BSB.word8 TAG_BYTE_ARRAY_8  <> BSB.word8    (fromIntegral sz)
          | sz < 0x10000 -> BSB.word8 TAG_BYTE_ARRAY_16 <> BSB.word16BE (fromIntegral sz)
          | otherwise     -> BSB.word8 TAG_BYTE_ARRAY_32 <> BSB.word32BE sz)
      <> BSB.byteString bs

buildList :: V.Vector Ps -> BSB.Builder
buildList xs =
  let len = V.length xs
  in case toSize len of
    Nothing -> error "buildList: data exceeds 2^32-1"
    Just sz ->
      (if | sz <= 15     -> BSB.word8 (TAG_LIST_SHORT .|. fromIntegral sz)
          | sz < 0x100   -> BSB.word8 TAG_LIST_8  <> BSB.word8    (fromIntegral sz)
          | sz < 0x10000 -> BSB.word8 TAG_LIST_16 <> BSB.word16BE (fromIntegral sz)
          | otherwise     -> BSB.word8 TAG_LIST_32 <> BSB.word32BE sz)
      <> V.foldMap buildPs xs

buildDictionary :: H.HashMap T.Text Ps -> BSB.Builder
buildDictionary xs =
  let len = H.size xs
  in case toSize len of
    Nothing -> error "buildDictionary: data exceeds 2^32-1"
    Just sz ->
      (if | sz <= 15     -> BSB.word8 (TAG_DICTIONARY_SHORT .|. fromIntegral sz)
          | sz < 0x100   -> BSB.word8 TAG_DICTIONARY_8  <> BSB.word8    (fromIntegral sz)
          | sz < 0x10000 -> BSB.word8 TAG_DICTIONARY_16 <> BSB.word16BE (fromIntegral sz)
          | otherwise     -> BSB.word8 TAG_DICTIONARY_32 <> BSB.word32BE sz)
      <> foldMap (\(k, v) -> buildString k <> buildPs v) (H.toList xs)

toSize :: Int -> Maybe Word32
toSize = intCastMaybe

-- Decoder --

type Parser = FP.Parser () -- error type is ()

parsePs :: Parser Ps
parsePs = do
  tag <- FP.anyWord8
  tryNull tag (const PsNull) $
    tryBoolean    tag PsBoolean $
    tryPSInteger  tag PsInteger $
    tryFloat      tag PsFloat $
    tryString     tag PsString $
    tryBytes      tag PsBytes $
    tryList       tag PsList $
    tryDictionary tag PsDictionary $
    tryStructure  tag (uncurry PsStructure) $
    FP.err ()

{-# INLINE tryNull #-}
tryNull :: Word8 -> (() -> a) -> Parser a -> Parser a
tryNull tag f cont = case tag of
  TAG_Null -> pure $! f ()
  _        -> cont

{-# INLINE tryBoolean #-}
tryBoolean :: Word8 -> (Bool -> a) -> Parser a -> Parser a
tryBoolean tag f cont = case tag of
  TAG_false -> pure $! f False
  TAG_true  -> pure $! f True
  _         -> cont

{-# INLINE tryFloat #-}
tryFloat :: Word8 -> (Double -> a) -> Parser a -> Parser a
tryFloat tag f cont = case tag of
  TAG_Float -> do
    w <- anyWord64BE
    pure $! f (castWord64ToDouble w)
  _         -> cont

{-# INLINE tryPSInteger #-}
tryPSInteger :: Word8 -> (PSInteger -> a) -> Parser a -> Parser a
tryPSInteger tag' f cont = case tag' of
  c | is_TAG_TINY_INT c -> pure $! f $! toPSInteger (intCastIso c :: Int8)
  TAG_INT_8           -> do { w <- FP.anyWord8; pure $! f $! toPSInteger (intCastIso w :: Int8) }
  TAG_INT_16          -> do { w <- anyWord16BE; pure $! f $! toPSInteger (intCastIso w :: Int16) }
  TAG_INT_32          -> do { w <- anyWord32BE; pure $! f $! toPSInteger (intCastIso w :: Int32) }
  TAG_INT_64          -> do { w <- anyWord64BE; pure $! f $! toPSInteger (intCastIso w :: Int64) }
  _                   -> cont

-- Manual big-endian reads via shifts (flatparse only provides anyWord8 natively)

anyWord16BE :: Parser Word16
anyWord16BE = do
  a <- FP.anyWord8
  b <- FP.anyWord8
  pure $! fromIntegral a `shiftL` 8 .|. fromIntegral b

anyWord32BE :: Parser Word32
anyWord32BE = do
  a <- FP.anyWord8
  b <- FP.anyWord8
  c <- FP.anyWord8
  d <- FP.anyWord8
  pure $! fromIntegral a `shiftL` 24
      .|. fromIntegral b `shiftL` 16
      .|. fromIntegral c `shiftL`  8
      .|. fromIntegral d

anyWord64BE :: Parser Word64
anyWord64BE = do
  hi <- anyWord32BE
  lo <- anyWord32BE
  pure $! fromIntegral hi `shiftL` 32 .|. fromIntegral lo

{-# INLINE tryString #-}
tryString :: Word8 -> (T.Text -> a) -> Parser a -> Parser a
tryString tag f cont = case tag of
    t | Just sz <- is_TAG_STRING_SHORT t -> cont' sz
    TAG_STRING_8                         -> cont' . intCast =<< FP.anyWord8
    TAG_STRING_16                        -> cont' . intCast =<< anyWord16BE
    TAG_STRING_32                        -> cont' =<< anyWord32BE
    _                                    -> cont
  where
    cont' len = do
      len' <- fromSizeM len
      bs <- FP.take len'
      case T.decodeUtf8' bs of
        Left _  -> FP.err ()
        Right v -> pure $! f v

{-# INLINE tryBytes #-}
tryBytes :: Word8 -> (BS.ByteString -> a) -> Parser a -> Parser a
tryBytes tag f cont = case tag of
    TAG_BYTE_ARRAY_8  -> cont' . intCast =<< FP.anyWord8
    TAG_BYTE_ARRAY_16 -> cont' . intCast =<< anyWord16BE
    TAG_BYTE_ARRAY_32 -> cont' =<< anyWord32BE
    _                 -> cont
  where
    cont' len = do
      len' <- fromSizeM len
      f <$> FP.take len'

{-# INLINE tryList #-}
tryList :: Word8 -> (V.Vector Ps -> a) -> Parser a -> Parser a
tryList tag f cont = case tag of
    t | Just sz <- is_TAG_LIST_SHORT t -> cont' sz
    TAG_LIST_8                         -> cont' . intCast =<< FP.anyWord8
    TAG_LIST_16                        -> cont' . intCast =<< anyWord16BE
    TAG_LIST_32                        -> cont' =<< anyWord32BE
    _                                  -> cont
  where
    cont' len = do
      len' <- fromSizeM len
      f <$> V.replicateM len' parsePs

{-# INLINE tryDictionary #-}
tryDictionary :: Word8 -> (H.HashMap T.Text Ps -> a) -> Parser a -> Parser a
tryDictionary tag f cont = case tag of
    t | Just sz <- is_TAG_DICTIONARY_SHORT t -> cont' sz
    TAG_DICTIONARY_8                         -> cont' . intCast =<< FP.anyWord8
    TAG_DICTIONARY_16                        -> cont' . intCast =<< anyWord16BE
    TAG_DICTIONARY_32                        -> cont' =<< anyWord32BE
    _                                        -> cont
  where
    cont' len = do
      len' <- fromSizeM len
      fmap (f . H.fromList) $ replicateM len' ((,) <$> parseString <*> parsePs)

parseString :: Parser T.Text
parseString = do
  tag <- FP.anyWord8
  tryString tag id (FP.err ())

{-# INLINE tryStructure #-}
tryStructure :: Word8 -> ((Word8, V.Vector Ps) -> a) -> Parser a -> Parser a
tryStructure tag f cont = case is_TAG_STRUCTURE tag of
  Just nfields -> do
    structTag <- FP.anyWord8
    nfields' <- fromSizeM nfields
    fields <- V.replicateM nfields' parsePs
    pure $! f (structTag, fields)
  Nothing -> cont

fromSizeM :: Word32 -> Parser Int
fromSizeM sz = case intCastMaybe sz of
  Just i  -> pure i
  Nothing -> FP.err ()
