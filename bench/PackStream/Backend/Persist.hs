{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE MultiWayIf #-}
{-# LANGUAGE PatternSynonyms #-}

module PackStream.Backend.Persist
  ( encodePs
  , decodePs
  ) where

import           Control.Monad (replicateM)
import           Data.Bits ((.&.), (.|.))
import qualified Data.ByteString as BS
import           Data.Int
import           Data.IntCast (intCast, intCastIso, intCastMaybe)
import qualified Data.HashMap.Lazy as H
import qualified Data.Text as T
import qualified Data.Text.Encoding as T
import qualified Data.Vector as V
import           Data.Word
import           GHC.Float (castDoubleToWord64, castWord64ToDouble)

import           Data.Persist (Put, Get, Persist (put, get), putByteString, getByteString, putBE, getBE, runPut)
import           Data.Persist.Internal (runGet)

import           Data.PackStream.Ps (Ps (..))
import           Data.PackStream.Integer (PSInteger, toPSInteger, FromPSInteger (..))
import           Data.PackStream.Tags

encodePs :: Ps -> BS.ByteString
encodePs = runPut . putPsV

decodePs :: BS.ByteString -> Either String Ps
decodePs = runGet getPs

-- Encoder --

putPsV :: Ps -> Put ()
putPsV = \case
  PsNull         -> putNull
  PsBoolean    b -> putBoolean b
  PsInteger    n -> putPSInteger n
  PsFloat      d -> putFloat d
  PsString     t -> putString t
  PsBytes      b -> putBytes b
  PsList       a -> putList a
  PsDictionary m -> putDictionary m
  PsStructure t fs -> do
    let nfields = V.length fs
    putWord8 (0xB0 .|. fromIntegral nfields)
    putWord8 t
    V.mapM_ putPsV fs

putNull :: Put ()
putNull = putWord8 TAG_Null

putBoolean :: Bool -> Put ()
putBoolean False = putWord8 TAG_false
putBoolean True  = putWord8 TAG_true

putFloat :: Double -> Put ()
putFloat d = putWord8 TAG_Float >> putWord64BE (castDoubleToWord64 d)

psIntegerToInt64 :: PSInteger -> Int64
psIntegerToInt64 n = case fromPSInteger n of
  Just i  -> i
  Nothing -> error "psIntegerToInt64: impossible"

putPSInteger :: PSInteger -> Put ()
putPSInteger n = let i = psIntegerToInt64 n in
  if | i >= -16 && i <= 127                -> putWord8 (intCastIso (fromIntegral i :: Int8))
     | i >= -0x80 && i < 0x80             -> putWord8 TAG_INT_8  >> putWord8 (intCastIso (fromIntegral i :: Int8))
     | i >= -0x8000 && i < 0x8000         -> putWord8 TAG_INT_16 >> putWord16BE (intCastIso (fromIntegral i :: Int16))
     | i >= -0x80000000 && i < 0x80000000 -> putWord8 TAG_INT_32 >> putWord32BE (intCastIso (fromIntegral i :: Int32))
     | otherwise                           -> putWord8 TAG_INT_64 >> putWord64BE (intCastIso i)

putWord8 :: Word8 -> Put ()
putWord8 = put

putWord16BE :: Word16 -> Put ()
putWord16BE = putBE

putWord32BE :: Word32 -> Put ()
putWord32BE = putBE

putWord64BE :: Word64 -> Put ()
putWord64BE = putBE

putString :: T.Text -> Put ()
putString t = do
  let bs = T.encodeUtf8 t
      len = BS.length bs
  case toSize len of
    Nothing -> error "putString: data exceeds 2^32-1"
    Just sz -> do
      if | sz <= 15     -> putWord8 (TAG_STRING_SHORT .|. fromIntegral sz)
         | sz < 0x100   -> putWord8 TAG_STRING_8  >> putWord8    (fromIntegral sz)
         | sz < 0x10000 -> putWord8 TAG_STRING_16 >> putWord16BE (fromIntegral sz)
         | otherwise     -> putWord8 TAG_STRING_32 >> putWord32BE sz
  putByteString bs

putBytes :: BS.ByteString -> Put ()
putBytes bs = do
  let len = BS.length bs
  case toSize len of
    Nothing -> error "putBytes: data exceeds 2^32-1"
    Just sz -> do
      if | sz < 0x100   -> putWord8 TAG_BYTE_ARRAY_8  >> putWord8    (fromIntegral sz)
         | sz < 0x10000 -> putWord8 TAG_BYTE_ARRAY_16 >> putWord16BE (fromIntegral sz)
         | otherwise     -> putWord8 TAG_BYTE_ARRAY_32 >> putWord32BE sz
  putByteString bs

putList :: V.Vector Ps -> Put ()
putList xs = do
  let len = V.length xs
  case toSize len of
    Nothing -> error "putList: data exceeds 2^32-1"
    Just sz -> do
      if | sz <= 15     -> putWord8 (TAG_LIST_SHORT .|. fromIntegral sz)
         | sz < 0x100   -> putWord8 TAG_LIST_8  >> putWord8    (fromIntegral sz)
         | sz < 0x10000 -> putWord8 TAG_LIST_16 >> putWord16BE (fromIntegral sz)
         | otherwise     -> putWord8 TAG_LIST_32 >> putWord32BE sz
  V.mapM_ putPsV xs

putDictionary :: H.HashMap T.Text Ps -> Put ()
putDictionary xs = do
  let len = H.size xs
  case toSize len of
    Nothing -> error "putDictionary: data exceeds 2^32-1"
    Just sz -> do
      if | sz <= 15     -> putWord8 (TAG_DICTIONARY_SHORT .|. fromIntegral sz)
         | sz < 0x100   -> putWord8 TAG_DICTIONARY_8  >> putWord8    (fromIntegral sz)
         | sz < 0x10000 -> putWord8 TAG_DICTIONARY_16 >> putWord16BE (fromIntegral sz)
         | otherwise     -> putWord8 TAG_DICTIONARY_32 >> putWord32BE sz
  mapM_ (\(a, b) -> putString a >> putPsV b) $ H.toList xs

toSize :: Int -> Maybe Word32
toSize = intCastMaybe

-- Decoder --

getPs :: Get Ps
getPs = do
  tag <- getWord8'
  tryNull tag (const PsNull) $
    tryBoolean'   tag PsBoolean $
    tryPSInteger  tag PsInteger $
    tryFloat'     tag PsFloat $
    tryString'    tag PsString $
    tryBytes'     tag PsBytes $
    tryList'      tag PsList $
    tryDictionary' tag PsDictionary $
    tryStructure'  tag (uncurry PsStructure) $
    fail ("getPs: unknown tag " ++ show tag)

getWord8' :: Get Word8
getWord8' = get

getWord16BE :: Get Word16
getWord16BE = getBE

getWord32BE :: Get Word32
getWord32BE = getBE

getWord64BE :: Get Word64
getWord64BE = getBE

{-# INLINE tryNull #-}
tryNull :: Word8 -> (() -> a) -> Get a -> Get a
tryNull tag f cont = case tag of
  TAG_Null -> pure $! f ()
  _        -> cont

{-# INLINE tryBoolean' #-}
tryBoolean' :: Word8 -> (Bool -> a) -> Get a -> Get a
tryBoolean' tag f cont = case tag of
  TAG_false -> pure $! f False
  TAG_true  -> pure $! f True
  _         -> cont

{-# INLINE tryFloat' #-}
tryFloat' :: Word8 -> (Double -> a) -> Get a -> Get a
tryFloat' tag f cont = case tag of
  TAG_Float -> do
    w <- getWord64BE
    pure $! f (castWord64ToDouble w)
  _         -> cont

{-# INLINE tryPSInteger #-}
tryPSInteger :: Word8 -> (PSInteger -> a) -> Get a -> Get a
tryPSInteger tag' f cont = case tag' of
  c | is_TAG_TINY_INT c -> pure $! f $! toPSInteger (intCastIso c :: Int8)
  TAG_INT_8           -> do { w <- getWord8'; pure $! f $! toPSInteger (intCastIso w :: Int8) }
  TAG_INT_16          -> do { w <- getWord16BE; pure $! f $! toPSInteger (intCastIso w :: Int16) }
  TAG_INT_32          -> do { w <- getWord32BE; pure $! f $! toPSInteger (intCastIso w :: Int32) }
  TAG_INT_64          -> do { w <- getWord64BE; pure $! f $! toPSInteger (intCastIso w :: Int64) }
  _                   -> cont

{-# INLINE tryString' #-}
tryString' :: Word8 -> (T.Text -> a) -> Get a -> Get a
tryString' tag f cont = case tag of
    t | Just sz <- is_TAG_STRING_SHORT t -> cont' sz
    TAG_STRING_8                         -> cont' . intCast =<< getWord8'
    TAG_STRING_16                        -> cont' . intCast =<< getWord16BE
    TAG_STRING_32                        -> cont' =<< getWord32BE
    _                                    -> cont
  where
    cont' len = do
      len' <- fromSizeM "tryString" len
      bs <- getByteString len'
      case T.decodeUtf8' bs of
        Left _  -> fail "tryString: invalid UTF-8 encoding"
        Right v -> pure $! f v

{-# INLINE tryBytes' #-}
tryBytes' :: Word8 -> (BS.ByteString -> a) -> Get a -> Get a
tryBytes' tag f cont = case tag of
    TAG_BYTE_ARRAY_8  -> cont' . intCast =<< getWord8'
    TAG_BYTE_ARRAY_16 -> cont' . intCast =<< getWord16BE
    TAG_BYTE_ARRAY_32 -> cont' =<< getWord32BE
    _                 -> cont
  where
    cont' len = do
      len' <- fromSizeM "tryBytes" len
      f <$> getByteString len'

{-# INLINE tryList' #-}
tryList' :: Word8 -> (V.Vector Ps -> a) -> Get a -> Get a
tryList' tag f cont = case tag of
    t | Just sz <- is_TAG_LIST_SHORT t -> cont' sz
    TAG_LIST_8                         -> cont' . intCast =<< getWord8'
    TAG_LIST_16                        -> cont' . intCast =<< getWord16BE
    TAG_LIST_32                        -> cont' =<< getWord32BE
    _                                  -> cont
  where
    cont' len = do
      len' <- fromSizeM "tryList" len
      f <$> V.replicateM len' getPs

{-# INLINE tryDictionary' #-}
tryDictionary' :: Word8 -> (H.HashMap T.Text Ps -> a) -> Get a -> Get a
tryDictionary' tag f cont = case tag of
    t | Just sz <- is_TAG_DICTIONARY_SHORT t -> cont' sz
    TAG_DICTIONARY_8                         -> cont' . intCast =<< getWord8'
    TAG_DICTIONARY_16                        -> cont' . intCast =<< getWord16BE
    TAG_DICTIONARY_32                        -> cont' =<< getWord32BE
    _                                        -> cont
  where
    cont' len = do
      len' <- fromSizeM "tryDictionary" len
      fmap (f . H.fromList) $ replicateM len' ((,) <$> getStringValue <*> getPs)

getStringValue :: Get T.Text
getStringValue = do
  tag <- getWord8'
  tryString' tag id (fail "expected string")

{-# INLINE tryStructure' #-}
tryStructure' :: Word8 -> ((Word8, V.Vector Ps) -> a) -> Get a -> Get a
tryStructure' tag f cont = case is_TAG_STRUCTURE tag of
  Just nfields -> do
    structTag <- getWord8'
    nfields' <- fromSizeM "tryStructure" nfields
    fields <- V.replicateM nfields' getPs
    pure $! f (structTag, fields)
  Nothing -> cont

fromSizeM :: String -> Word32 -> Get Int
fromSizeM label sz = case intCastMaybe sz of
  Just i  -> pure i
  Nothing -> fail (label ++ ": size exceeds Int capacity")
