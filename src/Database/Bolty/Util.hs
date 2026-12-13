-- | Internal utility helpers. Not part of the public API.
module Database.Bolty.Util
  ( chunksOfBSL
  , whenInvalid
  , ensureQueryPrefix
  , showDecimal
  , showHexWord8
  , showHexWord32
  ) where

import           Data.Bits                  (shiftR, (.&.))
import qualified Data.ByteString.Lazy       as BSL
import           Data.Char                  (isSpace)
import           Data.Int                   (Int64)
import           Data.List                  (unfoldr)
import qualified Data.Text                  as T
import qualified Data.Text.Lazy             as TL
import qualified Data.Text.Lazy.Builder     as TLB
import qualified Data.Text.Lazy.Builder.Int as TLBI
import           Data.Word                  (Word32, Word8)
import           GHC.Stack                  (HasCallStack)
import qualified Validation                 as V


-- | Split a lazy t'Data.ByteString.Lazy.ByteString' into chunks of at most @n@ bytes.
chunksOfBSL :: HasCallStack => Int64 -> BSL.ByteString -> [BSL.ByteString]
chunksOfBSL i _ | i <= 0 = error $ "chunksOfBSL: chunk size must be positive, got " ++ show i
chunksOfBSL i xs = unfoldr (\b -> if BSL.null b then Nothing else Just (BSL.splitAt i b)) xs

-- | Return 'Validation.Failure' with the given error when the condition is 'True',
-- otherwise 'Validation.Success'.
whenInvalid :: a -> Bool -> T.Text -> V.Validation [T.Text] a
whenInvalid x invalid err =
  if invalid
    then V.Failure [err]
    else V.Success x

-- | Ensure a Cypher query begins with the given keyword prefix (such as
-- @\"EXPLAIN\"@ or @\"PROFILE\"@) without doubling the prefix when the query
-- already starts with it (case-insensitively, ignoring leading whitespace).
ensureQueryPrefix :: T.Text -> T.Text -> T.Text
ensureQueryPrefix kw cypher =
  let trimmed  = T.stripStart cypher
      (hd, tl) = T.splitAt (T.length kw) trimmed
  in if T.toCaseFold hd == T.toCaseFold kw && maybe False (isSpace . fst) (T.uncons tl)
       then cypher
       else kw <> " " <> cypher

-- | Format an integral value in base 10 directly to strict t'Data.Text.Text'
-- without allocating an intermediate 'String'.
showDecimal :: Integral a => a -> T.Text
showDecimal = TL.toStrict . TLB.toLazyText . TLBI.decimal
{-# INLINE showDecimal #-}

-- | Format a byte as @0xNN@ (two uppercase hex digits).
showHexWord8 :: Word8 -> T.Text
showHexWord8 b = TL.toStrict $ TLB.toLazyText $
  "0x" <> hexNibble (b `shiftR` 4) <> hexNibble (b .&. 0x0F)

-- | Format a 32-bit word as @0xNNNNNNNN@ (eight uppercase hex digits).
showHexWord32 :: Word32 -> T.Text
showHexWord32 w = TL.toStrict $ TLB.toLazyText $
  "0x"
    <> hexNibble (fromIntegral ((w `shiftR` 28) .&. 0x0F))
    <> hexNibble (fromIntegral ((w `shiftR` 24) .&. 0x0F))
    <> hexNibble (fromIntegral ((w `shiftR` 20) .&. 0x0F))
    <> hexNibble (fromIntegral ((w `shiftR` 16) .&. 0x0F))
    <> hexNibble (fromIntegral ((w `shiftR` 12) .&. 0x0F))
    <> hexNibble (fromIntegral ((w `shiftR` 8) .&. 0x0F))
    <> hexNibble (fromIntegral ((w `shiftR` 4) .&. 0x0F))
    <> hexNibble (fromIntegral (w .&. 0x0F))

hexNibble :: Word8 -> TLB.Builder
hexNibble n
  | n < 10    = TLB.singleton (toEnum (fromEnum '0' + fromIntegral n))
  | otherwise = TLB.singleton (toEnum (fromEnum 'A' + fromIntegral (n - 10)))
