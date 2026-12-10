-- | Internal module. Not part of the public API.
module Database.Bolty.Util
  ( chunksOfBSL
  , encodeStrict
  , whenInvalid
  ) where

import           Data.Int             (Int64)
import           Data.List            (unfoldr)
import           Data.Persist         (HasEndianness, putBE, runPut)
import           GHC.Stack            (HasCallStack)
import qualified Data.ByteString      as BS
import qualified Data.ByteString.Lazy as BSL
import qualified Data.Text            as T
import qualified Validation           as V


-- | Split a lazy t'Data.ByteString.Lazy.ByteString' into chunks of at most @n@ bytes.
chunksOfBSL :: HasCallStack => Int64 -> BSL.ByteString -> [BSL.ByteString]
chunksOfBSL i _ | i <= 0 = error $ "chunksOfBSL: chunk size must be positive, got " ++ show i
chunksOfBSL i xs = unfoldr (\b -> if BSL.null b then Nothing else Just (BSL.splitAt i b)) xs

-- | Encode a value as a big-endian strict t'Data.ByteString.ByteString'.
encodeStrict :: HasEndianness a => a -> BS.ByteString
encodeStrict = runPut . putBE

-- | Return 'Validation.Failure' with the given error when the condition is 'True', otherwise 'Validation.Success'.
whenInvalid :: a -> Bool -> T.Text -> V.Validation [T.Text] a
whenInvalid x invalid err =
  if invalid then
    V.Failure [err]
  else
    V.Success x
