{-# LANGUAGE OverloadedStrings #-}

module Database.Bolty.Util where

import Control.Monad.Indexed
import Data.Int (Int64)
import Data.PackStream
import Data.PackStream.Integer
import Data.PackStream.Ps
import Data.PackStream.Result as PS
import qualified Data.Text as T
import qualified Data.Vector as V
import Data.HashMap.Lazy (HashMap)
import qualified Data.HashMap.Lazy as H
import Data.Int (Int64)
import Control.Exception.Extra (Partial)
import qualified Data.ByteString.Lazy as BSL
import qualified Data.ByteString as BS
import Data.Binary
import qualified Data.Text as T
import qualified Data.Text.Encoding as T
import Data.Binary.Builder
import Data.Binary.Put
import           Control.Monad.Trans           (MonadIO)
import           GHC.Stack                     (HasCallStack)
import Database.Bolty.Connection.Type
import Control.Monad.Except

import Data.ByteString.Builder (toLazyByteString, lazyByteStringHex)
import Data.List.Split (chunksOf)
import Data.Word8 (toUpper)
import qualified Validation as V



-- lookupWithError :: T.Text -> HashMap T.Text v -> T.Text -> PS.Result v
-- lookupWithError key map err =
--   case H.lookup key map of
--     Nothing -> throwError $ WrongMessageFormat err
--     Just val -> pure val


chunksOfBSL :: Partial => Int64 -> BSL.ByteString -> [BSL.ByteString]
chunksOfBSL i xs | i <= 0 = error $ "chunksOf, number must be positive, got " ++ show i
chunksOfBSL i xs = repeatedlyBSL (BSL.splitAt i) xs

chunksOfBS :: Partial => Int -> BS.ByteString -> [BS.ByteString]
chunksOfBS i xs | i <= 0 = error $ "chunksOf, number must be positive, got " ++ show i
chunksOfBS i xs = repeatedlyBS (BS.splitAt i) xs

repeatedlyBSL :: (BSL.ByteString -> (b, BSL.ByteString)) -> BSL.ByteString -> [b]
repeatedlyBSL f bs
    | BSL.null bs = []
    | otherwise   = b : repeatedlyBSL f bs'
  where (b, bs') = f bs

repeatedlyBS :: (BS.ByteString -> (b, BS.ByteString)) -> BS.ByteString -> [b]
repeatedlyBS f bs
    | BS.null bs = []
    | otherwise   = b : repeatedlyBS f bs'
  where (b, bs') = f bs


putTextUtf8 :: T.Text -> Put
putTextUtf8 = putBuilder . T.encodeUtf8Builder

decodeStrict :: Binary a => BS.ByteString -> a
decodeStrict = decode . BSL.fromStrict

encodeStrict :: Binary a => a -> BS.ByteString
encodeStrict = BSL.toStrict . encode


lazyByteStringToHex :: BSL.ByteString -> BS.ByteString
lazyByteStringToHex bs = BS.intercalate " " $ map BS.pack $ Data.List.Split.chunksOf 2 $ map toUpper $ BS.unpack $ BSL.toStrict $ toLazyByteString $ lazyByteStringHex bs


whenInvalid :: a -> Bool -> T.Text -> V.Validation [T.Text] a
whenInvalid x invalid error =
  if invalid then
    V.Failure [error]
  else
    V.Success x
