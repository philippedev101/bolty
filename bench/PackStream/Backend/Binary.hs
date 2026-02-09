module PackStream.Backend.Binary
  ( encodePs
  , decodePs
  ) where

import qualified Data.ByteString as BS
import qualified Data.Text       as T
import           Data.PackStream (pack', unpack')
import           Data.PackStream.Ps (Ps)

encodePs :: Ps -> BS.ByteString
encodePs = pack'

decodePs :: BS.ByteString -> Either String Ps
decodePs bs = case unpack' bs of
  Left err -> Left (T.unpack err)
  Right ps -> Right ps
