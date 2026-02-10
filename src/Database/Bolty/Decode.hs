{-# LANGUAGE OverloadedStrings #-}

module Database.Bolty.Decode
  ( DecodeError(..)
  , Decode(..)
  , RowDecoder(..)
    -- * Primitive decoders
  , bool, int, int64, float, text, bytes, nullable, list, dict
    -- * Graph type decoders
  , node, relationship, path
    -- * Record-level decoders
  , column, field
    -- * Running decoders
  , decodeRow, decodeRows
  ) where

import           Control.Exception       (Exception)
import           Data.Int                (Int64)
import qualified Data.ByteString         as BS
import qualified Data.HashMap.Lazy       as H
import qualified Data.Text               as T
import qualified Data.Vector             as V

import           Data.PackStream.Integer (PSInteger, FromPSInteger, fromPSInteger)
import           Database.Bolty.Value.Type
import           Database.Bolty.Record   (Record)


data DecodeError
  = TypeMismatch { expected :: T.Text, got :: T.Text }
  | MissingField T.Text
  | IndexOutOfBounds Int Int  -- requested index, actual length
  deriving (Show, Eq)

instance Exception DecodeError


newtype Decode a = Decode { runDecode :: Bolt -> Either DecodeError a }

instance Functor Decode where
  fmap f (Decode g) = Decode (fmap f . g)

instance Applicative Decode where
  pure a = Decode (\_ -> Right a)
  Decode f <*> Decode a = Decode $ \b -> f b <*> a b

instance Monad Decode where
  Decode m >>= k = Decode $ \b -> do
    a <- m b
    runDecode (k a) b


-- | Helper to build a decoder from an extractor function.
fromExtractor :: T.Text -> (Bolt -> Maybe a) -> Decode a
fromExtractor name extract = Decode $ \b ->
  case extract b of
    Just a  -> Right a
    Nothing -> Left $ TypeMismatch name (boltTypeName b)

boltTypeName :: Bolt -> T.Text
boltTypeName BoltNull               = "Null"
boltTypeName (BoltBoolean _)        = "Boolean"
boltTypeName (BoltInteger _)        = "Integer"
boltTypeName (BoltFloat _)          = "Float"
boltTypeName (BoltBytes _)          = "Bytes"
boltTypeName (BoltString _)         = "String"
boltTypeName (BoltList _)           = "List"
boltTypeName (BoltDictionary _)     = "Dictionary"
boltTypeName (BoltNode _)           = "Node"
boltTypeName (BoltRelationship _)   = "Relationship"
boltTypeName (BoltUnboundRelationship _) = "UnboundRelationship"
boltTypeName (BoltPath _)           = "Path"
boltTypeName (BoltDate _)           = "Date"
boltTypeName (BoltTime _)           = "Time"
boltTypeName (BoltLocalTime _)      = "LocalTime"
boltTypeName (BoltDateTime _)       = "DateTime"
boltTypeName (BoltDateTimeZoneId _) = "DateTimeZoneId"
boltTypeName (BoltLocalDateTime _)  = "LocalDateTime"
boltTypeName (BoltDuration _)       = "Duration"
boltTypeName (BoltPoint2D _)        = "Point2D"
boltTypeName (BoltPoint3D _)        = "Point3D"


-- * Primitive decoders

bool :: Decode Bool
bool = fromExtractor "Boolean" asBool

int :: Decode PSInteger
int = fromExtractor "Integer" asInt

int64 :: Decode Int64
int64 = Decode $ \b -> case asInt b of
  Just n  -> case fromPSInteger n of
    Just i  -> Right i
    Nothing -> Left $ TypeMismatch "Int64" "Integer (out of range)"
  Nothing -> Left $ TypeMismatch "Integer" (boltTypeName b)

float :: Decode Double
float = fromExtractor "Float" asFloat

text :: Decode T.Text
text = fromExtractor "String" asText

bytes :: Decode BS.ByteString
bytes = fromExtractor "Bytes" asBytes

nullable :: Decode a -> Decode (Maybe a)
nullable (Decode f) = Decode $ \b -> case b of
  BoltNull -> Right Nothing
  _        -> Just <$> f b

list :: Decode a -> Decode (V.Vector a)
list (Decode f) = Decode $ \b -> case b of
  BoltList v -> traverse f v
  _          -> Left $ TypeMismatch "List" (boltTypeName b)

dict :: Decode (H.HashMap T.Text Bolt)
dict = fromExtractor "Dictionary" asDict


-- * Graph type decoders

node :: Decode Node
node = fromExtractor "Node" asNode

relationship :: Decode Relationship
relationship = fromExtractor "Relationship" asRelationship

path :: Decode Path
path = fromExtractor "Path" asPath


-- * Record-level decoders

newtype RowDecoder a = RowDecoder
  { runRowDecoder :: V.Vector T.Text -> Record -> Either DecodeError a }

instance Functor RowDecoder where
  fmap f (RowDecoder g) = RowDecoder $ \cols rec -> f <$> g cols rec

instance Applicative RowDecoder where
  pure a = RowDecoder $ \_ _ -> Right a
  RowDecoder f <*> RowDecoder a = RowDecoder $ \cols rec ->
    f cols rec <*> a cols rec


-- | Decode a value at a positional column index.
column :: Int -> Decode a -> RowDecoder a
column idx (Decode f) = RowDecoder $ \_ rec ->
  let len = V.length rec
  in if idx < 0 || idx >= len
     then Left $ IndexOutOfBounds idx len
     else f (rec V.! idx)

-- | Decode a value by column name.
field :: T.Text -> Decode a -> RowDecoder a
field name (Decode f) = RowDecoder $ \cols rec ->
  case V.elemIndex name cols of
    Nothing  -> Left $ MissingField name
    Just idx -> f (rec V.! idx)


-- * Running decoders

decodeRow :: RowDecoder a -> V.Vector T.Text -> Record -> Either DecodeError a
decodeRow (RowDecoder f) = f

decodeRows :: RowDecoder a -> V.Vector T.Text -> V.Vector Record -> Either DecodeError (V.Vector a)
decodeRows decoder cols = traverse (decodeRow decoder cols)
