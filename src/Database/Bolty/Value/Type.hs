{-# LANGUAGE DeriveAnyClass             #-}
{-# LANGUAGE DeriveFunctor              #-}
{-# LANGUAGE DeriveGeneric              #-}
{-# LANGUAGE FlexibleContexts           #-}
{-# LANGUAGE FlexibleInstances          #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE OverloadedStrings          #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE DuplicateRecordFields #-}



module Database.Bolty.Value.Type where

import Prelude

import           Control.DeepSeq      (NFData)
import           Control.Monad.Except (ExceptT, MonadError (..))
import           Control.Monad.Fail   as Fail (MonadFail (..))
import           Control.Monad.State  (MonadState (..), StateT (..))
import           Data.Binary.Get
import           Data.Binary.Put
import qualified Data.ByteString as BS     (ByteString)
import           Data.ByteString.Lazy (fromStrict)
import qualified Data.ByteString.Lazy as BSL
import           Data.List.NonEmpty   (NonEmpty (..), toList)
import           Data.Map.Strict      (Map, fromList)
import           Data.Text            (Text)
import qualified Data.Text            as T
import           Data.Word            (Word8)
import           GHC.Generics         (Generic)
import           GHC.Stack            (HasCallStack)
import Data.Int (Int64)
import qualified Data.Vector as V
import Data.PackStream.Ps
import qualified Data.HashMap.Lazy             as H
import Data.PackStream.Integer
import Data.PackStream.Generic


{-
-- |Error during unpack process
data UnpackError = NotNull
                 | NotInt
                 | NotFloat
                 | NotString
                 | NotBool
                 | NotList
                 | NotDict
                 | NotStructure
                 | NotValue
                 | BinaryError Text
                 | Not Text
  deriving (Eq, Ord)

instance Show UnpackError where
  show NotNull      = "Not a Null value"
  show NotInt       = "Not an Int value"
  show NotFloat     = "Not a Float value"
  show NotString    = "Not a String value"
  show NotBool      = "Not a Bool value"
  show NotList      = "Not a List value"
  show NotDict      = "Not a Dict value"
  show NotStructure = "Not a Structure value"
  show NotValue     = "Not a Value value"
  show (BinaryError what) = "Error while decoding binary format: " <> T.unpack what
  show (Not what)   = "Not a " <> T.unpack what <> " (Structure) value"

-- |The 'UnpackT' transformer helps to unpack a set of values from one 'ByteString'
newtype UnpackT m a = UnpackT { runUnpackT :: ExceptT UnpackError (StateT ByteString m) a }
  deriving newtype (Functor, Applicative, Monad, MonadError UnpackError, MonadState ByteString)



-- |Unpacks a 'ByteString' to selected value
unpack :: (Monad m, BoltValue a)  => ByteString -> m (Either UnpackError a)
unpack = pure . unpackAction unpackT . fromStrict

-- |Old-style unpack that runs 'fail' on error
unpackF :: (MonadFail m, BoltValue a) => ByteString -> m a
unpackF bs = do let result = unpackAction unpackT $ fromStrict bs
                case result of
                  Right x -> pure x
                  Left  e -> Fail.fail $ show e

-- |Unpacks a 'ByteString' to selected value by some custom action
unpackAction :: Get a -> BSL.ByteString -> Either UnpackError a
unpackAction action bs = case runGetOrFail action bs of
  Left (_, _, err) -> Left $ BinaryError $ T.pack err
  Right (_, _, a) -> Right a
-}


data Bolt
  = BoltNull
    -- ^ missing or empty value
  | BoltBoolean !Bool
    -- ^ true or false
  | BoltInteger !PSInteger
    -- ^ signed 64-bit integer
  | BoltFloat !Double
    -- ^ 64-bit floating point number
  | BoltBytes !BS.ByteString
    -- ^ byte array
  | BoltString !T.Text
    -- ^ unicode text, UTF-8
  | BoltList !(V.Vector Bolt)
    -- ^ ordered collection of values
  | BoltDictionary !(H.HashMap T.Text Bolt)
    -- ^ collection of key-value entries (no order guaranteed)
  | BoltNode Node
  | BoltRelationship Relationship
  | BoltUnboundRelationship UnboundRelationship
  | BoltPath Path
  | BoltDate Date
  | BoltTime Time
  | BoltLocalTime LocalTime
  | BoltDateTime DateTime
  | BoltDateTimeZoneId DateTimeZoneId
  | BoltLocalDateTime LocalDateTime
  | BoltDuration Duration
  | BoltPoint2D Point2D
  | BoltPoint3D Point3D
  deriving (Generic)
instance PackStream Bolt where
  toPs = genericToPs
  fromPs = genericFromPs
-- instance PackStream Failure where
--   toPs (Failure map) = PsDictionary map
--   fromPs (PsDictionary map) =
--     if not $ H.member "code" map then
--       PS.Error "expected \"code\" in Failure response"
--     else if not $ H.member "message" map then
--       PS.Error "expected \"message\" in Failure response"
--     else
--       PS.Success $ Success map


data Node = Node
  { id :: !Int64
  , labels :: !(V.Vector T.Text)
  , properties :: !(H.HashMap T.Text Ps)
  , element_id :: !T.Text
  }
  deriving (Show, Eq, Generic)
instance PackStream Node where
  toPs = genericToPs
  fromPs = genericFromPs

data Relationship = Relationship
  { id :: !Int64
  , startNodeId :: !Int64
  , endNodeId :: !Int64
  , type_ :: !T.Text
  , properties :: !(H.HashMap T.Text Ps)
  , element_id :: !T.Text
  , start_node_element_id :: !T.Text
  , end_node_element_id :: !T.Text
  }
  deriving (Show, Eq, Generic)
instance PackStream Relationship where
  toPs = genericToPs
  fromPs = genericFromPs


data UnboundRelationship = UnboundRelationship
  { id :: !Int64
  , type_ :: !T.Text
  , properties :: !(H.HashMap T.Text Ps)
  , element_id :: !T.Text
  }
  deriving (Show, Eq, Generic)
instance PackStream UnboundRelationship where
  toPs = genericToPs
  fromPs = genericFromPs


data Path = Path
  { nodes :: !(V.Vector Node)
  , rels :: !(V.Vector UnboundRelationship)
  , indices :: !(V.Vector Int64)
  }
  deriving (Show, Eq, Generic)
instance PackStream Path where
  toPs = genericToPs
  fromPs = genericFromPs


data Date = Date
  { days :: !Int64
  }
  deriving (Show, Eq, Generic)
instance PackStream Date where
  toPs = genericToPs
  fromPs = genericFromPs


data Time = Time
  { nanoseconds :: !Int64
  , tz_offset_seconds :: !Int64
  }
  deriving (Show, Eq, Generic)
instance PackStream Time where
  toPs = genericToPs
  fromPs = genericFromPs


data LocalTime = LocalTime
  { nanoseconds :: !Int64
  }
  deriving (Show, Eq, Generic)
instance PackStream LocalTime where
  toPs = genericToPs
  fromPs = genericFromPs


data DateTime = DateTime
  { seconds :: !Int64
  , nanoseconds :: !Int64
  , tz_offset_seconds :: !Int64
  }
  deriving (Show, Eq, Generic)
instance PackStream DateTime where
  toPs = genericToPs
  fromPs = genericFromPs


data DateTimeZoneId = DateTimeZoneId
  { seconds :: !Int64
  , nanoseconds :: !Int64
  , tz_id :: !T.Text
  }
  deriving (Show, Eq, Generic)
instance PackStream DateTimeZoneId where
  toPs = genericToPs
  fromPs = genericFromPs


data LocalDateTime = LocalDateTime
  { seconds :: !Int64
  , nanoseconds :: !Int64
  }
  deriving (Show, Eq, Generic)
instance PackStream LocalDateTime where
  toPs = genericToPs
  fromPs = genericFromPs


data Duration = Duration
  { months :: !Int64
  , days :: !Int64
  , seconds :: !Int64
  , nanoseconds :: !Int64
  }
  deriving (Show, Eq, Generic)
instance PackStream Duration where
  toPs = genericToPs
  fromPs = genericFromPs


data Point2D = Point2D
  { srid :: !Int64
  , x :: !Double
  , y :: !Double
  }
  deriving (Show, Eq, Generic)
instance PackStream Point2D where
  toPs = genericToPs
  fromPs = genericFromPs


data Point3D = Point3D
  { srid :: !Int64
  , x :: !Double
  , y :: !Double
  , z :: !Double
  }
  deriving (Show, Eq, Generic)
instance PackStream Point3D where
  toPs = genericToPs
  fromPs = genericFromPs
