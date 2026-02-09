{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE DuplicateRecordFields #-}

module Database.Bolty.Value.Type
  ( Bolt(..)
    -- * Bolt value extractors
  , asNull, asBool, asInt, asFloat, asBytes, asText
  , asList, asDict, asNode, asRelationship, asPath
    -- * Graph types
  , Node(..)
  , Relationship(..)
  , UnboundRelationship(..)
  , Path(..)
    -- * Temporal types
  , Date(..)
  , Time(..)
  , LocalTime(..)
  , DateTime(..)
  , DateTimeZoneId(..)
  , LocalDateTime(..)
  , Duration(..)
    -- * Spatial types
  , Point2D(..)
  , Point3D(..)
  ) where

import           Data.Int              (Int64)
import           GHC.Generics          (Generic)
import qualified Data.ByteString       as BS
import qualified Data.HashMap.Lazy     as H
import qualified Data.Text             as T
import qualified Data.Vector           as V

import           Data.PackStream.Ps
import           Data.PackStream.Integer (PSInteger)
import           Data.PackStream.Generic (genericToPs, genericFromPs)


data Bolt
  = BoltNull
  | BoltBoolean !Bool
  | BoltInteger !PSInteger
  | BoltFloat !Double
  | BoltBytes !BS.ByteString
  | BoltString !T.Text
  | BoltList !(V.Vector Bolt)
  | BoltDictionary !(H.HashMap T.Text Bolt)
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
  deriving (Show, Eq, Generic)

instance PackStream Bolt where
  toPs = genericToPs
  fromPs = genericFromPs


data Node = Node
  { id         :: !Int64
  , labels     :: !(V.Vector T.Text)
  , properties :: !(H.HashMap T.Text Ps)
  , element_id :: !T.Text
  }
  deriving (Show, Eq, Generic)
instance PackStream Node where
  toPs = genericToPs
  fromPs = genericFromPs

data Relationship = Relationship
  { id                     :: !Int64
  , startNodeId            :: !Int64
  , endNodeId              :: !Int64
  , type_                  :: !T.Text
  , properties             :: !(H.HashMap T.Text Ps)
  , element_id             :: !T.Text
  , start_node_element_id  :: !T.Text
  , end_node_element_id    :: !T.Text
  }
  deriving (Show, Eq, Generic)
instance PackStream Relationship where
  toPs = genericToPs
  fromPs = genericFromPs


data UnboundRelationship = UnboundRelationship
  { id         :: !Int64
  , type_      :: !T.Text
  , properties :: !(H.HashMap T.Text Ps)
  , element_id :: !T.Text
  }
  deriving (Show, Eq, Generic)
instance PackStream UnboundRelationship where
  toPs = genericToPs
  fromPs = genericFromPs


data Path = Path
  { nodes   :: !(V.Vector Node)
  , rels    :: !(V.Vector UnboundRelationship)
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
  { nanoseconds       :: !Int64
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
  { seconds           :: !Int64
  , nanoseconds       :: !Int64
  , tz_offset_seconds :: !Int64
  }
  deriving (Show, Eq, Generic)
instance PackStream DateTime where
  toPs = genericToPs
  fromPs = genericFromPs


data DateTimeZoneId = DateTimeZoneId
  { seconds     :: !Int64
  , nanoseconds :: !Int64
  , tz_id       :: !T.Text
  }
  deriving (Show, Eq, Generic)
instance PackStream DateTimeZoneId where
  toPs = genericToPs
  fromPs = genericFromPs


data LocalDateTime = LocalDateTime
  { seconds     :: !Int64
  , nanoseconds :: !Int64
  }
  deriving (Show, Eq, Generic)
instance PackStream LocalDateTime where
  toPs = genericToPs
  fromPs = genericFromPs


data Duration = Duration
  { months      :: !Int64
  , days        :: !Int64
  , seconds     :: !Int64
  , nanoseconds :: !Int64
  }
  deriving (Show, Eq, Generic)
instance PackStream Duration where
  toPs = genericToPs
  fromPs = genericFromPs


data Point2D = Point2D
  { srid :: !Int64
  , x    :: !Double
  , y    :: !Double
  }
  deriving (Show, Eq, Generic)
instance PackStream Point2D where
  toPs = genericToPs
  fromPs = genericFromPs


data Point3D = Point3D
  { srid :: !Int64
  , x    :: !Double
  , y    :: !Double
  , z    :: !Double
  }
  deriving (Show, Eq, Generic)
instance PackStream Point3D where
  toPs = genericToPs
  fromPs = genericFromPs


-- = Bolt value extractors

asNull :: Bolt -> Maybe ()
asNull BoltNull = Just ()
asNull _        = Nothing

asBool :: Bolt -> Maybe Bool
asBool (BoltBoolean b) = Just b
asBool _               = Nothing

asInt :: Bolt -> Maybe PSInteger
asInt (BoltInteger i) = Just i
asInt _               = Nothing

asFloat :: Bolt -> Maybe Double
asFloat (BoltFloat d) = Just d
asFloat _             = Nothing

asBytes :: Bolt -> Maybe BS.ByteString
asBytes (BoltBytes b) = Just b
asBytes _             = Nothing

asText :: Bolt -> Maybe T.Text
asText (BoltString t) = Just t
asText _              = Nothing

asList :: Bolt -> Maybe (V.Vector Bolt)
asList (BoltList v) = Just v
asList _            = Nothing

asDict :: Bolt -> Maybe (H.HashMap T.Text Bolt)
asDict (BoltDictionary m) = Just m
asDict _                  = Nothing

asNode :: Bolt -> Maybe Node
asNode (BoltNode n) = Just n
asNode _            = Nothing

asRelationship :: Bolt -> Maybe Relationship
asRelationship (BoltRelationship r) = Just r
asRelationship _                    = Nothing

asPath :: Bolt -> Maybe Path
asPath (BoltPath p) = Just p
asPath _            = Nothing
