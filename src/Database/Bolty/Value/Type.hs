-- | Bolt value types: the Haskell representation of Neo4j values returned by queries.
--
-- Includes the 'Bolt' sum type, graph types ('Node', 'Relationship', 'Path'),
-- temporal types ('Date', 'Time', 'DateTime', 'Duration', etc.), spatial types
-- ('Point2D', 'Point3D'), PackStream\/Aeson instances, and value extractors.
--
-- "Database.Bolty" re-exports the type names without record fields to avoid
-- clashing field names (such as @id@ and @type_@) on unqualified imports.
-- Import this module when you need constructors or record fields.
--
-- For standalone PackStream \<-\> JSON helpers ('Database.Bolty.Aeson.parsePs',
-- 'Database.Bolty.Aeson.parsePsPlain', 'Database.Bolty.Aeson.psToAeson',
-- 'Database.Bolty.Aeson.propsToAeson', 'Database.Bolty.Aeson.propsFromAeson'),
-- see "Database.Bolty.Aeson".
module Database.Bolty.Value.Type
  ( Bolt
      ( BoltNull
      , BoltBoolean
      , BoltInteger
      , BoltFloat
      , BoltBytes
      , BoltString
      , BoltList
      , BoltDictionary
      , BoltNode
      , BoltRelationship
      , BoltUnboundRelationship
      , BoltPath
      , BoltDate
      , BoltTime
      , BoltLocalTime
      , BoltDateTime
      , BoltDateTimeZoneId
      , BoltLocalDateTime
      , BoltDuration
      , BoltPoint2D
      , BoltPoint3D
      , BoltStructure
      )
  , mkBoltStructure
  , psToBolt
  , boltToPs
    -- * Bolt value extractors
  , asNull, asBool, asInt, asFloat, asBytes, asText
  , asList, asDict, asNode, asRelationship, asUnboundRelationship, asPath
  , asDate, asTime, asLocalTime, asDateTime, asDateTimeZoneId, asLocalDateTime
  , asDuration, asPoint2D, asPoint3D, asStructure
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

import           Control.Applicative          (empty, (<|>))
import           Control.Monad                (guard)
import           Data.Aeson                   (FromJSON(..), ToJSON(..), (.:), (.=))
import qualified Data.Aeson                   as Aeson
import qualified Data.Aeson.Key               as Key
import qualified Data.Aeson.KeyMap            as KM
import           Data.Aeson.Types             (Parser)
import qualified Data.ByteString              as BS
import qualified Data.ByteString.Base64       as B64
import qualified Data.HashMap.Strict          as HM
import           Data.Int                     (Int64)
import           Data.Kind                    (Type)
import           Data.PackStream              (PackStream(..), PackStreamError(..), Ps(..), Tag,
                                               mkStructure, renderPackStreamError, structure1,
                                               structure2, structure3, structure4, structure8,
                                               typeMismatch, withTaggedStructure)
import           Data.Scientific              (Scientific, fromFloatDigits, toBoundedInteger,
                                               toRealFloat)
import qualified Data.Text                    as T
import qualified Data.Text.Encoding           as TE
import qualified Data.Vector                  as V
import           GHC.Generics                 (Generic)

import           Database.Bolty.Value.Helpers (sigDate, sigDateTime, sigDateTimeZoneId, sigDuration,
                                               sigLocalDateTime, sigLocalTime, sigNode, sigPath,
                                               sigPoint2D, sigPoint3D, sigRel, sigTime, sigURel)


-- | Internal validated wrapper guaranteeing @0 <= V.length v <= 15@ for unknown
-- Bolt structures so 'toPs' is always total.
type BoltStructFields :: Type
newtype BoltStructFields = BoltStructFields (V.Vector Bolt)
  deriving stock (Eq)

-- | A typed Neo4j value. Every field in a query result record is a 'Bolt'.
--
-- Unrecognized or future PackStream structure tags are preserved losslessly as
-- 'BoltStructure'. Use 'mkBoltStructure' to construct a 'BoltStructure'
-- respecting PackStream v1's 0..15 field limit.
type Bolt :: Type
data Bolt
  = BoltNull
  | BoltBoolean !Bool
  | BoltInteger {-# UNPACK #-} !Int64
  | BoltFloat {-# UNPACK #-} !Double
  | BoltBytes !BS.ByteString
  | BoltString !T.Text
  | BoltList !(V.Vector Bolt)
  | BoltDictionary !(HM.HashMap T.Text Bolt)
  | BoltNode !Node
  | BoltRelationship !Relationship
  | BoltUnboundRelationship !UnboundRelationship
  | BoltPath !Path
  | BoltDate !Date
  | BoltTime !Time
  | BoltLocalTime !LocalTime
  | BoltDateTime !DateTime
  | BoltDateTimeZoneId !DateTimeZoneId
  | BoltLocalDateTime !LocalDateTime
  | BoltDuration !Duration
  | BoltPoint2D !Point2D
  | BoltPoint3D !Point3D
  | BoltStruct {-# UNPACK #-} !Tag !BoltStructFields
  deriving stock (Eq)

-- | Read-only pattern synonym matching an unrecognized or future PackStream
-- structure's tag byte and 0..15 positional fields.
--
-- Construct values with 'mkBoltStructure'.
pattern BoltStructure :: Tag -> V.Vector Bolt -> Bolt
pattern BoltStructure tag fields <- BoltStruct tag (BoltStructFields fields)

{-# COMPLETE
  BoltNull, BoltBoolean, BoltInteger, BoltFloat, BoltBytes, BoltString,
  BoltList, BoltDictionary, BoltNode, BoltRelationship, BoltUnboundRelationship,
  BoltPath, BoltDate, BoltTime, BoltLocalTime, BoltDateTime, BoltDateTimeZoneId,
  BoltLocalDateTime, BoltDuration, BoltPoint2D, BoltPoint3D, BoltStructure
  #-}

-- | Construct a 'BoltStructure' after validating that the field count is within
-- PackStream v1's 0..15 limit. Returns @Left ('StructureTooLarge' n)@ if
-- @V.length fs > 15@.
--
-- Note: constructing a 'BoltStructure' using a known Neo4j structure tag with
-- valid fields will normalize to the corresponding typed 'Bolt' constructor
-- (such as 'BoltDate' or 'BoltNode') after a @'psToBolt' . 'boltToPs'@
-- round-trip.
mkBoltStructure :: Tag -> V.Vector Bolt -> Either PackStreamError Bolt
mkBoltStructure tag fs
  | V.length fs > 15 = Left (StructureTooLarge (V.length fs))
  | otherwise        = Right (BoltStruct tag (BoltStructFields fs))

instance Show Bolt where
  showsPrec d = \case
    BoltNull                  -> showString "BoltNull"
    BoltBoolean b             -> showApp d "BoltBoolean" b
    BoltInteger n             -> showApp d "BoltInteger" n
    BoltFloat x               -> showApp d "BoltFloat" x
    BoltBytes bs              -> showApp d "BoltBytes" bs
    BoltString t              -> showApp d "BoltString" t
    BoltList xs               -> showApp d "BoltList" xs
    BoltDictionary m          -> showApp d "BoltDictionary" m
    BoltNode n                -> showApp d "BoltNode" n
    BoltRelationship r        -> showApp d "BoltRelationship" r
    BoltUnboundRelationship r -> showApp d "BoltUnboundRelationship" r
    BoltPath p                -> showApp d "BoltPath" p
    BoltDate x                -> showApp d "BoltDate" x
    BoltTime x                -> showApp d "BoltTime" x
    BoltLocalTime x           -> showApp d "BoltLocalTime" x
    BoltDateTime x            -> showApp d "BoltDateTime" x
    BoltDateTimeZoneId x      -> showApp d "BoltDateTimeZoneId" x
    BoltLocalDateTime x       -> showApp d "BoltLocalDateTime" x
    BoltDuration x            -> showApp d "BoltDuration" x
    BoltPoint2D x             -> showApp d "BoltPoint2D" x
    BoltPoint3D x             -> showApp d "BoltPoint3D" x
    BoltStruct tag (BoltStructFields fs) ->
      showParen (d > 10) $
        showString "BoltStructure " . showsPrec 11 tag . showChar ' ' . showsPrec 11 fs
    where
      showApp :: Show a => Int -> String -> a -> ShowS
      showApp prec ctor val =
        showParen (prec > 10) $ showString ctor . showChar ' ' . showsPrec 11 val

instance PackStream Bolt where
  toPs = \case
    BoltNull                  -> PsNull
    BoltBoolean b             -> PsBoolean b
    BoltInteger n             -> PsInteger n
    BoltFloat d               -> PsFloat d
    BoltBytes b               -> PsBytes b
    BoltString t              -> PsString t
    BoltList v                -> PsList (V.map toPs v)
    BoltDictionary m          -> PsDictionary (HM.map toPs m)
    BoltNode n                -> toPs n
    BoltRelationship r        -> toPs r
    BoltUnboundRelationship r -> toPs r
    BoltPath p                -> toPs p
    BoltDate d                -> toPs d
    BoltTime t                -> toPs t
    BoltLocalTime t           -> toPs t
    BoltDateTime dt           -> toPs dt
    BoltDateTimeZoneId dt     -> toPs dt
    BoltLocalDateTime dt      -> toPs dt
    BoltDuration d            -> toPs d
    BoltPoint2D p             -> toPs p
    BoltPoint3D p             -> toPs p
    BoltStruct tag (BoltStructFields fs) ->
      case mkStructure tag (V.map toPs fs) of
        Right ps -> ps
        Left err -> error ("BoltStructFields invariant violated: " <> T.unpack (renderPackStreamError err))

  fromPs = \case
    PsNull         -> Right BoltNull
    PsBoolean b    -> Right (BoltBoolean b)
    PsInteger n    -> Right (BoltInteger n)
    PsFloat d      -> Right (BoltFloat d)
    PsBytes b      -> Right (BoltBytes b)
    PsString t     -> Right (BoltString t)
    PsList v       -> BoltList <$> traverse fromPs v
    PsDictionary m -> BoltDictionary <$> traverse fromPs m
    ps@(PsStructure t fs)
      | t == sigNode           -> BoltNode <$> fromPs ps
      | t == sigRel            -> BoltRelationship <$> fromPs ps
      | t == sigURel           -> BoltUnboundRelationship <$> fromPs ps
      | t == sigPath           -> BoltPath <$> fromPs ps
      | t == sigDate           -> BoltDate <$> fromPs ps
      | t == sigTime           -> BoltTime <$> fromPs ps
      | t == sigLocalTime      -> BoltLocalTime <$> fromPs ps
      | t == sigDateTime       -> BoltDateTime <$> fromPs ps
      | t == sigDateTimeZoneId -> BoltDateTimeZoneId <$> fromPs ps
      | t == sigLocalDateTime  -> BoltLocalDateTime <$> fromPs ps
      | t == sigDuration       -> BoltDuration <$> fromPs ps
      | t == sigPoint2D        -> BoltPoint2D <$> fromPs ps
      | t == sigPoint3D        -> BoltPoint3D <$> fromPs ps
      | otherwise              -> BoltStruct t . BoltStructFields <$> traverse fromPs fs


-- | Total, lossless conversion from a PackStream 'Ps' value to a 'Bolt' value.
--
-- Known Neo4j structures are decoded into their typed constructors; unrecognized
-- or malformed structures are preserved losslessly as 'BoltStructure' rather
-- than collapsing to 'BoltNull'.
psToBolt :: Ps -> Bolt
psToBolt = \case
  PsNull                -> BoltNull
  PsBoolean b           -> BoltBoolean b
  PsInteger n           -> BoltInteger n
  PsFloat d             -> BoltFloat d
  PsString t            -> BoltString t
  PsBytes b             -> BoltBytes b
  PsList v              -> BoltList (V.map psToBolt v)
  PsDictionary m        -> BoltDictionary (HM.map psToBolt m)
  ps@(PsStructure t fs) -> case fromPs @Bolt ps of
    Right b -> b
    Left _  -> BoltStruct t (BoltStructFields (V.map psToBolt fs))

-- | Convert a 'Bolt' value back to a PackStream 'Ps' value.
boltToPs :: Bolt -> Ps
boltToPs = toPs


-- | A graph node.
type Node :: Type
data Node = Node
  { id         :: {-# UNPACK #-} !Int64
  -- ^ Legacy numeric ID (use 'element_id' for BOLT 5+).
  , labels     :: !(V.Vector T.Text)
  -- ^ Node labels.
  , properties :: !(HM.HashMap T.Text Ps)
  -- ^ Node properties.
  , element_id :: !T.Text
  -- ^ Element ID string (empty prior to BOLT 5.0).
  }
  deriving stock (Show, Eq, Generic)

instance PackStream Node where
  toPs Node{id, labels, properties, element_id} =
    structure4 sigNode (toPs id) (toPs labels) (toPs properties) (toPs element_id)
  fromPs = \case
    PsStructure t fs | t == sigNode -> case V.length fs of
      -- BOLT 5+: 4 fields (id, labels, properties, element_id)
      4 -> Node <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2) <*> fromPs (fs V.! 3)
      -- BOLT 4.4: 3 fields (id, labels, properties) - no element_id
      3 -> Node <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2) <*> pure ""
      n -> Left (StructureArityMismatch sigNode 4 n)
    other -> typeMismatch "Node" other


-- | A graph relationship (edge).
type Relationship :: Type
data Relationship = Relationship
  { id                    :: {-# UNPACK #-} !Int64
  -- ^ Legacy numeric ID.
  , startNodeId           :: {-# UNPACK #-} !Int64
  -- ^ Legacy numeric ID of the start node.
  , endNodeId             :: {-# UNPACK #-} !Int64
  -- ^ Legacy numeric ID of the end node.
  , type_                 :: !T.Text
  -- ^ Relationship type name.
  , properties            :: !(HM.HashMap T.Text Ps)
  -- ^ Relationship properties.
  , element_id            :: !T.Text
  -- ^ Element ID string (empty prior to BOLT 5.0).
  , start_node_element_id :: !T.Text
  -- ^ Start node element ID (empty prior to BOLT 5.0).
  , end_node_element_id   :: !T.Text
  -- ^ End node element ID (empty prior to BOLT 5.0).
  }
  deriving stock (Show, Eq, Generic)

instance PackStream Relationship where
  toPs Relationship{id, startNodeId, endNodeId, type_, properties, element_id, start_node_element_id, end_node_element_id} =
    structure8 sigRel
      (toPs id) (toPs startNodeId) (toPs endNodeId) (toPs type_)
      (toPs properties) (toPs element_id) (toPs start_node_element_id) (toPs end_node_element_id)
  fromPs = \case
    PsStructure t fs | t == sigRel -> case V.length fs of
      -- BOLT 5+: 8 fields
      8 -> Relationship <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2)
                        <*> fromPs (fs V.! 3) <*> fromPs (fs V.! 4) <*> fromPs (fs V.! 5)
                        <*> fromPs (fs V.! 6) <*> fromPs (fs V.! 7)
      -- BOLT 4.4: 5 fields - no element_id fields
      5 -> Relationship <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2)
                        <*> fromPs (fs V.! 3) <*> fromPs (fs V.! 4) <*> pure "" <*> pure "" <*> pure ""
      n -> Left (StructureArityMismatch sigRel 8 n)
    other -> typeMismatch "Relationship" other


-- | A relationship without start\/end node information (used in paths).
type UnboundRelationship :: Type
data UnboundRelationship = UnboundRelationship
  { id         :: {-# UNPACK #-} !Int64
  , type_      :: !T.Text
  -- ^ Relationship type name.
  , properties :: !(HM.HashMap T.Text Ps)
  , element_id :: !T.Text
  -- ^ Element ID string (empty prior to BOLT 5.0).
  }
  deriving stock (Show, Eq, Generic)

instance PackStream UnboundRelationship where
  toPs UnboundRelationship{id, type_, properties, element_id} =
    structure4 sigURel (toPs id) (toPs type_) (toPs properties) (toPs element_id)
  fromPs = \case
    PsStructure t fs | t == sigURel -> case V.length fs of
      -- BOLT 5+: 4 fields
      4 -> UnboundRelationship <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2) <*> fromPs (fs V.! 3)
      -- BOLT 4.4: 3 fields - no element_id
      3 -> UnboundRelationship <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2) <*> pure ""
      n -> Left (StructureArityMismatch sigURel 4 n)
    other -> typeMismatch "UnboundRelationship" other


-- | A graph path: an alternating sequence of nodes and relationships.
type Path :: Type
data Path = Path
  { nodes   :: !(V.Vector Node)
  -- ^ Unique nodes in the path.
  , rels    :: !(V.Vector UnboundRelationship)
  -- ^ Unique relationships in the path.
  , indices :: !(V.Vector Int64)
  -- ^ Indices into 'nodes' and 'rels' describing the traversal order.
  }
  deriving stock (Show, Eq, Generic)

instance PackStream Path where
  toPs Path{nodes, rels, indices} =
    structure3 sigPath (toPs nodes) (toPs rels) (toPs indices)
  fromPs = withTaggedStructure "Path" sigPath 3 $ \fs ->
    Path <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2)


-- | A date (days since Unix epoch).
type Date :: Type
data Date = Date
  { days :: {-# UNPACK #-} !Int64
  }
  deriving stock (Show, Eq, Generic)

instance PackStream Date where
  toPs Date{days} = structure1 sigDate (toPs days)
  fromPs = withTaggedStructure "Date" sigDate 1 $ \fs ->
    Date <$> fromPs (fs V.! 0)


-- | A time with timezone offset.
type Time :: Type
data Time = Time
  { nanoseconds       :: {-# UNPACK #-} !Int64
  -- ^ Nanoseconds since midnight.
  , tz_offset_seconds :: {-# UNPACK #-} !Int64
  -- ^ Timezone offset in seconds from UTC.
  }
  deriving stock (Show, Eq, Generic)

instance PackStream Time where
  toPs Time{nanoseconds, tz_offset_seconds} =
    structure2 sigTime (toPs nanoseconds) (toPs tz_offset_seconds)
  fromPs = withTaggedStructure "Time" sigTime 2 $ \fs ->
    Time <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1)


-- | A local time (no timezone).
type LocalTime :: Type
data LocalTime = LocalTime
  { nanoseconds :: {-# UNPACK #-} !Int64
  -- ^ Nanoseconds since midnight.
  }
  deriving stock (Show, Eq, Generic)

instance PackStream LocalTime where
  toPs LocalTime{nanoseconds} = structure1 sigLocalTime (toPs nanoseconds)
  fromPs = withTaggedStructure "LocalTime" sigLocalTime 1 $ \fs ->
    LocalTime <$> fromPs (fs V.! 0)


-- | A date-time with timezone offset.
type DateTime :: Type
data DateTime = DateTime
  { seconds           :: {-# UNPACK #-} !Int64
  -- ^ Seconds since Unix epoch (UTC).
  , nanoseconds       :: {-# UNPACK #-} !Int64
  -- ^ Nanosecond adjustment (@0..999999999@).
  , tz_offset_seconds :: {-# UNPACK #-} !Int64
  -- ^ Timezone offset in seconds from UTC.
  }
  deriving stock (Show, Eq, Generic)

instance PackStream DateTime where
  toPs DateTime{seconds, nanoseconds, tz_offset_seconds} =
    structure3 sigDateTime (toPs seconds) (toPs nanoseconds) (toPs tz_offset_seconds)
  fromPs = withTaggedStructure "DateTime" sigDateTime 3 $ \fs ->
    DateTime <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2)


-- | A date-time with named timezone (e.g. @\"Europe\/Paris\"@).
type DateTimeZoneId :: Type
data DateTimeZoneId = DateTimeZoneId
  { seconds     :: {-# UNPACK #-} !Int64
  -- ^ Seconds since Unix epoch (UTC).
  , nanoseconds :: {-# UNPACK #-} !Int64
  -- ^ Nanosecond adjustment (@0..999999999@).
  , tz_id       :: !T.Text
  -- ^ IANA timezone identifier.
  }
  deriving stock (Show, Eq, Generic)

instance PackStream DateTimeZoneId where
  toPs DateTimeZoneId{seconds, nanoseconds, tz_id} =
    structure3 sigDateTimeZoneId (toPs seconds) (toPs nanoseconds) (toPs tz_id)
  fromPs = withTaggedStructure "DateTimeZoneId" sigDateTimeZoneId 3 $ \fs ->
    DateTimeZoneId <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2)


-- | A local date-time (no timezone).
type LocalDateTime :: Type
data LocalDateTime = LocalDateTime
  { seconds     :: {-# UNPACK #-} !Int64
  -- ^ Wall-clock seconds since @1970-01-01T00:00:00@.
  , nanoseconds :: {-# UNPACK #-} !Int64
  -- ^ Nanosecond adjustment (@0..999999999@).
  }
  deriving stock (Show, Eq, Generic)

instance PackStream LocalDateTime where
  toPs LocalDateTime{seconds, nanoseconds} =
    structure2 sigLocalDateTime (toPs seconds) (toPs nanoseconds)
  fromPs = withTaggedStructure "LocalDateTime" sigLocalDateTime 2 $ \fs ->
    LocalDateTime <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1)


-- | A temporal duration (months, days, seconds, nanoseconds).
type Duration :: Type
data Duration = Duration
  { months      :: {-# UNPACK #-} !Int64
  , days        :: {-# UNPACK #-} !Int64
  , seconds     :: {-# UNPACK #-} !Int64
  , nanoseconds :: {-# UNPACK #-} !Int64
  }
  deriving stock (Show, Eq, Generic)

instance PackStream Duration where
  toPs Duration{months, days, seconds, nanoseconds} =
    structure4 sigDuration (toPs months) (toPs days) (toPs seconds) (toPs nanoseconds)
  fromPs = withTaggedStructure "Duration" sigDuration 4 $ \fs ->
    Duration <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2) <*> fromPs (fs V.! 3)


-- | A 2D spatial point.
type Point2D :: Type
data Point2D = Point2D
  { srid :: {-# UNPACK #-} !Int64
  -- ^ Spatial Reference Identifier (e.g. @4326@ for WGS-84).
  , x    :: {-# UNPACK #-} !Double
  , y    :: {-# UNPACK #-} !Double
  }
  deriving stock (Show, Eq, Generic)

instance PackStream Point2D where
  toPs Point2D{srid, x, y} =
    structure3 sigPoint2D (toPs srid) (toPs x) (toPs y)
  fromPs = withTaggedStructure "Point2D" sigPoint2D 3 $ \fs ->
    Point2D <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2)


-- | A 3D spatial point.
type Point3D :: Type
data Point3D = Point3D
  { srid :: {-# UNPACK #-} !Int64
  -- ^ Spatial Reference Identifier (e.g. @4979@ for WGS-84-3D).
  , x    :: {-# UNPACK #-} !Double
  , y    :: {-# UNPACK #-} !Double
  , z    :: {-# UNPACK #-} !Double
  }
  deriving stock (Show, Eq, Generic)

instance PackStream Point3D where
  toPs Point3D{srid, x, y, z} =
    structure4 sigPoint3D (toPs srid) (toPs x) (toPs y) (toPs z)
  fromPs = withTaggedStructure "Point3D" sigPoint3D 4 $ \fs ->
    Point3D <$> fromPs (fs V.! 0) <*> fromPs (fs V.! 1) <*> fromPs (fs V.! 2) <*> fromPs (fs V.! 3)


-- = Non-orphan Aeson (ToJSON / FromJSON) instances

propsToValue :: HM.HashMap T.Text Ps -> Aeson.Value
propsToValue = Aeson.Object . KM.fromHashMapText . HM.map (toJSON . psToBolt)

propsFromObject :: Aeson.Object -> Parser (HM.HashMap T.Text Ps)
propsFromObject = traverse (fmap boltToPs . parseJSON) . KM.toHashMapText

parseWithExactKeys :: FromJSON a => Int -> Aeson.Value -> Parser a
parseWithExactKeys expected v@(Aeson.Object o)
  | KM.size o == expected = parseJSON v
  | otherwise             = empty
parseWithExactKeys _ _ = empty

tryTypedBolt :: T.Text -> Aeson.Value -> Parser Bolt
tryTypedBolt "bytes"                v = parseBoltBytes v
tryTypedBolt "node"                 v = BoltNode                <$> parseNode True v
tryTypedBolt "relationship"         v = BoltRelationship        <$> parseRelationship True v
tryTypedBolt "unboundRelationship"  v = BoltUnboundRelationship <$> parseUnboundRelationship True v
tryTypedBolt "path"                 v = BoltPath                <$> parsePath True v
tryTypedBolt "date"                 v = BoltDate                <$> parseWithExactKeys 1 v
tryTypedBolt "time"                 v = BoltTime                <$> parseWithExactKeys 2 v
tryTypedBolt "localTime"            v = BoltLocalTime           <$> parseWithExactKeys 1 v
tryTypedBolt "dateTime"             v = BoltDateTime            <$> parseWithExactKeys 3 v
tryTypedBolt "dateTimeZoneId"       v = BoltDateTimeZoneId      <$> parseWithExactKeys 3 v
tryTypedBolt "localDateTime"        v = BoltLocalDateTime       <$> parseWithExactKeys 2 v
tryTypedBolt "duration"             v = BoltDuration            <$> parseWithExactKeys 4 v
tryTypedBolt "point2d"              v = BoltPoint2D             <$> parseWithExactKeys 3 v
tryTypedBolt "point3d"              v = BoltPoint3D             <$> parseWithExactKeys 4 v
tryTypedBolt "structure"            v = parseBoltStructure v
tryTypedBolt _                      _ = empty

parseBoltStructure :: Aeson.Value -> Parser Bolt
parseBoltStructure = Aeson.withObject "BoltStructure" $ \o -> do
  guard (KM.size o == 2)
  tag   <- o .: "tag"
  rawFs <- o .: "fields" :: Parser (V.Vector Aeson.Value)
  guard (V.length rawFs <= 15)
  fs <- traverse parseJSON rawFs
  case mkBoltStructure tag fs of
    Right b  -> pure b
    Left err -> fail (T.unpack (renderPackStreamError err))

scientificToBolt :: Scientific -> Bolt
scientificToBolt n = case toBoundedInteger n :: Maybe Int64 of
  Just i  -> BoltInteger i
  Nothing -> BoltFloat (toRealFloat n)

parseNodeShell :: Bool -> Aeson.Value -> Parser (Int64, V.Vector T.Text, T.Text, Aeson.Object)
parseNodeShell strict = Aeson.withObject "Node" $ \o -> do
  guard (not strict || KM.size o == 4)
  nodeId     <- o .: "id"
  nodeLabels <- o .: "labels"
  nodeElemId <- o .: "element_id"
  propsObj   <- o .: "properties" >>= Aeson.withObject "properties" pure
  pure (nodeId, nodeLabels, nodeElemId, propsObj)

nodeFromShell :: (Int64, V.Vector T.Text, T.Text, Aeson.Object) -> Parser Node
nodeFromShell (nodeId, nodeLabels, nodeElemId, propsObj) = do
  nodeProps <- propsFromObject propsObj
  pure Node
    { id         = nodeId
    , labels     = nodeLabels
    , properties = nodeProps
    , element_id = nodeElemId
    }

parseNode :: Bool -> Aeson.Value -> Parser Node
parseNode strict v = parseNodeShell strict v >>= nodeFromShell

instance ToJSON Node where
  toJSON Node{..} = Aeson.object
    [ "id"         .= id
    , "labels"     .= labels
    , "properties" .= propsToValue properties
    , "element_id" .= element_id
    ]

instance FromJSON Node where
  parseJSON = parseNode False


parseRelationship :: Bool -> Aeson.Value -> Parser Relationship
parseRelationship strict = Aeson.withObject "Relationship" $ \o -> do
  guard (not strict || KM.size o == 8)
  relId       <- o .: "id"
  startId     <- o .: "startNodeId"
  endId       <- o .: "endNodeId"
  relType     <- o .: "type"
  relElemId   <- o .: "element_id"
  startElemId <- o .: "start_node_element_id"
  endElemId   <- o .: "end_node_element_id"
  propsObj    <- o .: "properties" >>= Aeson.withObject "properties" pure
  relProps    <- propsFromObject propsObj
  pure Relationship
    { id                    = relId
    , startNodeId           = startId
    , endNodeId             = endId
    , type_                 = relType
    , properties            = relProps
    , element_id            = relElemId
    , start_node_element_id = startElemId
    , end_node_element_id   = endElemId
    }

instance ToJSON Relationship where
  toJSON Relationship{..} = Aeson.object
    [ "id"                    .= id
    , "startNodeId"           .= startNodeId
    , "endNodeId"             .= endNodeId
    , "type"                  .= type_
    , "properties"            .= propsToValue properties
    , "element_id"            .= element_id
    , "start_node_element_id" .= start_node_element_id
    , "end_node_element_id"   .= end_node_element_id
    ]

instance FromJSON Relationship where
  parseJSON = parseRelationship False


parseURelShell :: Bool -> Aeson.Value -> Parser (Int64, T.Text, T.Text, Aeson.Object)
parseURelShell strict = Aeson.withObject "UnboundRelationship" $ \o -> do
  guard (not strict || KM.size o == 4)
  relId     <- o .: "id"
  relType   <- o .: "type"
  relElemId <- o .: "element_id"
  propsObj  <- o .: "properties" >>= Aeson.withObject "properties" pure
  pure (relId, relType, relElemId, propsObj)

urelFromShell :: (Int64, T.Text, T.Text, Aeson.Object) -> Parser UnboundRelationship
urelFromShell (relId, relType, relElemId, propsObj) = do
  relProps <- propsFromObject propsObj
  pure UnboundRelationship
    { id         = relId
    , type_      = relType
    , properties = relProps
    , element_id = relElemId
    }

parseUnboundRelationship :: Bool -> Aeson.Value -> Parser UnboundRelationship
parseUnboundRelationship strict v = parseURelShell strict v >>= urelFromShell

instance ToJSON UnboundRelationship where
  toJSON UnboundRelationship{..} = Aeson.object
    [ "id"         .= id
    , "type"       .= type_
    , "properties" .= propsToValue properties
    , "element_id" .= element_id
    ]

instance FromJSON UnboundRelationship where
  parseJSON = parseUnboundRelationship False


parsePath :: Bool -> Aeson.Value -> Parser Path
parsePath strict = Aeson.withObject "Path" $ \o -> do
  guard (not strict || KM.size o == 3)
  pathIndices <- o .: "indices"
  rawNodes    <- o .: "nodes"
  rawRels     <- o .: "relationships"
  nodeShells  <- traverse (parseNodeShell strict) rawNodes
  relShells   <- traverse (parseURelShell strict) rawRels
  pathNodes   <- traverse nodeFromShell nodeShells
  pathRels    <- traverse urelFromShell relShells
  pure Path { nodes = pathNodes, rels = pathRels, indices = pathIndices }

instance ToJSON Path where
  toJSON Path{..} = Aeson.object
    [ "nodes"         .= nodes
    , "relationships" .= rels
    , "indices"       .= indices
    ]

instance FromJSON Path where
  parseJSON = parsePath False


instance ToJSON Date where
  toJSON Date{..} = Aeson.object ["days" .= days]

instance FromJSON Date where
  parseJSON = Aeson.withObject "Date" $ \o -> Date <$> o .: "days"


instance ToJSON Time where
  toJSON Time{..} = Aeson.object
    [ "nanoseconds"       .= nanoseconds
    , "tz_offset_seconds" .= tz_offset_seconds
    ]

instance FromJSON Time where
  parseJSON = Aeson.withObject "Time" $ \o ->
    Time <$> o .: "nanoseconds" <*> o .: "tz_offset_seconds"


instance ToJSON LocalTime where
  toJSON LocalTime{..} = Aeson.object ["nanoseconds" .= nanoseconds]

instance FromJSON LocalTime where
  parseJSON = Aeson.withObject "LocalTime" $ \o -> LocalTime <$> o .: "nanoseconds"


instance ToJSON DateTime where
  toJSON DateTime{..} = Aeson.object
    [ "seconds"           .= seconds
    , "nanoseconds"       .= nanoseconds
    , "tz_offset_seconds" .= tz_offset_seconds
    ]

instance FromJSON DateTime where
  parseJSON = Aeson.withObject "DateTime" $ \o ->
    DateTime <$> o .: "seconds" <*> o .: "nanoseconds" <*> o .: "tz_offset_seconds"


instance ToJSON DateTimeZoneId where
  toJSON DateTimeZoneId{..} = Aeson.object
    [ "seconds"     .= seconds
    , "nanoseconds" .= nanoseconds
    , "tz_id"       .= tz_id
    ]

instance FromJSON DateTimeZoneId where
  parseJSON = Aeson.withObject "DateTimeZoneId" $ \o ->
    DateTimeZoneId <$> o .: "seconds" <*> o .: "nanoseconds" <*> o .: "tz_id"


instance ToJSON LocalDateTime where
  toJSON LocalDateTime{..} = Aeson.object
    [ "seconds"     .= seconds
    , "nanoseconds" .= nanoseconds
    ]

instance FromJSON LocalDateTime where
  parseJSON = Aeson.withObject "LocalDateTime" $ \o ->
    LocalDateTime <$> o .: "seconds" <*> o .: "nanoseconds"


instance ToJSON Duration where
  toJSON Duration{..} = Aeson.object
    [ "months"      .= months
    , "days"        .= days
    , "seconds"     .= seconds
    , "nanoseconds" .= nanoseconds
    ]

instance FromJSON Duration where
  parseJSON = Aeson.withObject "Duration" $ \o ->
    Duration <$> o .: "months" <*> o .: "days" <*> o .: "seconds" <*> o .: "nanoseconds"


instance ToJSON Point2D where
  toJSON Point2D{..} = Aeson.object
    [ "srid" .= srid
    , "x"    .= x
    , "y"    .= y
    ]

instance FromJSON Point2D where
  parseJSON = Aeson.withObject "Point2D" $ \o ->
    Point2D <$> o .: "srid" <*> o .: "x" <*> o .: "y"


instance ToJSON Point3D where
  toJSON Point3D{..} = Aeson.object
    [ "srid" .= srid
    , "x"    .= x
    , "y"    .= y
    , "z"    .= z
    ]

instance FromJSON Point3D where
  parseJSON = Aeson.withObject "Point3D" $ \o ->
    Point3D <$> o .: "srid" <*> o .: "x" <*> o .: "y" <*> o .: "z"


instance ToJSON Bolt where
  toJSON = \case
    BoltNull                  -> Aeson.Null
    BoltBoolean b             -> Aeson.Bool b
    BoltInteger n             -> Aeson.Number (fromIntegral n)
    BoltFloat d
      | isNaN d || isInfinite d -> Aeson.Null
      | otherwise               -> Aeson.Number (fromFloatDigits d)
    BoltBytes bs              -> Aeson.object ["bytes" .= TE.decodeLatin1 (B64.encode bs)]
    BoltString t              -> Aeson.String t
    BoltList v                -> toJSON v
    BoltDictionary m          -> toJSON m
    BoltNode n                -> Aeson.object ["node" .= n]
    BoltRelationship r        -> Aeson.object ["relationship" .= r]
    BoltUnboundRelationship r -> Aeson.object ["unboundRelationship" .= r]
    BoltPath p                -> Aeson.object ["path" .= p]
    BoltDate d                -> Aeson.object ["date" .= d]
    BoltTime t                -> Aeson.object ["time" .= t]
    BoltLocalTime t           -> Aeson.object ["localTime" .= t]
    BoltDateTime dt           -> Aeson.object ["dateTime" .= dt]
    BoltDateTimeZoneId dt     -> Aeson.object ["dateTimeZoneId" .= dt]
    BoltLocalDateTime dt      -> Aeson.object ["localDateTime" .= dt]
    BoltDuration d            -> Aeson.object ["duration" .= d]
    BoltPoint2D p             -> Aeson.object ["point2d" .= p]
    BoltPoint3D p             -> Aeson.object ["point3d" .= p]
    BoltStruct tag (BoltStructFields fs) ->
      Aeson.object ["structure" .= Aeson.object ["tag" .= tag, "fields" .= fs]]

-- | Note: JSON cannot distinguish @BoltFloat 1.0@ from @BoltInteger 1@.
-- Whole-number floats round-trip as 'BoltInteger'. For lossless serialization,
-- use the PackStream wire format instead.
instance FromJSON Bolt where
  parseJSON = \case
    Aeson.Null     -> pure BoltNull
    Aeson.Bool b   -> pure (BoltBoolean b)
    Aeson.Number n -> pure (scientificToBolt n)
    Aeson.String t -> pure (BoltString t)
    Aeson.Array v  -> BoltList <$> traverse parseJSON v
    Aeson.Object obj -> case KM.toList obj of
      [(key, val)] -> tryTypedBolt (Key.toText key) val <|> parseBoltDictionary obj
      _            -> parseBoltDictionary obj

parseBoltBytes :: Aeson.Value -> Parser Bolt
parseBoltBytes (Aeson.String b64) = case B64.decode (TE.encodeUtf8 b64) of
  Right bs -> pure (BoltBytes bs)
  Left _   -> fail "invalid base64 in bytes"
parseBoltBytes _ = fail "expected base64 string for bytes"

parseBoltDictionary :: KM.KeyMap Aeson.Value -> Parser Bolt
parseBoltDictionary = fmap BoltDictionary . traverse parseJSON . KM.toHashMapText


-- = Bolt value extractors

-- | Extract a null value.
asNull :: Bolt -> Maybe ()
asNull BoltNull = Just ()
asNull _        = Nothing

-- | Extract a boolean value.
asBool :: Bolt -> Maybe Bool
asBool (BoltBoolean b) = Just b
asBool _               = Nothing

-- | Extract a signed 64-bit integer value.
asInt :: Bolt -> Maybe Int64
asInt (BoltInteger i) = Just i
asInt _               = Nothing

-- | Extract a floating-point value.
asFloat :: Bolt -> Maybe Double
asFloat (BoltFloat d) = Just d
asFloat _             = Nothing

-- | Extract a byte string value.
asBytes :: Bolt -> Maybe BS.ByteString
asBytes (BoltBytes b) = Just b
asBytes _             = Nothing

-- | Extract a text value.
asText :: Bolt -> Maybe T.Text
asText (BoltString t) = Just t
asText _              = Nothing

-- | Extract a list value.
asList :: Bolt -> Maybe (V.Vector Bolt)
asList (BoltList v) = Just v
asList _            = Nothing

-- | Extract a dictionary value.
asDict :: Bolt -> Maybe (HM.HashMap T.Text Bolt)
asDict (BoltDictionary m) = Just m
asDict _                  = Nothing

-- | Extract a node value.
asNode :: Bolt -> Maybe Node
asNode (BoltNode n) = Just n
asNode _            = Nothing

-- | Extract a relationship value.
asRelationship :: Bolt -> Maybe Relationship
asRelationship (BoltRelationship r) = Just r
asRelationship _                    = Nothing

-- | Extract an unbound relationship value.
asUnboundRelationship :: Bolt -> Maybe UnboundRelationship
asUnboundRelationship (BoltUnboundRelationship r) = Just r
asUnboundRelationship _                           = Nothing

-- | Extract a path value.
asPath :: Bolt -> Maybe Path
asPath (BoltPath p) = Just p
asPath _            = Nothing

-- | Extract a date value.
asDate :: Bolt -> Maybe Date
asDate (BoltDate d) = Just d
asDate _            = Nothing

-- | Extract an offset time value.
asTime :: Bolt -> Maybe Time
asTime (BoltTime t) = Just t
asTime _            = Nothing

-- | Extract a local time value.
asLocalTime :: Bolt -> Maybe LocalTime
asLocalTime (BoltLocalTime t) = Just t
asLocalTime _                 = Nothing

-- | Extract an offset date-time value.
asDateTime :: Bolt -> Maybe DateTime
asDateTime (BoltDateTime dt) = Just dt
asDateTime _                 = Nothing

-- | Extract a named-timezone date-time value.
asDateTimeZoneId :: Bolt -> Maybe DateTimeZoneId
asDateTimeZoneId (BoltDateTimeZoneId dt) = Just dt
asDateTimeZoneId _                       = Nothing

-- | Extract a local date-time value.
asLocalDateTime :: Bolt -> Maybe LocalDateTime
asLocalDateTime (BoltLocalDateTime dt) = Just dt
asLocalDateTime _                      = Nothing

-- | Extract a duration value.
asDuration :: Bolt -> Maybe Duration
asDuration (BoltDuration d) = Just d
asDuration _                = Nothing

-- | Extract a 2D spatial point value.
asPoint2D :: Bolt -> Maybe Point2D
asPoint2D (BoltPoint2D p) = Just p
asPoint2D _               = Nothing

-- | Extract a 3D spatial point value.
asPoint3D :: Bolt -> Maybe Point3D
asPoint3D (BoltPoint3D p) = Just p
asPoint3D _               = Nothing

-- | Extract an unrecognized PackStream structure tag and its field vector.
asStructure :: Bolt -> Maybe (Tag, V.Vector Bolt)
asStructure (BoltStructure tag fs) = Just (tag, fs)
asStructure _                      = Nothing
