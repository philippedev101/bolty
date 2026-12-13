-- | Type-safe, pre-compiled decoding of query result records.
--
-- Instead of manually pattern-matching on 'Bolt' values, build composable
-- 'Decode' and 'RowDecoder' values that resolve column names once per result
-- set and validate types at extraction time.
--
-- @
-- import Data.Int (Int64)
-- import Data.Text (Text)
-- import Database.Bolty.Decode
--
-- data Person = Person { pName :: Text, pAge :: Int64 }
--
-- personDecoder :: 'RowDecoder' Person
-- personDecoder = Person
--   \<$\> 'field' \"name\" 'text'
--   \<*\> 'field' \"age\"  'int64'
-- @
module Database.Bolty.Decode
  ( DecodeError(..)
  , renderDecodeError
  , Decode(..)
  , RowDecoder(..)
  , FromBolt(..)
    -- * Combinators
  , raw
  , failDecode
  , refine
  , refineRow
    -- * Primitive decoders
  , bool, int, int64, float, text, bytes, nullable, list, dict
    -- * UUID decoder
  , uuid
    -- * Temporal decoders
  , utcTime, zonedTime, localDateTime, day, timeOfDay, offsetTime, dateTimeZoneId, duration
    -- * Spatial decoders
  , point2D, point3D
    -- * Aeson decoder
  , aesonValue
    -- * Node property decoders
  , nodeProperty, nodePropertyOptional, nodeLabels, nodeProperties
    -- * Graph type decoders
  , node, relationship, path
    -- * Record-level decoders
  , column, field
    -- * Running decoders
  , decodeRow, decodeRows, decodeRowsEither
    -- * Re-exported value converters
  , psToBolt, boltToPs
  ) where

import           Control.Applicative        ((<|>))
import           Control.Exception          (Exception(..))
import           Data.Aeson                 (ToJSON(..))
import qualified Data.Aeson                 as Aeson
import           Data.Bits                  (toIntegralSized)
import qualified Data.ByteString            as BS
import           Data.Fixed                 (Fixed(..), Pico)
import qualified Data.HashMap.Strict        as HM
import           Data.Int                   (Int64)
import           Data.Kind                  (Constraint, Type)
import           Data.PackStream.Ps         (Ps)
import qualified Data.Text                  as T
import qualified Data.Text.Lazy             as TL
import qualified Data.Text.Lazy.Builder     as TLB
import qualified Data.Text.Lazy.Builder.Int as TLBI
import           Data.Time.Calendar         (Day, addDays, fromGregorian)
import           Data.Time.Clock            (UTCTime, picosecondsToDiffTime,
                                             secondsToNominalDiffTime)
import           Data.Time.Clock.POSIX      (posixSecondsToUTCTime)
import           Data.Time.Format.ISO8601   (iso8601ParseM)
import qualified Data.Time.LocalTime        as TLocal
import qualified Data.UUID.Types            as UUID
import qualified Data.Vector                as V

import           Database.Bolty.Record      (Record)
import           Database.Bolty.Util        (showDecimal, showHexWord8)
import           Database.Bolty.Value.Type


-- | Errors that can occur when decoding a 'Bolt' value or record row.
type DecodeError :: Type
data DecodeError
  = TypeMismatch !T.Text !T.Text
  -- ^ The value had a different type than expected (expected, got).
  | MissingField !T.Text
  -- ^ A named field was not present in the column list or node properties.
  | IndexOutOfBounds {-# UNPACK #-} !Int {-# UNPACK #-} !Int
  -- ^ Column index was out of range (requested index, actual length).
  | EmptyResultSet
  -- ^ The result set contained no records.
  | DecodeFailure !T.Text
  -- ^ Domain-level validation or range failure (e.g. from 'refine', 'failDecode',
  -- or out-of-range temporal fields).
  deriving stock (Show, Eq)

instance Exception DecodeError where
  displayException = T.unpack . renderDecodeError

-- | Render a 'DecodeError' as concise human-readable t'Data.Text.Text'.
renderDecodeError :: DecodeError -> T.Text
renderDecodeError = TL.toStrict . TLB.toLazyText . \case
  TypeMismatch expected got ->
    "TypeMismatch {expected = \"" <> TLB.fromText expected <> "\", got = \"" <> TLB.fromText got <> "\"}"
  MissingField f ->
    "MissingField \"" <> TLB.fromText f <> "\""
  IndexOutOfBounds i len ->
    "IndexOutOfBounds " <> TLBI.decimal i <> " " <> TLBI.decimal len
  EmptyResultSet ->
    "EmptyResultSet"
  DecodeFailure msg ->
    "DecodeFailure \"" <> TLB.fromText msg <> "\""


-- | A decoder for a single 'Bolt' value.
type Decode :: Type -> Type
type role Decode representational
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


-- * Combinators

-- | Return the raw 'Bolt' cell unchanged.
raw :: Decode Bolt
raw = Decode Right

-- | Unconditionally fail decoding with a domain error message ('DecodeFailure').
failDecode :: T.Text -> Decode a
failDecode msg = Decode (\_ -> Left (DecodeFailure msg))

-- | Validate or transform the output of a 'Decode', converting @Left msg@ into
-- 'DecodeFailure'.
refine :: (a -> Either T.Text b) -> Decode a -> Decode b
refine check (Decode f) = Decode $ \b ->
  f b >>= either (Left . DecodeFailure) Right . check

-- | Validate or transform the output of a compiled 'RowDecoder', converting
-- @Left msg@ into 'DecodeFailure' while preserving @O(1)@ column compilation.
refineRow :: (a -> Either T.Text b) -> RowDecoder a -> RowDecoder b
refineRow check (RowDecoder compile) = RowDecoder $ \cols -> do
  run <- compile cols
  pure $ \rec -> run rec >>= either (Left . DecodeFailure) Right . check


-- | Helper to build a decoder from an extractor function.
fromExtractor :: T.Text -> (Bolt -> Maybe a) -> Decode a
fromExtractor name extract = Decode $ \b ->
  case extract b of
    Just a  -> Right a
    Nothing -> Left $ TypeMismatch name (boltTypeName b)

boltTypeName :: Bolt -> T.Text
boltTypeName = \case
  BoltNull                  -> "Null"
  BoltBoolean _             -> "Boolean"
  BoltInteger _             -> "Integer"
  BoltFloat _               -> "Float"
  BoltBytes _               -> "Bytes"
  BoltString _              -> "String"
  BoltList _                -> "List"
  BoltDictionary _          -> "Dictionary"
  BoltNode _                -> "Node"
  BoltRelationship _        -> "Relationship"
  BoltUnboundRelationship _ -> "UnboundRelationship"
  BoltPath _                -> "Path"
  BoltDate _                -> "Date"
  BoltTime _                -> "Time"
  BoltLocalTime _           -> "LocalTime"
  BoltDateTime _            -> "DateTime"
  BoltDateTimeZoneId _      -> "DateTimeZoneId"
  BoltLocalDateTime _       -> "LocalDateTime"
  BoltDuration _            -> "Duration"
  BoltPoint2D _             -> "Point2D"
  BoltPoint3D _             -> "Point3D"
  BoltStructure tag _       -> "Structure(" <> showHexWord8 tag <> ")"


-- * Primitive decoders

-- | Decode a 'BoltBoolean'.
bool :: Decode Bool
bool = fromExtractor "Boolean" asBool

-- | Decode a 'BoltInteger' as a bounded 'Int' using 'Data.Bits.toIntegralSized'.
-- Fails with 'DecodeFailure' if the 64-bit integer does not fit in 'Int'
-- (for example on 32-bit platforms).
int :: Decode Int
int = Decode $ \b -> case asInt b of
  Just n -> case toIntegralSized n of
    Just i  -> Right i
    Nothing -> Left $ DecodeFailure ("Int out of range: " <> showDecimal n)
  Nothing -> Left $ TypeMismatch "Integer" (boltTypeName b)

-- | Decode a 'BoltInteger' as a signed 64-bit 'Int64'.
int64 :: Decode Int64
int64 = fromExtractor "Integer" asInt

-- | Decode a 'BoltFloat'.
float :: Decode Double
float = fromExtractor "Float" asFloat

-- | Decode a 'BoltString'.
text :: Decode T.Text
text = fromExtractor "String" asText

-- | Decode a 'BoltBytes'.
bytes :: Decode BS.ByteString
bytes = fromExtractor "Bytes" asBytes

-- | Make a decoder nullable: returns 'Nothing' for 'BoltNull', otherwise applies
-- the inner decoder.
nullable :: Decode a -> Decode (Maybe a)
nullable (Decode f) = Decode $ \case
  BoltNull -> Right Nothing
  b        -> Just <$> f b

-- | Decode a 'BoltList', applying the element decoder to each item.
list :: Decode a -> Decode (V.Vector a)
list (Decode f) = Decode $ \case
  BoltList v -> traverse f v
  b          -> Left $ TypeMismatch "List" (boltTypeName b)

-- | Decode a 'BoltDictionary'.
dict :: Decode (HM.HashMap T.Text Bolt)
dict = fromExtractor "Dictionary" asDict


-- * UUID decoder

-- | Decode a t'Data.UUID.Types.UUID' from a 'BoltString'.
uuid :: Decode UUID.UUID
uuid = Decode $ \case
  BoltString t -> case UUID.fromText t of
    Just u  -> Right u
    Nothing -> Left $ TypeMismatch "UUID" ("String (invalid UUID: " <> t <> ")")
  b -> Left $ TypeMismatch "UUID (String)" (boltTypeName b)


-- * Temporal decoders

validateSecondNanos :: T.Text -> Int64 -> Either DecodeError Int64
validateSecondNanos label ns
  | ns >= 0 && ns < 1_000_000_000 = Right ns
  | otherwise = Left $ DecodeFailure (label <> ": nanoseconds out of range [0, 999999999]: " <> showDecimal ns)

validateDayNanos :: T.Text -> Int64 -> Either DecodeError TLocal.TimeOfDay
validateDayNanos label ns
  | ns >= 0 && ns < 86_400_000_000_000 =
      Right $ TLocal.timeToTimeOfDay (picosecondsToDiffTime (toInteger ns * 1_000))
  | otherwise =
      Left $ DecodeFailure (label <> ": nanoseconds out of range [0, 86399999999999]: " <> showDecimal ns)

validateOffsetBounds :: T.Text -> Int64 -> Either DecodeError ()
validateOffsetBounds label offSecs
  | offSecs >= -64_800 && offSecs <= 64_800 = Right ()
  | otherwise =
      Left $ DecodeFailure (label <> ": timezone offset seconds out of range [-64800, 64800]: " <> showDecimal offSecs)

validateOffsetTimeZone :: T.Text -> Int64 -> Either DecodeError TLocal.TimeZone
validateOffsetTimeZone label offSecs = do
  validateOffsetBounds label offSecs
  if offSecs `rem` 60 /= 0
    then Left $ DecodeFailure (label <> ": sub-minute timezone offset not representable in TimeZone: " <> showDecimal offSecs)
    else Right $ TLocal.minutesToTimeZone (fromIntegral (offSecs `quot` 60))

epochToUTCTime :: Int64 -> Int64 -> UTCTime
epochToUTCTime secs nanos =
  let totalPicos = toInteger secs * 1_000_000_000_000 + toInteger nanos * 1_000
  in posixSecondsToUTCTime $ secondsToNominalDiffTime (MkFixed totalPicos :: Pico)

parseISO8601Zoned :: String -> Maybe TLocal.ZonedTime
parseISO8601Zoned s =
  (iso8601ParseM s :: Maybe TLocal.ZonedTime)
    <|> (TLocal.utcToZonedTime TLocal.utc <$> (iso8601ParseM s :: Maybe UTCTime))

-- | Decode a t'Data.Time.Clock.UTCTime' from a timezone-aware 'BoltString'
-- (ISO 8601 with @Z@ or @±HH:MM@ offset), 'BoltDateTime', or
-- 'BoltDateTimeZoneId', preserving nanosecond precision and validating
-- @0 <= nanoseconds < 1_000_000_000@ (and @-64_800 <= tz_offset_seconds <= 64_800@
-- on 'BoltDateTime').
--
-- Intentionally rejects timezone-less 'BoltLocalDateTime'; use 'localDateTime'
-- for wall-clock values without a timezone.
utcTime :: Decode UTCTime
utcTime = Decode $ \case
  BoltString t -> case TLocal.zonedTimeToUTC <$> parseISO8601Zoned (T.unpack t) of
    Just u  -> Right u
    Nothing -> Left $ TypeMismatch "UTCTime" ("String (invalid ISO8601: " <> t <> ")")
  BoltDateTime dt -> do
    ns <- validateSecondNanos "UTCTime" dt.nanoseconds
    validateOffsetBounds "UTCTime" dt.tz_offset_seconds
    Right $ epochToUTCTime dt.seconds ns
  BoltDateTimeZoneId dt -> do
    ns <- validateSecondNanos "UTCTime" dt.nanoseconds
    Right $ epochToUTCTime dt.seconds ns
  b -> Left $ TypeMismatch "UTCTime (String/DateTime/DateTimeZoneId)" (boltTypeName b)

-- | Decode a t'Data.Time.LocalTime.ZonedTime' from a timezone-offset
-- 'BoltString' (ISO 8601 with @Z@ or @±HH:MM@ offset) or 'BoltDateTime',
-- preserving both the UTC instant and fixed timezone offset.
--
-- Rejects 'BoltDateTimeZoneId' (IANA zone names require an external tzdb; use
-- 'utcTime' for the UTC instant or 'dateTimeZoneId' for the raw struct) and
-- timezone-less 'BoltLocalDateTime'.
zonedTime :: Decode TLocal.ZonedTime
zonedTime = Decode $ \case
  BoltString t -> case parseISO8601Zoned (T.unpack t) of
    Just zt -> Right zt
    Nothing -> Left $ TypeMismatch "ZonedTime" ("String (invalid ISO8601: " <> t <> ")")
  BoltDateTime dt -> do
    ns <- validateSecondNanos "ZonedTime" dt.nanoseconds
    tz <- validateOffsetTimeZone "ZonedTime" dt.tz_offset_seconds
    Right $ TLocal.utcToZonedTime tz (epochToUTCTime dt.seconds ns)
  b -> Left $ TypeMismatch "ZonedTime (String/DateTime)" (boltTypeName b)

-- | Decode a timezone-less t'Data.Time.LocalTime.LocalTime' from a 'BoltString'
-- (ISO 8601 local date-time) or 'BoltLocalDateTime', preserving nanosecond
-- precision and validating @0 <= nanoseconds < 1_000_000_000@.
--
-- Intentionally rejects timezone-bearing 'BoltDateTime' and
-- 'BoltDateTimeZoneId' rather than silently stripping timezone information.
localDateTime :: Decode TLocal.LocalTime
localDateTime = Decode $ \case
  BoltString t -> case iso8601ParseM (T.unpack t) of
    Just lt -> Right lt
    Nothing -> Left $ TypeMismatch "LocalTime" ("String (invalid ISO8601: " <> t <> ")")
  BoltLocalDateTime dt -> do
    ns <- validateSecondNanos "LocalDateTime" dt.nanoseconds
    Right $ TLocal.utcToLocalTime TLocal.utc (epochToUTCTime dt.seconds ns)
  b -> Left $ TypeMismatch "LocalDateTime (String/LocalDateTime)" (boltTypeName b)

-- | Decode a t'Data.Time.Calendar.Day' from a 'BoltString' (ISO 8601) or a
-- native 'BoltDate'.
day :: Decode Day
day = Decode $ \case
  BoltString t -> case iso8601ParseM (T.unpack t) of
    Just d  -> Right d
    Nothing -> Left $ TypeMismatch "Day" ("String (invalid ISO8601: " <> t <> ")")
  BoltDate d ->
    Right $ addDays (fromIntegral d.days) (fromGregorian 1970 1 1)
  b -> Left $ TypeMismatch "Day (String/Date)" (boltTypeName b)

-- | Decode a timezone-less t'Data.Time.LocalTime.TimeOfDay' from a 'BoltString'
-- (ISO 8601 local time) or 'BoltLocalTime', validating
-- @0 <= nanoseconds < 86_400_000_000_000@.
--
-- Intentionally rejects offset-bearing 'BoltTime' rather than silently dropping
-- the timezone offset; use 'offsetTime' for 'BoltTime' values.
timeOfDay :: Decode TLocal.TimeOfDay
timeOfDay = Decode $ \case
  BoltString t -> case iso8601ParseM (T.unpack t) of
    Just v  -> Right v
    Nothing -> Left $ TypeMismatch "TimeOfDay" ("String (invalid ISO8601: " <> t <> ")")
  BoltLocalTime lt -> validateDayNanos "TimeOfDay" lt.nanoseconds
  b -> Left $ TypeMismatch "TimeOfDay (String/LocalTime)" (boltTypeName b)

-- | Decode an offset-bearing time as a pair of t'Data.Time.LocalTime.TimeOfDay'
-- and t'Data.Time.LocalTime.TimeZone' from 'BoltTime' or an ISO 8601
-- offset-time 'BoltString' (e.g. @\"12:30:00+02:00\"@ or @\"12:30:00Z\"@).
offsetTime :: Decode (TLocal.TimeOfDay, TLocal.TimeZone)
offsetTime = Decode $ \case
  BoltString t
    | not (T.any (\c -> c == 'T' || c == 't' || c == ' ') t)
    , Just zt <- parseISO8601Zoned ("1970-01-01T" <> T.unpack t)
    , TLocal.localDay (TLocal.zonedTimeToLocalTime zt) == fromGregorian 1970 1 1 ->
        Right (TLocal.localTimeOfDay (TLocal.zonedTimeToLocalTime zt), TLocal.zonedTimeZone zt)
    | otherwise ->
        Left $ TypeMismatch "OffsetTime" ("String (invalid ISO8601 offset time: " <> t <> ")")
  BoltTime t -> do
    tod <- validateDayNanos "OffsetTime" t.nanoseconds
    tz  <- validateOffsetTimeZone "OffsetTime" t.tz_offset_seconds
    Right (tod, tz)
  b -> Left $ TypeMismatch "OffsetTime (String/Time)" (boltTypeName b)

-- | Decode a raw 'DateTimeZoneId' (seconds, nanoseconds, and IANA timezone name).
dateTimeZoneId :: Decode DateTimeZoneId
dateTimeZoneId = fromExtractor "DateTimeZoneId" asDateTimeZoneId

-- | Decode a Neo4j 'Duration'.
duration :: Decode Duration
duration = fromExtractor "Duration" asDuration


-- * Spatial decoders

-- | Decode a 2D spatial point ('Point2D').
point2D :: Decode Point2D
point2D = fromExtractor "Point2D" asPoint2D

-- | Decode a 3D spatial point ('Point3D').
point3D :: Decode Point3D
point3D = fromExtractor "Point3D" asPoint3D


-- * Aeson decoder

-- | Decode any 'Bolt' value to an t'Data.Aeson.Value' using 'Bolt'\'s
-- t'Data.Aeson.ToJSON' instance.
aesonValue :: Decode Aeson.Value
aesonValue = Decode (Right . toJSON)


-- * Node property decoders

-- | Extract a property from a 'BoltNode' by key and decode it.
nodeProperty :: T.Text -> Decode a -> Decode a
nodeProperty key (Decode f) = Decode $ \case
  BoltNode n -> case HM.lookup key n.properties of
    Just ps -> f (psToBolt ps)
    Nothing -> Left $ MissingField key
  b -> Left $ TypeMismatch "Node" (boltTypeName b)

-- | Extract a property from a 'BoltNode' by key, returning 'Nothing' if the key
-- is absent.
nodePropertyOptional :: T.Text -> Decode a -> Decode (Maybe a)
nodePropertyOptional key (Decode f) = Decode $ \case
  BoltNode n -> case HM.lookup key n.properties of
    Just ps -> Just <$> f (psToBolt ps)
    Nothing -> Right Nothing
  b -> Left $ TypeMismatch "Node" (boltTypeName b)

-- | Extract labels from a 'BoltNode'.
nodeLabels :: Decode (V.Vector T.Text)
nodeLabels = Decode $ \case
  BoltNode n -> Right n.labels
  b          -> Left $ TypeMismatch "Node" (boltTypeName b)

-- | Extract the raw properties map from a 'BoltNode'.
nodeProperties :: Decode (HM.HashMap T.Text Ps)
nodeProperties = Decode $ \case
  BoltNode n -> Right n.properties
  b          -> Left $ TypeMismatch "Node" (boltTypeName b)


-- * Graph type decoders

-- | Decode a 'BoltNode'.
node :: Decode Node
node = fromExtractor "Node" asNode

-- | Decode a 'BoltRelationship'.
relationship :: Decode Relationship
relationship = fromExtractor "Relationship" asRelationship

-- | Decode a 'BoltPath'.
path :: Decode Path
path = fromExtractor "Path" asPath


-- * Record-level decoders

-- | A pre-compiled decoder for a full result row.
--
-- Column names referenced via 'field' are resolved once against the result
-- header vector by 'compileRowDecoder', giving @O(1)@ indexed access per row
-- and failing fast with 'MissingField' even on 0-row result sets.
-- Compose multiple columns with 'Applicative', and validate cross-column
-- invariants with 'refineRow'.
type RowDecoder :: Type -> Type
type role RowDecoder representational
newtype RowDecoder a = RowDecoder
  { compileRowDecoder :: V.Vector T.Text -> Either DecodeError (Record -> Either DecodeError a)
  }

instance Functor RowDecoder where
  fmap f (RowDecoder compile) = RowDecoder $ \cols -> do
    run <- compile cols
    pure (fmap f . run)

instance Applicative RowDecoder where
  pure a = RowDecoder $ \_ -> Right (\_ -> Right a)
  RowDecoder compileF <*> RowDecoder compileA = RowDecoder $ \cols -> do
    runF <- compileF cols
    runA <- compileA cols
    pure (\rec -> runF rec <*> runA rec)


-- | Types that can be decoded from a result row without an explicit decoder.
--
-- Implement this for your application types to use 'Database.Bolty.query'
-- without passing a 'RowDecoder' explicitly:
--
-- @
-- data Person = Person { name :: Text, age :: Int64 }
--
-- instance FromBolt Person where
--   rowDecoder = Person \<$\> field \"name\" text \<*\> field \"age\" int64
-- @
type FromBolt :: Type -> Constraint
class FromBolt a where
  rowDecoder :: RowDecoder a


-- | Decode a value at a positional column index. Validates that
-- @0 <= idx < V.length cols@ once during 'compileRowDecoder' so out-of-range
-- indices fail fast with 'IndexOutOfBounds' even on 0-row results.
column :: Int -> Decode a -> RowDecoder a
column !idx (Decode f) = RowDecoder $ \cols ->
  if idx < 0 || idx >= V.length cols
    then Left $ IndexOutOfBounds idx (V.length cols)
    else Right $ \rec ->
      case rec V.!? idx of
        Nothing  -> Left $ IndexOutOfBounds idx (V.length rec)
        Just val -> f val

-- | Decode a value by column name. Column index resolution happens once when
-- 'compileRowDecoder' runs against the query's field vector.
field :: T.Text -> Decode a -> RowDecoder a
field name (Decode f) = RowDecoder $ \cols ->
  case V.elemIndex name cols of
    Nothing   -> Left $ MissingField name
    Just !idx -> Right $ \rec ->
      case rec V.!? idx of
        Nothing  -> Left $ IndexOutOfBounds idx (V.length rec)
        Just val -> f val


-- * Running decoders

-- | Compile a 'RowDecoder' against @cols@ and decode a single record row.
decodeRow :: RowDecoder a -> V.Vector T.Text -> Record -> Either DecodeError a
decodeRow decoder cols rec = compileRowDecoder decoder cols >>= ($ rec)

-- | Compile a 'RowDecoder' once against @cols@ and decode every record in
-- @recs@. Fails fast with 'MissingField' even when @recs@ is empty, and stops
-- on the first per-row 'DecodeError'.
decodeRows :: RowDecoder a -> V.Vector T.Text -> V.Vector Record -> Either DecodeError (V.Vector a)
decodeRows decoder cols recs = do
  run <- compileRowDecoder decoder cols
  V.mapM run recs

-- | Compile a 'RowDecoder' once against @cols@ and decode every record in
-- @recs@, collecting per-row decode failures alongside the offending 'Record'
-- instead of aborting the whole result set.
--
-- Schema-level failures (missing column names in @cols@) are returned in the
-- outer @Left@.
decodeRowsEither
  :: RowDecoder a
  -> V.Vector T.Text
  -> V.Vector Record
  -> Either DecodeError (V.Vector (Either (Record, DecodeError) a))
decodeRowsEither decoder cols recs = do
  run <- compileRowDecoder decoder cols
  Right $ V.map (\rec -> either (\err -> Left (rec, err)) Right (run rec)) recs
