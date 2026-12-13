-- | Typed plan and profile trees from @EXPLAIN@\/@PROFILE@ queries.
module Database.Bolty.Plan
  ( PlanNode(..)
  , ProfileNode(..)
  , parsePlan
  , parseProfile
  , renderPlan
  , renderProfile
  ) where

import           Prelude

import           Data.Aeson                       (ToJSON(..), (.=))
import qualified Data.Aeson                       as Aeson
import qualified Data.HashMap.Strict              as HM
import           Data.Int                         (Int64)
import           Data.Kind                        (Type)
import           Data.Maybe                       (fromMaybe)
import           Data.PackStream.Ps               (Ps(..))
import qualified Data.Text                        as T
import qualified Data.Text.Lazy                   as TL
import qualified Data.Text.Lazy.Builder           as TLB
import qualified Data.Text.Lazy.Builder.Int       as TLBI
import qualified Data.Text.Lazy.Builder.RealFloat as TLBR
import qualified Data.Vector                      as V

import           Database.Bolty.Aeson       (propsToAeson)


-- | A node in the query execution plan tree (from @EXPLAIN@).
type PlanNode :: Type
data PlanNode = PlanNode
  { pnOperatorType  :: !T.Text
  , pnArguments     :: !(HM.HashMap T.Text Ps)
  , pnIdentifiers   :: !(V.Vector T.Text)
  , pnEstimatedRows :: {-# UNPACK #-} !Double
  , pnChildren      :: !(V.Vector PlanNode)
  } deriving stock (Show, Eq)

instance ToJSON PlanNode where
  toJSON PlanNode{..} = Aeson.object
    [ "operator"       .= pnOperatorType
    , "estimated_rows" .= pnEstimatedRows
    , "identifiers"    .= pnIdentifiers
    , "arguments"      .= propsToAeson pnArguments
    , "children"       .= pnChildren
    ]
  toEncoding PlanNode{..} = Aeson.pairs
    (  "operator"       .= pnOperatorType
    <> "estimated_rows" .= pnEstimatedRows
    <> "identifiers"    .= pnIdentifiers
    <> "arguments"      .= propsToAeson pnArguments
    <> "children"       .= pnChildren
    )


-- | A node in the query profile tree (from @PROFILE@).
-- Extends 'PlanNode' with actual execution statistics.
type ProfileNode :: Type
data ProfileNode = ProfileNode
  { prOperatorType    :: !T.Text
  , prArguments       :: !(HM.HashMap T.Text Ps)
  , prIdentifiers     :: !(V.Vector T.Text)
  , prEstimatedRows   :: {-# UNPACK #-} !Double
  , prDbHits          :: {-# UNPACK #-} !Int64
  , prRows            :: {-# UNPACK #-} !Int64
  , prPageCacheHits   :: {-# UNPACK #-} !Int64
  , prPageCacheMisses :: {-# UNPACK #-} !Int64
  , prTime            :: {-# UNPACK #-} !Int64
  -- ^ Operator execution time in microseconds.
  , prChildren        :: !(V.Vector ProfileNode)
  } deriving stock (Show, Eq)

instance ToJSON ProfileNode where
  toJSON ProfileNode{..} = Aeson.object
    [ "operator"          .= prOperatorType
    , "estimated_rows"    .= prEstimatedRows
    , "db_hits"           .= prDbHits
    , "rows"              .= prRows
    , "page_cache_hits"   .= prPageCacheHits
    , "page_cache_misses" .= prPageCacheMisses
    , "time_us"           .= prTime
    , "identifiers"       .= prIdentifiers
    , "arguments"         .= propsToAeson prArguments
    , "children"          .= prChildren
    ]
  toEncoding ProfileNode{..} = Aeson.pairs
    (  "operator"          .= prOperatorType
    <> "estimated_rows"    .= prEstimatedRows
    <> "db_hits"           .= prDbHits
    <> "rows"              .= prRows
    <> "page_cache_hits"   .= prPageCacheHits
    <> "page_cache_misses" .= prPageCacheMisses
    <> "time_us"           .= prTime
    <> "identifiers"       .= prIdentifiers
    <> "arguments"         .= propsToAeson prArguments
    <> "children"          .= prChildren
    )


-- | Parse the raw @plan@ field from @PULL@ @SUCCESS@ metadata into a typed 'PlanNode' tree.
parsePlan :: Maybe Ps -> Maybe PlanNode
parsePlan Nothing                 = Nothing
parsePlan (Just (PsDictionary m)) = parsePlanDict m
parsePlan (Just _)                = Nothing


-- | Parse the raw @profile@ field from @PULL@ @SUCCESS@ metadata into a typed 'ProfileNode' tree.
parseProfile :: Maybe Ps -> Maybe ProfileNode
parseProfile Nothing                 = Nothing
parseProfile (Just (PsDictionary m)) = parseProfileDict m
parseProfile (Just _)                = Nothing


parseCommonFields :: HM.HashMap T.Text Ps -> Maybe (T.Text, HM.HashMap T.Text Ps, V.Vector T.Text, Double)
parseCommonFields m = do
  opType <- lookupText "operatorType" m
  let args = case HM.lookup "args" m of
               Just (PsDictionary a) -> a
               _                     -> HM.empty
      idents = case HM.lookup "identifiers" m of
                 Just (PsList v) -> V.mapMaybe extractText v
                 _               -> V.empty
      estRows = case lookupDoubleMaybe "EstimatedRows" args of
                  Just d  -> d
                  Nothing -> fromMaybe 0.0 (lookupDoubleMaybe "estimatedRows" m)
  Just (opType, args, idents, estRows)


parsePlanDict :: HM.HashMap T.Text Ps -> Maybe PlanNode
parsePlanDict m = do
  (opType, args, idents, estRows) <- parseCommonFields m
  let children = case HM.lookup "children" m of
                   Just (PsList v) -> V.mapMaybe parsePlanPs v
                   _               -> V.empty
  Just PlanNode
    { pnOperatorType  = opType
    , pnArguments     = args
    , pnIdentifiers   = idents
    , pnEstimatedRows = estRows
    , pnChildren      = children
    }


parsePlanPs :: Ps -> Maybe PlanNode
parsePlanPs (PsDictionary m) = parsePlanDict m
parsePlanPs _                = Nothing


parseProfileDict :: HM.HashMap T.Text Ps -> Maybe ProfileNode
parseProfileDict m = do
  (opType, args, idents, estRows) <- parseCommonFields m
  let children = case HM.lookup "children" m of
                   Just (PsList v) -> V.mapMaybe parseProfilePs v
                   _               -> V.empty
  Just ProfileNode
    { prOperatorType    = opType
    , prArguments       = args
    , prIdentifiers     = idents
    , prEstimatedRows   = estRows
    , prDbHits          = lookupInt64OrZero "dbHits" m
    , prRows            = lookupInt64OrZero "rows" m
    , prPageCacheHits   = lookupInt64OrZero "pageCacheHits" m
    , prPageCacheMisses = lookupInt64OrZero "pageCacheMisses" m
    , prTime            = lookupInt64OrZero "time" m
    , prChildren        = children
    }


parseProfilePs :: Ps -> Maybe ProfileNode
parseProfilePs (PsDictionary m) = parseProfileDict m
parseProfilePs _                = Nothing


lookupText :: T.Text -> HM.HashMap T.Text Ps -> Maybe T.Text
lookupText key m = case HM.lookup key m of
  Just (PsString t) -> Just t
  _                 -> Nothing


extractText :: Ps -> Maybe T.Text
extractText (PsString t) = Just t
extractText _            = Nothing


lookupDoubleMaybe :: T.Text -> HM.HashMap T.Text Ps -> Maybe Double
lookupDoubleMaybe key m = case HM.lookup key m of
  Just (PsFloat d)   -> Just d
  Just (PsInteger n) -> Just (fromIntegral n)
  _                  -> Nothing


lookupInt64OrZero :: T.Text -> HM.HashMap T.Text Ps -> Int64
lookupInt64OrZero key m = case HM.lookup key m of
  Just (PsInteger n) -> n
  _                  -> 0


-- | Render a 'PlanNode' tree as an indented text block. Each child is
-- indented two spaces deeper than its parent. Identifier vectors (the
-- @vars:@ line) are shown when non-empty so a reader can match
-- variables to operators.
--
-- Operator arguments ('pnArguments') are intentionally dropped for
-- terseness. Pass @0@ for the initial @depth@ (negative depths clamp to @0@).
-- Suitable for printing the result of 'Database.Bolty.queryExplain'.
--
-- Example output:
--
-- > + ProduceResults  (~1.0 rows)
-- >     vars: u, name
-- >   + Projection  (~1.0 rows)
-- >       vars: u, name
-- >     + NodeUniqueIndexSeek  (~1.0 rows)
-- >         vars: u
renderPlan :: Int -> PlanNode -> T.Text
renderPlan depth = TL.toStrict . TLB.toLazyText . go (max 0 depth)
  where
    go :: Int -> PlanNode -> TLB.Builder
    go d (PlanNode op _args idents est children) =
      let indent = TLB.fromText (T.replicate d "  ")
          header = indent <> "+ " <> TLB.fromText op
                 <> "  (~" <> TLBR.realFloat est <> " rows)\n"
          idLine = renderVarsLine indent idents
          kids   = foldMap (go (d + 1)) children
      in header <> idLine <> kids


-- | Render a 'ProfileNode' tree as an indented text block matching
-- 'renderPlan'\'s layout, extended with actual execution statistics
-- (@rows@, @db_hits@, @est@, @time_us@).
--
-- Pass @0@ for the initial @depth@ (negative depths clamp to @0@).
-- Suitable for printing the result of 'Database.Bolty.queryProfile'.
--
-- Example output:
--
-- > + ProduceResults  (rows=1, db_hits=2, est=1.0, time_us=45)
-- >     vars: u, name
-- >   + NodeUniqueIndexSeek  (rows=1, db_hits=2, est=1.0, time_us=30)
-- >       vars: u
renderProfile :: Int -> ProfileNode -> T.Text
renderProfile depth = TL.toStrict . TLB.toLazyText . go (max 0 depth)
  where
    go :: Int -> ProfileNode -> TLB.Builder
    go d pn =
      let indent = TLB.fromText (T.replicate d "  ")
          header = indent <> "+ " <> TLB.fromText (prOperatorType pn)
                 <> "  (rows=" <> TLBI.decimal (prRows pn)
                 <> ", db_hits=" <> TLBI.decimal (prDbHits pn)
                 <> ", est=" <> TLBR.realFloat (prEstimatedRows pn)
                 <> ", time_us=" <> TLBI.decimal (prTime pn)
                 <> ")\n"
          idLine = renderVarsLine indent (prIdentifiers pn)
          kids   = foldMap (go (d + 1)) (prChildren pn)
      in header <> idLine <> kids


renderVarsLine :: TLB.Builder -> V.Vector T.Text -> TLB.Builder
renderVarsLine indent idents
  | V.null idents = mempty
  | otherwise     = indent <> "    vars: " <> TLB.fromText (T.intercalate ", " (V.toList idents)) <> "\n"
