-- | Internal BOLT wire request and response message types and codecs.
--
-- __Stability warning:__ This module is re-exported by
-- "Database.Bolty.Internal" for companion packages and tests. It is /not/ part
-- of the stable public API and may change without a major version bump.
module Database.Bolty.Internal.Wire
  ( -- * Wire request messages
    Request(..)
  , Hello(..)
  , Logon(..)
  , RunExplicitTransaction(..)
  , RunAutoCommitTransaction(..)
  , mkRunAutoCommit
  , mkRunAutoCommitWithMode
  , mkRunAutoCommitWithModeDb
  , Discard(..)
  , Begin(..)
  , txConfigToBegin
  , Pull(..)
  , defaultPull
  , Route(..)
  , RouteExtra(..)
  , RunExtra(..)
  , defaultRunExtra
    -- * Wire response messages
  , Response(..)
  , Failure(..)
  , SuccessRun(..)
  , successFields
  , successTFirst
  , successQid
  , SuccessRunAutoCommitTransaction(..)
  , SuccessRunExplicitTransaction(..)
  , makeResponseRunAutoCommitTransaction
  , SuccessPull(..)
  , makeSuccessPull
  , parseRoutingTable
  , extractBookmark
  ) where

import qualified Data.HashMap.Strict         as HM
import           Data.Int                    (Int64)
import           Data.Kind                   (Type)
import           Data.Maybe                  (catMaybes, fromMaybe, isNothing)
import           Data.PackStream             (PackStream(..), PackStreamError(..), Ps(..), Tag,
                                              decodeField1, lookupOptional, lookupRequired,
                                              renderPackStreamError, structure0, structure1,
                                              structure3, typeMismatch, withDictionary)
import qualified Data.Text                   as T
import qualified Data.Vector                 as V
import           GHC.Generics                (Generic)

import           Database.Bolty.AccessMode   (AccessMode(..))
import           Database.Bolty.Notification (parseNotifications)
import           Database.Bolty.Plan         (parsePlan, parseProfile)
import           Database.Bolty.Record       (Record)
import           Database.Bolty.Stats        (parseStats)
import           Database.Bolty.Types        (QueryMeta(..), Routing(..), RoutingTable(..), Scheme,
                                              TelemetryApi(..), TxConfig(..), UserAgent(..),
                                              decodeSchemeFields, encodeSchemeFields,
                                              routingContextMap)
import           Database.Bolty.Util         (showDecimal)


-- ---------------------------------------------------------------------------
-- Wire request messages
-- ---------------------------------------------------------------------------

-- | A BOLT client request message.
type Request :: Type
data Request
  = RHello !Hello
  | RGoodbye
  | RReset
  | RRunExplicitTransaction !RunExplicitTransaction
  | RRunAutoCommitTransaction !RunAutoCommitTransaction
  | RDiscard !Discard
  | RPull !Pull
  | RBegin !Begin
  | RCommit
  | RRollback
  | RRoute !Route
  | RLogon !Logon
  | RLogoff
  | RTelemetry !TelemetryApi
  deriving stock (Generic)


instance PackStream Request where
  toPs = \case
    RHello hello                 -> structure1 0x01 (toPs hello)
    RGoodbye                     -> structure0 0x02
    RReset                       -> structure0 0x0F
    RRunExplicitTransaction x    -> runExplicitTransactionToPs x
    RRunAutoCommitTransaction x  -> runAutoCommitTransactionToPs x
    RDiscard discard             -> structure1 0x2F (toPs discard)
    RPull pull                   -> structure1 0x3F (toPs pull)
    RBegin begin                 -> structure1 0x11 (toPs begin)
    RCommit                      -> structure0 0x12
    RRollback                    -> structure0 0x13
    RRoute route                 -> routeToPs route
    RLogon logon                 -> structure1 0x6A (logonToPs logon)
    RLogoff                      -> structure0 0x6B
    RTelemetry api               -> structure1 0x54 (PsInteger (telemetryApiToInt api))

  fromPs = \case
    PsStructure 0x01 fields -> RHello <$> decodeField1 0x01 fields
    PsStructure 0x02 fields -> emptyFields 0x02 fields RGoodbye
    PsStructure 0x0F fields -> emptyFields 0x0F fields RReset
    PsStructure 0x10 fields -> fromPsToRunRequest fields
    PsStructure 0x2F fields -> RDiscard <$> decodeField1 0x2F fields
    PsStructure 0x3F fields -> RPull <$> decodeField1 0x3F fields
    PsStructure 0x11 fields -> RBegin <$> decodeField1 0x11 fields
    PsStructure 0x12 fields -> emptyFields 0x12 fields RCommit
    PsStructure 0x13 fields -> emptyFields 0x13 fields RRollback
    PsStructure 0x66 fields -> fromPsToRoute fields
    PsStructure 0x6A fields -> RLogon <$> decodeField1 0x6A fields
    PsStructure 0x6B fields -> emptyFields 0x6B fields RLogoff
    PsStructure 0x54 fields -> fromPsToTelemetry fields
    other                   -> typeMismatch "Request" other


emptyFields :: Tag -> V.Vector Ps -> a -> Either PackStreamError a
emptyFields tag fields val
  | V.null fields = Right val
  | otherwise     = Left $ StructureArityMismatch tag 0 (V.length fields)


fromPsToRunRequest :: V.Vector Ps -> Either PackStreamError Request
fromPsToRunRequest fields
  | V.length fields /= 3 = Left $ StructureArityMismatch 0x10 3 (V.length fields)
  | otherwise = do
      query      :: T.Text              <- fromPs (fields V.! 0)
      parameters :: HM.HashMap T.Text Ps <- fromPs (fields V.! 1)
      extraMap   :: HM.HashMap T.Text Ps <- fromPs (fields V.! 2)
      if HM.null extraMap
        then Right $ RRunExplicitTransaction RunExplicitTransaction { query, parameters, extra = defaultRunExtra }
        else do
          RunExtra{bookmarks, tx_timeout, tx_metadata, mode, db, imp_user} <- decodeTxExtra extraMap
          Right $ RRunAutoCommitTransaction RunAutoCommitTransaction
            { query, parameters, bookmarks, tx_timeout, tx_metadata, mode, db, imp_user }


-- | @HELLO@ message payload for initial handshake authentication.
type Hello :: Type
data Hello = Hello
  { user_agent :: !UserAgent
  , scheme     :: !Scheme
  , routing    :: !Routing
  , patchBolt  :: !Bool
  -- ^ When 'True', include @\"patch_bolt\": [\"utc\"]@ in @HELLO@ (BOLT 4.4 only).
  }
  deriving stock (Generic)

instance PackStream Hello where
  toPs   = helloToPs
  fromPs = helloFromPs


-- | @RUN@ message payload within an explicit transaction.
type RunExplicitTransaction :: Type
data RunExplicitTransaction = RunExplicitTransaction
  { query      :: !T.Text
  , parameters :: !(HM.HashMap T.Text Ps)
  , extra      :: !RunExtra
  }
  deriving stock (Generic)

runExplicitTransactionToPs :: RunExplicitTransaction -> Ps
runExplicitTransactionToPs RunExplicitTransaction{query, parameters, extra} =
  -- Per the Bolt specification, RUN inside an explicit transaction takes an
  -- empty extra dictionary when no extra parameters are specified.
  let extraPs = if isDefaultRunExtra extra then PsDictionary HM.empty else toPs extra
  in structure3 0x10 (toPs query) (toPs parameters) extraPs
  where
    isDefaultRunExtra :: RunExtra -> Bool
    isDefaultRunExtra RunExtra{bookmarks, tx_timeout, tx_metadata, mode, db, imp_user} =
      V.null bookmarks && isNothing tx_timeout && HM.null tx_metadata
      && mode == WriteAccess && isNothing db && isNothing imp_user


-- | Build a 'RunAutoCommitTransaction' with the given query and parameters
-- (defaulting to 'WriteAccess').
mkRunAutoCommit :: T.Text -> HM.HashMap T.Text Ps -> RunAutoCommitTransaction
mkRunAutoCommit = mkRunAutoCommitWithMode WriteAccess

-- | Build a 'RunAutoCommitTransaction' with an explicit 'AccessMode'.
mkRunAutoCommitWithMode :: AccessMode -> T.Text -> HM.HashMap T.Text Ps -> RunAutoCommitTransaction
mkRunAutoCommitWithMode m = mkRunAutoCommitWithModeDb m Nothing

-- | Build a 'RunAutoCommitTransaction' with an explicit 'AccessMode' and
-- optional target database.
mkRunAutoCommitWithModeDb :: AccessMode -> Maybe T.Text -> T.Text -> HM.HashMap T.Text Ps -> RunAutoCommitTransaction
mkRunAutoCommitWithModeDb m mDb q p = RunAutoCommitTransaction
  { query       = q
  , parameters  = p
  , bookmarks   = V.empty
  , tx_timeout  = Nothing
  , tx_metadata = HM.empty
  , mode        = m
  , db          = mDb
  , imp_user    = Nothing
  }

-- | @RUN@ message payload for an auto-commit transaction.
type RunAutoCommitTransaction :: Type
data RunAutoCommitTransaction = RunAutoCommitTransaction
  { query       :: !T.Text
  , parameters  :: !(HM.HashMap T.Text Ps)
  , bookmarks   :: !(V.Vector T.Text)
  , tx_timeout  :: !(Maybe Int64)
  , tx_metadata :: !(HM.HashMap T.Text Ps)
  , mode        :: !AccessMode
  , db          :: !(Maybe T.Text)
  , imp_user    :: !(Maybe T.Text)
  }
  deriving stock (Generic)

runAutoCommitTransactionToPs :: RunAutoCommitTransaction -> Ps
runAutoCommitTransactionToPs RunAutoCommitTransaction{query, parameters, bookmarks, tx_timeout, tx_metadata, mode, db, imp_user} =
  structure3 0x10
    (toPs query)
    (toPs parameters)
    (encodeTxExtra bookmarks tx_timeout tx_metadata mode db imp_user)


-- | Encode the optional extra dictionary shared by @BEGIN@ and auto-commit @RUN@.
-- Optional fields ('tx_timeout', 'db', 'imp_user') are omitted when 'Nothing'
-- rather than serialized as PackStream null, matching the Bolt specification.
encodeTxExtra
  :: V.Vector T.Text
  -> Maybe Int64
  -> HM.HashMap T.Text Ps
  -> AccessMode
  -> Maybe T.Text
  -> Maybe T.Text
  -> Ps
encodeTxExtra bookmarks tx_timeout tx_metadata mode db imp_user =
  PsDictionary $ HM.fromList $
    [ ("bookmarks", toPs bookmarks)
    , ("tx_metadata", toPs tx_metadata)
    , ("mode", toPs mode)
    ] <> catMaybes
    [ ("tx_timeout",) . toPs <$> tx_timeout
    , ("db",)         . toPs <$> db
    , ("imp_user",)   . toPs <$> imp_user
    ]

-- | Decode the 6 extra fields shared by 'Begin', 'RunExtra', and auto-commit @RUN@.
decodeTxExtra :: HM.HashMap T.Text Ps -> Either PackStreamError RunExtra
decodeTxExtra m = do
  bookmarks   :: V.Vector T.Text      <- fromMaybe V.empty <$> lookupOptional "bookmarks" m
  tx_timeout  :: Maybe Int64          <- lookupOptional "tx_timeout" m
  tx_metadata :: HM.HashMap T.Text Ps <- fromMaybe HM.empty <$> lookupOptional "tx_metadata" m
  mode        :: AccessMode           <- lookupMode m
  db          :: Maybe T.Text         <- lookupOptional "db" m
  imp_user    :: Maybe T.Text         <- lookupOptional "imp_user" m
  Right RunExtra { bookmarks, tx_timeout, tx_metadata, mode, db, imp_user }

-- | Shared encoder for 'Pull' and 'Discard' (@n@ and optional @qid@).
encodePullDiscard :: Int64 -> Maybe Int64 -> Ps
encodePullDiscard n qid =
  PsDictionary $ HM.fromList $
    ("n", toPs n) : catMaybes [("qid",) . toPs <$> qid]

-- | Shared decoder for 'Pull' and 'Discard'.
decodePullDiscard :: T.Text -> (Int64 -> Maybe Int64 -> a) -> Ps -> Either PackStreamError a
decodePullDiscard label mk = withDictionary label $ \m -> do
  n'   <- lookupRequired "n" m
  qid' <- lookupOptional "qid" m
  Right (mk n' qid')


-- | @DISCARD@ message payload with record count and optional query ID.
type Discard :: Type
data Discard = Discard
  { n   :: {-# UNPACK #-} !Int64
  , qid :: !(Maybe Int64)
  }
  deriving stock (Generic)

instance PackStream Discard where
  toPs Discard{n, qid} = encodePullDiscard n qid
  fromPs               = decodePullDiscard "Discard" Discard


-- | @BEGIN@ message payload for starting an explicit transaction.
type Begin :: Type
data Begin = Begin
  { bookmarks   :: !(V.Vector T.Text)
  , tx_timeout  :: !(Maybe Int64)
  , tx_metadata :: !(HM.HashMap T.Text Ps)
  , mode        :: !AccessMode
  , db          :: !(Maybe T.Text)
  , imp_user    :: !(Maybe T.Text)
  }
  deriving stock (Generic)

-- | Convert a public 'TxConfig' into a wire 'Begin' request payload.
txConfigToBegin :: TxConfig -> Begin
txConfigToBegin TxConfig{..} = Begin
  { bookmarks   = txBookmarks
  , tx_timeout  = txTimeout
  , tx_metadata = txMetadata
  , mode        = txMode
  , db          = txDatabase
  , imp_user    = txImpUser
  }

instance PackStream Begin where
  toPs Begin{bookmarks, tx_timeout, tx_metadata, mode, db, imp_user} =
    encodeTxExtra bookmarks tx_timeout tx_metadata mode db imp_user
  fromPs = withDictionary "Begin" $ \m -> do
    RunExtra{bookmarks, tx_timeout, tx_metadata, mode, db, imp_user} <- decodeTxExtra m
    Right Begin { bookmarks, tx_timeout, tx_metadata, mode, db, imp_user }


-- | @ROUTE@ message payload for fetching routing tables.
type Route :: Type
data Route = Route
  { routing   :: !(HM.HashMap T.Text Ps)
  , bookmarks :: !(V.Vector T.Text)
  , extra     :: !RouteExtra
  }

routeToPs :: Route -> Ps
routeToPs Route{routing, bookmarks, extra} =
  structure3 0x66 (toPs routing) (toPs bookmarks) (toPs extra)

fromPsToRoute :: V.Vector Ps -> Either PackStreamError Request
fromPsToRoute fields
  | V.length fields /= 3 = Left $ StructureArityMismatch 0x66 3 (V.length fields)
  | otherwise = do
      routing   <- fromPs (fields V.! 0)
      bookmarks <- fromPs (fields V.! 1)
      extra     <- fromPs (fields V.! 2)
      Right $ RRoute Route { routing, bookmarks, extra }


-- | Default 'Pull' requesting up to 1000 records per batch, with no explicit query ID.
-- Matches the default fetch size used by the official Neo4j drivers.
-- Use @n = -1@ to request all records in a single batch (no back-pressure).
defaultPull :: Pull
defaultPull = Pull { n = 1000, qid = Nothing }

-- | @PULL@ message payload with record count and optional query ID.
type Pull :: Type
data Pull = Pull
  { n   :: {-# UNPACK #-} !Int64
  , qid :: !(Maybe Int64)
  }
  deriving stock (Generic)

instance PackStream Pull where
  toPs Pull{n, qid} = encodePullDiscard n qid
  fromPs            = decodePullDiscard "Pull" Pull


-- | Extra parameters for the @ROUTE@ message (database and impersonated user).
type RouteExtra :: Type
data RouteExtra = RouteExtra
  { db       :: !(Maybe T.Text)
  , imp_user :: !(Maybe T.Text)
  }

instance PackStream RouteExtra where
  toPs RouteExtra{db, imp_user} = PsDictionary $ HM.fromList $ catMaybes
    [ ("db",)       . toPs <$> db
    , ("imp_user",) . toPs <$> imp_user
    ]
  fromPs = withDictionary "RouteExtra" $ \m -> do
    db       :: Maybe T.Text <- lookupOptional "db" m
    imp_user :: Maybe T.Text <- lookupOptional "imp_user" m
    Right RouteExtra { db, imp_user }


-- | Extra parameters for the @RUN@ message (bookmarks, timeout, metadata, mode, db, impersonation).
type RunExtra :: Type
data RunExtra = RunExtra
  { bookmarks   :: !(V.Vector T.Text)
  , tx_timeout  :: !(Maybe Int64)
  , tx_metadata :: !(HM.HashMap T.Text Ps)
  , mode        :: !AccessMode
  , db          :: !(Maybe T.Text)
  , imp_user    :: !(Maybe T.Text)
  }

-- | Default 'RunExtra' with empty bookmarks, no timeout, write mode, and no database.
defaultRunExtra :: RunExtra
defaultRunExtra = RunExtra
  { bookmarks   = V.empty
  , tx_timeout  = Nothing
  , tx_metadata = HM.empty
  , mode        = WriteAccess
  , db          = Nothing
  , imp_user    = Nothing
  }

instance PackStream RunExtra where
  toPs RunExtra{bookmarks, tx_timeout, tx_metadata, mode, db, imp_user} =
    encodeTxExtra bookmarks tx_timeout tx_metadata mode db imp_user
  fromPs = withDictionary "RunExtra" decodeTxExtra


helloToPs :: Hello -> Ps
helloToPs Hello{user_agent, scheme, routing, patchBolt} =
  PsDictionary $ HM.fromList $
    ("user_agent", toPs user_agent) :
    encodeSchemeFields scheme <>
    (case routing of
      NoRouting -> []
      r         -> [("routing", PsDictionary (routingContextMap r))]) <>
    [("patch_bolt", PsList $ V.singleton $ PsString "utc") | patchBolt]

helloFromPs :: Ps -> Either PackStreamError Hello
helloFromPs = withDictionary "Request:Hello" $ \m -> do
  user_agent :: UserAgent <- lookupRequired "user_agent" m
  scheme <- decodeSchemeFields "hello request" m
  routing <- case HM.lookup "routing" m of
    Nothing -> Right NoRouting
    Just r  -> fromPs (PsDictionary (HM.singleton "routing" r))
  let patchBolt = case HM.lookup "patch_bolt" m of
        Just (PsList v) -> V.elem (PsString "utc") v
        _               -> False
  Right Hello { user_agent, scheme, routing, patchBolt }


-- | @LOGON@ message carries authentication credentials (Bolt 5.1+).
-- In 5.1+ @HELLO@ no longer carries credentials; auth moves to @LOGON@.
type Logon :: Type
newtype Logon = Logon
  { scheme :: Scheme
  }
  deriving stock (Generic)

instance PackStream Logon where
  toPs   = logonToPs
  fromPs = logonFromPs

logonToPs :: Logon -> Ps
logonToPs Logon{scheme} = PsDictionary $ HM.fromList $ encodeSchemeFields scheme

logonFromPs :: Ps -> Either PackStreamError Logon
logonFromPs = withDictionary "Request:Logon" $ \m ->
  Logon <$> decodeSchemeFields "logon request" m


telemetryApiToInt :: TelemetryApi -> Int64
telemetryApiToInt ManagedTransactions  = 0
telemetryApiToInt ExplicitTransactions = 1
telemetryApiToInt ImplicitTransactions = 2
telemetryApiToInt ExecuteQuery         = 3

telemetryApiFromInt :: Int64 -> Either PackStreamError TelemetryApi
telemetryApiFromInt 0 = Right ManagedTransactions
telemetryApiFromInt 1 = Right ExplicitTransactions
telemetryApiFromInt 2 = Right ImplicitTransactions
telemetryApiFromInt 3 = Right ExecuteQuery
telemetryApiFromInt n = Left $ DecodeFailure ("unknown telemetry api value: " <> showDecimal n)

fromPsToTelemetry :: V.Vector Ps -> Either PackStreamError Request
fromPsToTelemetry fields = do
  code :: Int64 <- decodeField1 0x54 fields
  RTelemetry <$> telemetryApiFromInt code


-- | Look up the @BEGIN@\/@RUN@ @mode@ field, defaulting to 'WriteAccess' when
-- absent. Per the Bolt protocol, @mode@ is optional with default @\"w\"@.
lookupMode :: HM.HashMap T.Text Ps -> Either PackStreamError AccessMode
lookupMode m = fromMaybe WriteAccess <$> lookupOptional "mode" m


-- ---------------------------------------------------------------------------
-- Wire response messages
-- ---------------------------------------------------------------------------

-- | A BOLT server response message.
--
-- The server responds with zero or more detail messages ('RRecord') followed
-- by a single summary message ('RSuccess', 'RIgnored', or 'RFailure').
type Response :: Type
data Response
  = RSuccess !(HM.HashMap T.Text Ps)
  -- ^ <https://neo4j.com/docs/bolt/current/bolt/message/#messages-success>
  | RIgnored
  -- ^ <https://neo4j.com/docs/bolt/current/bolt/message/#messages-ignored>
  | RFailure !Failure
  -- ^ <https://neo4j.com/docs/bolt/current/bolt/message/#messages-failure>
  | RRecord !Record
  -- ^ <https://neo4j.com/docs/bolt/current/bolt/message/#messages-record>
  deriving stock (Show, Eq)

instance PackStream Response where
  toPs = \case
    RSuccess meta    -> structure1 0x70 (toPs meta)
    RIgnored         -> structure0 0x7E
    RFailure failure -> structure1 0x7F (toPs failure)
    RRecord record   -> structure1 0x71 (toPs record)

  fromPs = \case
    PsStructure 0x70 fields -> RSuccess <$> decodeField1 0x70 fields
    PsStructure 0x7E fields
      | V.null fields -> Right RIgnored
      | otherwise     -> Left (StructureArityMismatch 0x7E 0 (V.length fields))
    PsStructure 0x7F fields -> RFailure <$> decodeField1 0x7F fields
    PsStructure 0x71 fields -> RRecord <$> decodeField1 0x71 fields
    other                   -> typeMismatch "Response" other


-- | Look up an optional key in a PackStream dictionary.
-- Returns the default when the key is absent, but surfaces a decode error if
-- the key is present with the wrong PackStream type.
lookupOptionalDefault :: PackStream v => T.Text -> v -> HM.HashMap T.Text Ps -> Either T.Text v
lookupOptionalDefault key defVal m = case HM.lookup key m of
  Nothing  -> Right defVal
  Just val -> either (Left . renderPackStreamError) Right (fromPs val)


-- | Parse a @RUN@ @SUCCESS@ response (auto-commit or explicit transaction).
makeResponseRunAutoCommitTransaction :: HM.HashMap T.Text Ps -> Either T.Text SuccessRun
makeResponseRunAutoCommitTransaction m = do
  fields  <- lookupOptionalDefault "fields" V.empty m
  t_first <- lookupOptionalDefault "t_first" 0 m
  case HM.lookup "qid" m of
    Nothing    -> Right $ AutoCommitTransaction $ SuccessRunAutoCommitTransaction fields t_first
    Just qidPs -> case fromPs qidPs of
      Right qid -> Right $ ExplicitTransaction $ SuccessRunExplicitTransaction fields t_first qid
      Left err  -> Left (renderPackStreamError err)


-- | Build a 'SuccessPull' from collected records and @PULL@ @SUCCESS@ metadata.
-- Per the Bolt specification, @t_last@, @type@, and @db@ are optional metadata
-- fields; missing keys default to @0@ \/ @\"\"@ while mistyped values fail.
makeSuccessPull :: V.Vector Record -> HM.HashMap T.Text Ps -> Either T.Text SuccessPull
makeSuccessPull records m = do
  let bookmark = extractBookmark m
  t_last <- lookupOptionalDefault "t_last" 0 m
  type_  <- lookupOptionalDefault "type" "" m
  db     <- lookupOptionalDefault "db" "" m
  let stats               = HM.lookup "stats" m
      parsedStats         = parseStats stats
      plan                = HM.lookup "plan" m
      profile             = HM.lookup "profile" m
      notifications       = HM.lookup "notifications" m
      parsedNotifications = parseNotifications notifications
      parsedPlan          = parsePlan plan
      parsedProfile       = parseProfile profile
      infos = QueryMeta
        { bookmark, t_last, type_, stats, parsedStats, plan, profile
        , notifications, parsedNotifications, parsedPlan, parsedProfile, db
        }
  Right SuccessPull { records, infos }


-- | A server-reported failure with a Neo4j error code and human-readable message.
type Failure :: Type
data Failure = Failure
  { code    :: !T.Text
  , message :: !T.Text
  }
  deriving stock (Show, Eq)

instance PackStream Failure where
  toPs (Failure code message) =
    PsDictionary $ HM.fromList [("code", toPs code), ("message", toPs message)]
  fromPs = withDictionary "Failure" $ \m ->
    Failure <$> lookupRequired "code" m <*> lookupRequired "message" m


-- | Parsed @RUN@ @SUCCESS@ metadata, either auto-commit or explicit transaction.
type SuccessRun :: Type
data SuccessRun
  = AutoCommitTransaction !SuccessRunAutoCommitTransaction
  | ExplicitTransaction !SuccessRunExplicitTransaction
  deriving stock (Show, Eq)

-- | Extract the result field names from a 'SuccessRun'.
successFields :: SuccessRun -> V.Vector T.Text
successFields (AutoCommitTransaction (SuccessRunAutoCommitTransaction fields _))   = fields
successFields (ExplicitTransaction (SuccessRunExplicitTransaction fields _ _))     = fields

-- | Extract the @t_first@ timing value from a 'SuccessRun'.
successTFirst :: SuccessRun -> Int64
successTFirst (AutoCommitTransaction (SuccessRunAutoCommitTransaction _ tf))       = tf
successTFirst (ExplicitTransaction (SuccessRunExplicitTransaction _ tf _))         = tf

-- | Extract the optional statement ID (@qid@) from a 'SuccessRun'.
-- Present for queries executed inside an explicit transaction (Bolt 4+),
-- 'Nothing' for auto-commit queries.
successQid :: SuccessRun -> Maybe Int64
successQid (AutoCommitTransaction _)                                               = Nothing
successQid (ExplicitTransaction (SuccessRunExplicitTransaction _ _ q))             = Just q

-- | @RUN@ @SUCCESS@ metadata for an auto-commit transaction.
type SuccessRunAutoCommitTransaction :: Type
data SuccessRunAutoCommitTransaction = SuccessRunAutoCommitTransaction
  { fields  :: !(V.Vector T.Text)
  -- ^ Column names returned by the query.
  , t_first :: {-# UNPACK #-} !Int64
  -- ^ Milliseconds until the first record was available on the server.
  }
  deriving stock (Show, Eq)

-- | @RUN@ @SUCCESS@ metadata for an explicit transaction.
type SuccessRunExplicitTransaction :: Type
data SuccessRunExplicitTransaction = SuccessRunExplicitTransaction
  { fields  :: !(V.Vector T.Text)
  -- ^ Column names returned by the query.
  , t_first :: {-# UNPACK #-} !Int64
  -- ^ Milliseconds until the first record was available on the server.
  , qid     :: {-# UNPACK #-} !Int64
  -- ^ Server-assigned statement ID for Bolt 4+ explicit-transaction @PULL@\/@DISCARD@.
  }
  deriving stock (Show, Eq)

-- | Full query result: records plus server metadata.
type SuccessPull :: Type
data SuccessPull = SuccessPull
  { records :: !(V.Vector Record)
  , infos   :: !QueryMeta
  }
  deriving stock (Show)


-- | Parse a routing table from the @SUCCESS@ response metadata of a @ROUTE@ message.
-- Expected wire shape:
-- @{\"rt\": {\"ttl\": N, \"db\": \"name\", \"servers\": [{\"addresses\": [...], \"role\": \"WRITE\"}, ...]}}@.
parseRoutingTable :: HM.HashMap T.Text Ps -> Either T.Text RoutingTable
parseRoutingTable meta = do
  rtPs <- case HM.lookup "rt" meta of
    Just (PsDictionary m) -> Right m
    Just _                -> Left "\"rt\" field should be a dictionary"
    Nothing               -> Left "\"rt\" key not found in ROUTE response"
  ttl <- case HM.lookup "ttl" rtPs of
    Just (PsInteger i) -> Right i
    Just _             -> Left "\"ttl\" should be an integer"
    Nothing            -> Left "\"ttl\" not found in routing table"
  db <- case HM.lookup "db" rtPs of
    Just (PsString s) -> Right s
    Just _            -> Left "\"db\" should be a string"
    Nothing           -> Left "\"db\" not found in routing table"
  serversPs <- case HM.lookup "servers" rtPs of
    Just (PsList v) -> Right v
    Just _          -> Left "\"servers\" should be a list"
    Nothing         -> Left "\"servers\" not found in routing table"
  let (routers, readers, writers) = V.foldl' classifyServer (V.empty, V.empty, V.empty) serversPs
  Right RoutingTable { ttl, db, routers, readers, writers }


classifyServer
  :: (V.Vector T.Text, V.Vector T.Text, V.Vector T.Text)
  -> Ps
  -> (V.Vector T.Text, V.Vector T.Text, V.Vector T.Text)
classifyServer (rout, rd, wr) (PsDictionary m) =
  case (HM.lookup "role" m, HM.lookup "addresses" m) of
    (Just (PsString role), Just (PsList addrs)) ->
      let addrTexts = V.mapMaybe extractText addrs
      in case role of
           "ROUTE" -> (rout <> addrTexts, rd, wr)
           "READ"  -> (rout, rd <> addrTexts, wr)
           "WRITE" -> (rout, rd, wr <> addrTexts)
           _       -> (rout, rd, wr)
    _ -> (rout, rd, wr)
classifyServer acc _ = acc


extractText :: Ps -> Maybe T.Text
extractText (PsString t) = Just t
extractText _            = Nothing


-- | Extract the bookmark from @SUCCESS@ response metadata (e.g. from @COMMIT@).
-- Returns 'Nothing' if the @bookmark@ key is absent or not a text value.
extractBookmark :: HM.HashMap T.Text Ps -> Maybe T.Text
extractBookmark meta = case HM.lookup "bookmark" meta of
  Just (PsString t) -> Just t
  _                 -> Nothing
