-- | Internal module. Not part of the public API.
module Database.Bolty.Connection.Pipe
  ( connect
  , close
  , reset
  , ping
  , flush
  , fetch
  , sendRequest
  , receiveResponse
  , requireState
  , setState
  , getState
  , logon
  , logoff
  , sendTelemetry
  , MonadPipe
  -- * Connection accessors
  , connectionVersion
  , connectionAgent
  , connectionId
  , connectionTelemetryEnabled
  , connectionServerIdleTimeout
  , touchConnection
  , connectionLastActivity
  , connectionCreatedAt
  -- * Transaction primitives (plain IO)
  , beginTx
  , commitTx
  , rollbackTx
  , tryRollback
  , safeReset
  -- * Plain IO wire helpers
  , requireStateIO
  , flushIO
  , fetchIO
  -- * Pure protocol helpers (exported for testing)
  , versionAccepted
  , chunkMessage
  ) where

import           Data.Kind              (Constraint, Type)
import           Control.Exception      (Exception, SomeException, catch, finally, onException, throwIO, try)
import           Control.Monad          (when, unless, void)
import           Control.Monad.Trans    (MonadIO(..))
import           Control.Monad.Except
import           Data.Persist            (putBE, runPutLazy)
import qualified Data.Persist            as P
import           Data.IORef             (newIORef, readIORef, writeIORef)
import           GHC.Clock             (getMonotonicTimeNSec)
import           Data.Bits                      (shiftR, (.&.))
import           Data.Int                       (Int64)
import           Data.Word
import           Data.PackStream.Integer        (fromPSInteger)
import           GHC.Stack              (HasCallStack)
import           Prelude
import qualified Data.ByteString        as BS
import qualified Data.ByteString.Lazy   as BSL
import qualified Data.HashMap.Lazy      as H
import qualified Data.Text              as T
import qualified Data.PackStream        as PS
import           Data.PackStream.Ps     (Ps(..))
import qualified Data.Vector            as V
import qualified Network.Connection     as NC

import           Database.Bolty.Connection.Type
import qualified Database.Bolty.Connection.Connection as C
import           Database.Bolty.Message.Response
import           Database.Bolty.Message.Request
import           Database.Bolty.Value.Helpers (isNewVersion, versionMajor, versionMinor, supportsLogonLogoff, supportsTelemetry)
import           Database.Bolty.Util


-- | Constraint alias for monads that can perform BOLT pipe operations.
type MonadPipe :: (Type -> Type) -> Constraint
type MonadPipe m = (HasCallStack, MonadIO m, MonadError Error m)


exceptToThrow :: (Exception e, MonadIO m) => ExceptT e m b -> m b
exceptToThrow f = runExceptT f >>= \case
  Right y -> pure y
  Left e  -> liftIO $ throwIO e


-- | Connect to a Neo4j server, perform the BOLT handshake and authentication.
connect :: (MonadIO m, HasCallStack) => ValidatedConfig -> m Connection
connect ValidatedConfig{..} = do
  (rawConn, tout) <- C.connect use_tls host port timeout
  (server_version, agent, conn_id, telem, idleTimeout) <-
    liftIO $ (exceptToThrow $ handshake rawConn tout ValidatedConfig{..})
      `onException` catch @SomeException (C.close rawConn tout) (\_ -> pure ())
  stateRef <- liftIO $ newIORef Ready
  now <- liftIO getMonotonicTimeNSec
  actRef <- liftIO $ newIORef now
  pure $ Connection { rawConnection = rawConn, timeout_milliseconds = tout
                    , version = server_version, server_state = stateRef
                    , server_agent = agent, connection_id = conn_id, lastActivity = actRef
                    , telemetry_enabled = telem, serverIdleTimeout = idleTimeout
                    , queryLogger = queryLogger
                    , notificationHandler = notificationHandler
                    , fetchSize = fetchSize
                    , createdAt = now }


-- | Send GOODBYE (if supported) and close the connection.
close :: (MonadIO m, HasCallStack) => Connection -> m ()
close Connection{rawConnection, timeout_milliseconds, version, server_state} = liftIO $
  ( when (isNewVersion version) $
      catch @SomeException
        (void $ exceptToThrow $ sendRequest rawConnection timeout_milliseconds RGoodbye)
        (\_ -> pure ())
  ) `finally` do
      writeIORef server_state Disconnected
      catch @SomeException (C.close rawConnection timeout_milliseconds) (\_ -> pure ())


-- | Send RESET and transition the connection back to the Ready state.
-- Marks the connection 'Defunct' if the reset fails or the transport errors.
reset :: (MonadIO m, HasCallStack) => Connection -> m ()
reset Connection{rawConnection, timeout_milliseconds, server_state} = liftIO $
  (exceptToThrow $ do
    sendRequest rawConnection timeout_milliseconds RReset
    response <- receiveResponse rawConnection timeout_milliseconds
    case response of
      (RSuccess _) -> liftIO $ writeIORef server_state Ready
      _            -> do
        liftIO $ writeIORef server_state Defunct
        throwError ResetFailed
  ) `onException` writeIORef server_state Defunct


-- | Check if a Pipe is alive by sending RESET and expecting SUCCESS.
-- Returns True if healthy, False otherwise. Catches all exceptions.
ping :: MonadIO m => Connection -> m Bool
ping Connection{rawConnection, timeout_milliseconds, server_state} = liftIO $ do
  st <- readIORef server_state
  if st == Disconnected || st == Defunct
    then pure False
    else do
      result <- try @SomeException $ runExceptT $ do
        sendRequest rawConnection timeout_milliseconds RReset
        response <- receiveResponse rawConnection timeout_milliseconds
        case response of
          (RSuccess _) -> liftIO $ writeIORef server_state Ready
          _            -> throwError ResetFailed
      case result of
        Right (Right _) -> pure True
        _               -> do
          writeIORef server_state Defunct
          pure False


-- | Check that the connection is in one of the allowed states, or throw 'InvalidState'
requireState :: MonadPipe m => Connection -> [ServerState] -> T.Text -> m ()
requireState Connection{server_state} allowed action = do
  st <- liftIO $ readIORef server_state
  unless (st `elem` allowed) $
    throwError $ InvalidState st action


-- | Update the server state
setState :: MonadIO m => Connection -> ServerState -> m ()
setState Connection{server_state} st = liftIO $ writeIORef server_state st


-- | Get the current server state
getState :: MonadIO m => Connection -> m ServerState
getState Connection{server_state} = liftIO $ readIORef server_state


handshake :: MonadPipe m => NC.Connection -> Int -> ValidatedConfig -> m (Word32, T.Text, T.Text, Bool, Maybe Int)
handshake rawConn tout ValidatedConfig{versions, user_agent, scheme = authScheme, routing} = do
    -- https://neo4j.com/docs/bolt/current/bolt/handshake/#_bolt_identification
    C.send rawConn tout (encodeStrict (0x6060B017 :: Word32))
    C.send rawConn tout $ P.runPut $ mapM_ putBE versions
    server_version :: Word32 <- C.receiveBinary rawConn tout 4
    when (not $ versionAccepted server_version versions) $ throwError $ UnsupportedServerVersion server_version
    if supportsLogonLogoff server_version then do
      -- Bolt 5.1+: HELLO without credentials (no scheme/principal/credentials fields)
      let helloDict = PsDictionary $ H.fromList $
            [ ("user_agent", PS.toPs user_agent)
            ] <>
            -- Bolt 5.3+ requires bolt_agent dictionary
            ( if (versionMajor server_version, versionMinor server_version) >= (5, 3) then
                [("bolt_agent", PsDictionary $ H.singleton "product" (PS.toPs user_agent))]
              else
                []
            ) <>
            ( case routing of
                NoRouting                          -> []
                Routing                            -> [("routing", PsDictionary H.empty)]
                RoutingSpec address urlQueryParams  -> [("routing", PsDictionary $ H.fromList $
                    ("address", PS.toPs address) : [(k, PS.toPs v) | (k, v) <- H.toList urlQueryParams])]
            )
      sendPs rawConn tout $ PsStructure 0x01 $ V.singleton helloDict
      helloResponse <- receiveResponse rawConn tout
      case helloResponse of
        RSuccess meta -> do
          let agent   = psToText $ H.lookupDefault (PsString "") "server" meta
          let conn_id = psToText $ H.lookupDefault (PsString "") "connection_id" meta
          let telem   = parseTelemetryHint meta
          let idleTO  = parseIdleTimeoutHint meta
          -- Now send LOGON with credentials
          sendRequest rawConn tout $ RLogon $ Logon authScheme
          logonResponse <- receiveResponse rawConn tout
          case logonResponse of
            RSuccess _ -> pure (server_version, agent, conn_id, telem, idleTO)
            _          -> throwError AuthentificationFailed
        _ -> throwError AuthentificationFailed
    else do
      -- Bolt 5.0 and below: HELLO with credentials
      -- BOLT 4.x: include patch_bolt to get UTC-based DateTime (0x49/0x69) instead of legacy format
      let needsPatch = versionMajor server_version == 4
      sendRequest rawConn tout $ RHello $ Hello user_agent authScheme routing needsPatch
      response <- receiveResponse rawConn tout
      case response of
        RSuccess meta -> do
          let agent   = psToText $ H.lookupDefault (PsString "") "server" meta
          let conn_id = psToText $ H.lookupDefault (PsString "") "connection_id" meta
          let idleTO  = parseIdleTimeoutHint meta
          pure (server_version, agent, conn_id, False, idleTO)
        _ -> throwError AuthentificationFailed
  where
    psToText (PsString t) = t
    psToText _            = ""

    -- Parse hints.telemetry.enabled from HELLO SUCCESS metadata
    parseTelemetryHint :: H.HashMap T.Text Ps -> Bool
    parseTelemetryHint meta =
      case H.lookup "hints" meta of
        Just (PsDictionary hints) ->
          case H.lookup "telemetry.enabled" hints of
            Just (PsBoolean b) -> b
            _                  -> False
        _ -> False

    -- Parse hints.connection.recv_timeout_seconds from HELLO SUCCESS metadata
    parseIdleTimeoutHint :: H.HashMap T.Text Ps -> Maybe Int
    parseIdleTimeoutHint meta =
      case H.lookup "hints" meta of
        Just (PsDictionary hints) ->
          case H.lookup "connection.recv_timeout_seconds" hints of
            Just (PsInteger n) -> fmap fromIntegral (fromPSInteger n :: Maybe Int64)
            _                  -> Nothing
        _ -> Nothing


-- | Check if a server version response matches any of the client's version specs.
-- The client sends compact version specs: word32 = [0, range, minor, major].
-- The server responds with: word32 = [0, 0, minor, major] (or 0 if no version
-- could be negotiated).
-- A server version matches a non-zero spec if the upper 16 bits are zero, the
-- majors match, and the server minor falls in [spec_minor - range, spec_minor].
versionAccepted :: Word32 -> [Word32] -> Bool
versionAccepted 0 _ = False
versionAccepted serverVer specs
  | (serverVer .&. 0xFFFF0000) /= 0 = False
  | otherwise = any matches specs
  where
    serverMajor = fromIntegral (serverVer .&. 0xFF) :: Word8
    serverMinor = fromIntegral ((serverVer `shiftR` 8) .&. 0xFF) :: Word8
    matches 0 = False
    matches spec =
      let specMajor = fromIntegral (spec .&. 0xFF) :: Word8
          specMinor = fromIntegral ((spec `shiftR` 8) .&. 0xFF) :: Word8
          specRange = fromIntegral ((spec `shiftR` 16) .&. 0xFF) :: Word8
      in serverMajor == specMajor
         && serverMinor <= specMinor
         && specMinor - serverMinor <= specRange


-- | Receive and decode a chunked BOLT response from the wire.
-- Silently skips NOOP chunks (zero-length messages used as keep-alive probes
-- since Bolt 4.1).
receiveResponse :: MonadPipe m => NC.Connection -> Int -> m Response
receiveResponse rawConn tout = readMessage
  where
    readMessage = do
      chunks <- readChunks []
      let bs = BS.concat (reverse chunks)
      if BS.null bs
        then readMessage  -- NOOP: discard and read next message
        else case PS.unpack' bs of
          Left e         -> throwError $ CannotReadResponse e
          Right response -> pure response

    readChunks acc = do
      size :: Word16 <- C.receiveBinary rawConn tout 2
      if size == 0
        then pure acc
        else do
          chunk <- C.receiveBytestring rawConn tout (fromIntegral size)
          readChunks (chunk : acc)


-- | Serialize and send a BOLT request as chunked data on the wire.
sendRequest :: MonadPipe m => NC.Connection -> Int -> Request -> m ()
sendRequest rawConn tout request = sendPs rawConn tout (PS.toPs request)

-- | Frame a serialized PackStream message into Bolt 16-bit length-prefixed
-- chunks (max 65,535 bytes each), terminated by a 0x0000 end-of-message marker.
chunkMessage :: BSL.ByteString -> BS.ByteString
chunkMessage bs =
  let chunks = chunksOfBSL 65_535 bs
  in BSL.toStrict $ mconcat (map addChunkHeader chunks) <> BSL.pack [0, 0]
  where
    addChunkHeader :: BSL.ByteString -> BSL.ByteString
    addChunkHeader chunk =
      let size = fromIntegral (BSL.length chunk) :: Word16
      in runPutLazy (putBE size) <> chunk

sendPs :: MonadPipe m => NC.Connection -> Int -> Ps -> m ()
sendPs rawConn tout ps = C.send rawConn tout (chunkMessage (PS.pack ps))


-- | Send a request through a 'Connection'.
flush :: MonadPipe m => Connection -> Request -> m ()
flush Connection{rawConnection, timeout_milliseconds} request =
  sendRequest rawConnection timeout_milliseconds request


-- | Receive the next response from a 'Connection'.
fetch :: MonadPipe m => Connection -> m Response
fetch Connection{rawConnection, timeout_milliseconds} =
  receiveResponse rawConnection timeout_milliseconds


-- | Send LOGOFF, expect SUCCESS, transition to Authentication state.
-- Only valid on Bolt 5.1+ connections in Ready state.
logoff :: (MonadIO m, HasCallStack) => Connection -> m ()
logoff conn@Connection{version, server_state} = liftIO $ do
  unless (supportsLogonLogoff version) $
    throwIO $ WrongMessageFormat "LOGOFF requires Bolt 5.1+"
  requireStateIO conn [Ready] "LOGOFF"
  flushIO conn RLogoff
  response <- fetchIO conn
  case response of
    RSuccess _ -> writeIORef server_state Authentication
    RFailure Failure{code, message} -> do
      writeIORef server_state Failed
      safeReset conn
      throwIO $ ResponseErrorFailure code message
    _ -> do
      writeIORef server_state Defunct
      throwIO $ WrongMessageFormat "Expected SUCCESS after LOGOFF"


-- | Send LOGON with credentials, expect SUCCESS, transition to Ready state.
-- Only valid on Bolt 5.1+ connections in Authentication state.
logon :: (MonadIO m, HasCallStack) => Connection -> Scheme -> m ()
logon conn@Connection{version, server_state} authScheme = liftIO $ do
  unless (supportsLogonLogoff version) $
    throwIO $ WrongMessageFormat "LOGON requires Bolt 5.1+"
  requireStateIO conn [Authentication] "LOGON"
  flushIO conn $ RLogon $ Logon authScheme
  response <- fetchIO conn
  case response of
    RSuccess _ -> writeIORef server_state Ready
    _ -> do
      writeIORef server_state Defunct
      throwIO AuthentificationFailed


-- | Send a TELEMETRY message if the server supports it.
-- No-op if telemetry is not enabled or version < 5.4.
sendTelemetry :: (MonadIO m, HasCallStack) => Connection -> TelemetryApi -> m ()
sendTelemetry conn@Connection{telemetry_enabled, version, server_state} api
  | telemetry_enabled && supportsTelemetry version = liftIO $ do
      requireStateIO conn [Ready] "TELEMETRY"
      flushIO conn $ RTelemetry api
      response <- fetchIO conn
      case response of
        RSuccess _ -> pure ()
        RFailure Failure{code, message} -> do
          writeIORef server_state Failed
          safeReset conn
          throwIO $ ResponseErrorFailure code message
        _ -> do
          writeIORef server_state Defunct
          throwIO $ WrongMessageFormat "Expected SUCCESS after TELEMETRY"
  | otherwise = pure ()


-- ---------------------------------------------------------------------------
-- Connection accessors
-- ---------------------------------------------------------------------------

-- | Get the negotiated BOLT protocol version.
connectionVersion :: Connection -> Word32
connectionVersion Connection{version} = version

-- | Get the server agent string.
connectionAgent :: Connection -> T.Text
connectionAgent Connection{server_agent} = server_agent

-- | Get the server-assigned connection ID.
connectionId :: Connection -> T.Text
connectionId Connection{connection_id} = connection_id

-- | Get the server-advertised idle timeout in seconds, if any.
connectionServerIdleTimeout :: Connection -> Maybe Int
connectionServerIdleTimeout Connection{serverIdleTimeout} = serverIdleTimeout

-- | Check whether the server supports telemetry.
connectionTelemetryEnabled :: Connection -> Bool
connectionTelemetryEnabled Connection{telemetry_enabled} = telemetry_enabled

-- | Update the connection's last-activity timestamp to now.
touchConnection :: MonadIO m => Connection -> m ()
touchConnection Connection{lastActivity} = liftIO $ do
  now <- getMonotonicTimeNSec
  writeIORef lastActivity now

-- | Get the monotonic timestamp (in nanoseconds) of the last connection activity.
connectionLastActivity :: MonadIO m => Connection -> m Word64
connectionLastActivity Connection{lastActivity} = liftIO $ readIORef lastActivity

-- | Get the monotonic timestamp (in nanoseconds) when this connection was created.
connectionCreatedAt :: Connection -> Word64
connectionCreatedAt Connection{createdAt} = createdAt


-- ---------------------------------------------------------------------------
-- Transaction primitives (plain IO)
-- ---------------------------------------------------------------------------

-- | Try to reset a connection after a failure; if reset fails (e.g. server
-- closed the socket after a fatal protocol error), mark the connection
-- 'Defunct' instead of masking the original error.
safeReset :: Connection -> IO ()
safeReset conn = do
  res <- try @SomeException (reset conn)
  case res of
    Right () -> pure ()
    Left _   -> setState conn Defunct

-- | Begin an explicit transaction with bookmarks and access mode.
beginTx :: HasCallStack => Connection -> Begin -> IO ()
beginTx conn@Connection{server_state} params = do
  requireStateIO conn [Ready] "BEGIN"
  flushIO conn $ RBegin params
  response <- fetchIO conn
  case response of
    RSuccess _ -> writeIORef server_state TXready
    RFailure Failure{code, message} -> do
      writeIORef server_state Failed
      safeReset conn
      throwIO $ ResponseErrorFailure code message
    _ -> do
      safeReset conn
      throwIO $ WrongMessageFormat "Unexpected response to BEGIN"

-- | Commit the current transaction and return the bookmark (if any).
commitTx :: HasCallStack => Connection -> IO (Maybe T.Text)
commitTx conn@Connection{server_state} = do
  requireStateIO conn [TXready] "COMMIT"
  flushIO conn RCommit
  response <- fetchIO conn
  case response of
    RSuccess meta -> do
      writeIORef server_state Ready
      pure $ extractBookmark meta
    RFailure Failure{code, message} -> do
      writeIORef server_state Failed
      safeReset conn
      throwIO $ ResponseErrorFailure code message
    _ -> do
      safeReset conn
      throwIO $ WrongMessageFormat "Unexpected response to COMMIT"

-- | Rollback the current transaction.
rollbackTx :: HasCallStack => Connection -> IO ()
rollbackTx conn@Connection{server_state} = do
  requireStateIO conn [TXready] "ROLLBACK"
  flushIO conn RRollback
  response <- fetchIO conn
  case response of
    RSuccess _ -> writeIORef server_state Ready
    RFailure Failure{code, message} -> do
      writeIORef server_state Failed
      safeReset conn
      throwIO $ ResponseErrorFailure code message
    _ -> do
      safeReset conn
      throwIO $ WrongMessageFormat "Unexpected response to ROLLBACK"


-- | Try to rollback the current transaction, ignoring errors.
-- Used as cleanup in onException handlers.
-- When in @TXready@, sends @ROLLBACK@ (falling back to @RESET@ on failure).
-- When in @TXstreaming@ or @Failed@, sends @RESET@ to abort the transaction
-- and discard any open result stream (marking 'Defunct' if reset fails).
tryRollback :: Connection -> IO ()
tryRollback conn = do
  st <- getState conn
  case st of
    TXready ->
      catch @SomeException (rollbackTx conn) (\_ -> safeReset conn)
    TXstreaming ->
      safeReset conn
    Failed ->
      safeReset conn
    _ -> pure ()


-- ---------------------------------------------------------------------------
-- Plain IO wire helpers
-- ---------------------------------------------------------------------------

-- | Check the connection state, throw InvalidState if wrong.
requireStateIO :: HasCallStack => Connection -> [ServerState] -> T.Text -> IO ()
requireStateIO conn allowed action = do
  st <- getState conn
  unless (st `elem` allowed) $ throwIO $ InvalidState st action

-- | Send a request, throwing on wire error and marking the connection 'Defunct'.
flushIO :: HasCallStack => Connection -> Request -> IO ()
flushIO conn@Connection{rawConnection, timeout_milliseconds} req =
  exceptToThrow (sendRequest rawConnection timeout_milliseconds req)
    `onException` setState conn Defunct

-- | Receive a response, throwing on wire/parse error and marking the connection 'Defunct'.
fetchIO :: HasCallStack => Connection -> IO Response
fetchIO conn@Connection{rawConnection, timeout_milliseconds} =
  exceptToThrow (receiveResponse rawConnection timeout_milliseconds)
    `onException` setState conn Defunct
