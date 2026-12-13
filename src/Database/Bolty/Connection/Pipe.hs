-- | Internal module. Not part of the public API.
module Database.Bolty.Connection.Pipe
  ( connect
  , close
  , reset
  , ping
  , setState
  , getState
  , logon
  , logoff
  , sendTelemetry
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
  , finishTxOutcome
  , safeReset
  -- * Plain IO wire & error-logging helpers
  , requireStateIO
  , flushIO
  , fetchIO
  , sendRequestIO
  , sendRequestsIO
  , receiveResponseIO
  , roundTripIO
  , roundTripSuccessIO
  , trySync
  , fireErrorLoggerTo
  , withErrorLogger
  -- * Pure protocol helpers (exported for testing)
  , versionAccepted
  , chunkMessage
  ) where

import           Control.Exception                    (SomeAsyncException, SomeException,
                                                       bracketOnError, finally, fromException, mask,
                                                       onException, throwIO, try)
import           Control.Monad                        (unless, void, when)
import           Data.Bits                            (shiftR, toIntegralSized, (.&.))
import qualified Data.ByteString                      as BS
import qualified Data.ByteString.Builder              as BB
import qualified Data.ByteString.Lazy                 as BSL
import           Data.Foldable                        (forM_)
import qualified Data.HashMap.Strict                  as HM
import           Data.IORef                           (atomicModifyIORef', newIORef, readIORef,
                                                       writeIORef)
import qualified Data.PackStream                      as PS
import           Data.PackStream.Ps                   (Ps(..), structFromDict)
import qualified Data.Text                            as T
import           Data.Word                            (Word16, Word32, Word64, Word8)
import           GHC.Clock                            (getMonotonicTimeNSec)
import           GHC.Stack                            (HasCallStack, withFrozenCallStack)
import qualified Network.Connection                   as NC
import           Prelude

import qualified Database.Bolty.Connection.Connection as C
import           Database.Bolty.Connection.Type
import           Database.Bolty.Internal.Wire
import           Database.Bolty.Logging               (QueryErrorLog(..))
import           Database.Bolty.Util                  (chunksOfBSL)
import           Database.Bolty.Value.Helpers         (isNewVersion, supportsLogonLogoff,
                                                       supportsTelemetry, versionMajor,
                                                       versionMinor)


-- | Run an 'IO' action catching only /synchronous/ exceptions.
-- Asynchronous exceptions (such as @ThreadKilled@, @UserInterrupt@, or
-- @Timeout@) are rethrown immediately.
trySync :: IO a -> IO (Either SomeException a)
trySync action = do
  r <- try @SomeException action
  case r of
    Left e | Just (_ :: SomeAsyncException) <- fromException e -> throwIO e
    other -> pure other


-- | Connection-free error-logger invoker. Fires the supplied callback (if any),
-- swallowing synchronous callback exceptions while propagating asynchronous
-- exceptions so observability bugs never mask query failures.
fireErrorLoggerTo
  :: Maybe (QueryErrorLog -> IO ())
  -> T.Text
  -> HM.HashMap T.Text Ps
  -> SomeException
  -> Word64
  -> IO ()
fireErrorLoggerTo mLogger cypher params err clientNs =
  forM_ mLogger $ \logger ->
    void $ trySync $ logger QueryErrorLog
      { qelCypher     = cypher
      , qelParameters = params
      , qelClientTime = fromIntegral clientNs / 1_000_000
      , qelError      = err
      }


-- | Wrap an 'IO' action so any /synchronous/ exception fires the supplied
-- error logger (with elapsed client time) and is then rethrown. Asynchronous
-- exceptions propagate directly without invoking the logger.
--
-- 'Nothing' is the fast path: no clock reads happen at all.
withErrorLogger
  :: Maybe (QueryErrorLog -> IO ())
  -> T.Text
  -> HM.HashMap T.Text Ps
  -> IO a
  -> IO a
withErrorLogger Nothing _ _ action = action
withErrorLogger mLogger cypher params action = do
  t0 <- getMonotonicTimeNSec
  result <- trySync action
  case result of
    Right v  -> pure v
    Left err -> do
      t1 <- getMonotonicTimeNSec
      fireErrorLoggerTo mLogger cypher params err (t1 - t0)
      throwIO err


-- | Connect to a Neo4j server, perform the BOLT handshake and authentication.
connect :: HasCallStack => ValidatedConfig -> IO Connection
connect vc@ValidatedConfig{vcConfig = Config{..}, vcFetchSize} =
  bracketOnError
    (C.connect use_tls host port timeout)
    (\(rawConn, tout) -> void $ trySync (C.close rawConn tout))
    $ \(rawConn, tout) -> do
      (serverVersion, agent, connId, telem, idleTimeout) <- handshake rawConn tout vc
      stateRef <- newIORef Ready
      now <- getMonotonicTimeNSec
      actRef <- newIORef now
      pure Connection
        { rawConnection        = rawConn
        , timeout_milliseconds = tout
        , version              = serverVersion
        , server_state         = stateRef
        , server_agent         = agent
        , connection_id        = connId
        , lastActivity         = actRef
        , telemetry_enabled    = telem
        , serverIdleTimeout    = idleTimeout
        , queryLogger          = queryLogger
        , queryErrorLogger     = queryErrorLogger
        , notificationHandler  = notificationHandler
        , fetchSize            = vcFetchSize
        , createdAt            = now
        }


-- | Send @GOODBYE@ (if supported and the connection is not already 'Defunct')
-- and close the connection. No-op if already 'Disconnected'.
-- Swallows synchronous transport errors during shutdown, while preserving
-- asynchronous exceptions. Note that the socket close timeout relies on
-- interruptible asynchronous timeout delivery, so invoking 'close' inside
-- @uninterruptibleMask_@ disables the timeout.
close :: HasCallStack => Connection -> IO ()
close Connection{rawConnection, timeout_milliseconds, version, server_state} =
  mask $ \restore -> do
    st <- atomicModifyIORef' server_state (\s -> (Disconnected, s))
    unless (st == Disconnected) $ do
      let sendGoodbye =
            when (st /= Defunct && isNewVersion version) $
              void $ trySync (restore (sendRequestIO rawConnection timeout_milliseconds RGoodbye))
      sendGoodbye `finally`
        void (trySync (C.close rawConnection timeout_milliseconds))


-- | States in which Bolt permits sending a @RESET@ message.
resettableStates :: [ServerState]
resettableStates = [Ready, Streaming, TXready, TXstreaming, Failed, Interrupted]


-- | Send @RESET@ and transition the connection back to 'Ready'.
-- Rejects 'Defunct', 'Disconnected', 'Authentication', and 'Connected'
-- connections with 'InvalidState'. Marks 'Defunct' if the reset fails or any
-- exception interrupts the wire round-trip.
reset :: HasCallStack => Connection -> IO ()
reset conn@Connection{rawConnection, timeout_milliseconds, server_state} =
  mask $ \restore -> do
    requireStateIO conn resettableStates "RESET"
    response <- restore (sendRequestIO rawConnection timeout_milliseconds RReset
                         >> receiveResponseIO rawConnection timeout_milliseconds)
                  `onException` writeIORef server_state Defunct
    case response of
      RSuccess _ -> writeIORef server_state Ready
      _          -> do
        writeIORef server_state Defunct
        throwIO ResetFailed


-- | Check if a 'Connection' is alive by sending @RESET@ and expecting @SUCCESS@.
-- Returns 'False' immediately without wire I\/O if the connection is not in a
-- resettable state. Asynchronous exceptions mark the connection 'Defunct' and
-- propagate.
ping :: Connection -> IO Bool
ping Connection{rawConnection, timeout_milliseconds, server_state} =
  mask $ \restore -> do
    st <- readIORef server_state
    if st `notElem` resettableStates
      then pure False
      else do
        result <- try @SomeException $ restore $ do
          sendRequestIO rawConnection timeout_milliseconds RReset
          receiveResponseIO rawConnection timeout_milliseconds
        case result of
          Right (RSuccess _) -> writeIORef server_state Ready >> pure True
          Right _            -> writeIORef server_state Defunct >> pure False
          Left e
            | Just (_ :: SomeAsyncException) <- fromException e -> do
                writeIORef server_state Defunct
                throwIO e
            | otherwise -> do
                writeIORef server_state Defunct
                pure False


-- | Update the server state.
setState :: Connection -> ServerState -> IO ()
setState Connection{server_state} = writeIORef server_state


-- | Get the current server state.
getState :: Connection -> IO ServerState
getState Connection{server_state} = readIORef server_state


-- | Perform the Bolt binary handshake and protocol-version-specific @HELLO@
-- (+ @LOGON@ on Bolt 5.1+).
handshake :: HasCallStack => NC.Connection -> Int -> ValidatedConfig -> IO (Version, T.Text, T.Text, Bool, Maybe Int)
handshake rawConn tout ValidatedConfig{vcConfig = Config{user_agent, scheme = authScheme, routing}, vcVersions} = do
  -- https://neo4j.com/docs/bolt/current/bolt/handshake/#_bolt_identification
  let handshakeBytes = BSL.toStrict $ BB.toLazyByteString $
        BB.word32BE 0x6060B017 <> foldMap BB.word32BE vcVersions
  C.send rawConn tout handshakeBytes
  serverVersionWord <- C.receiveWord32BE rawConn tout
  unless (versionAccepted serverVersionWord vcVersions) $
    throwIO $ UnsupportedServerVersion serverVersionWord
  let serverVer = decodeVersion serverVersionWord
  if supportsLogonLogoff serverVer
    then handshakeV51 rawConn tout serverVer user_agent authScheme routing
    else handshakeLegacy rawConn tout serverVer user_agent authScheme routing


authFailureError :: T.Text -> Response -> Error
authFailureError _ (RFailure Failure{code, message})
  | "Neo.ClientError.Security." `T.isPrefixOf` code = AuthentificationFailed
  | otherwise = ResponseErrorFailure code message
authFailureError msg _ = WrongMessageFormat ("Unexpected response to " <> msg)


handshakeV51
  :: HasCallStack
  => NC.Connection -> Int -> Version -> UserAgent -> Scheme -> Routing
  -> IO (Version, T.Text, T.Text, Bool, Maybe Int)
handshakeV51 rawConn tout serverVersion userAgent authScheme routing = do
  -- Bolt 5.1+: HELLO without credentials (no scheme/principal/credentials fields)
  let helloMap = HM.fromList $
        ("user_agent", PS.toPs userAgent) :
        -- Bolt 5.3+ requires bolt_agent dictionary
        [("bolt_agent", PsDictionary $ HM.singleton "product" (PS.toPs userAgent))
        | serverVersion >= Version { major = 5, minor = 3 }] <>
        (case routing of
          NoRouting -> []
          r         -> [("routing", PsDictionary (routingContextMap r))])
  sendPsIO rawConn tout (structFromDict 0x01 helloMap)
  helloResponse <- receiveResponseIO rawConn tout
  case helloResponse of
    RSuccess meta -> do
      let (agent, connId, telem, idleTO) = extractHelloMeta meta
      sendRequestIO rawConn tout (RLogon $ Logon authScheme)
      logonResponse <- receiveResponseIO rawConn tout
      case logonResponse of
        RSuccess _ -> pure (serverVersion, agent, connId, telem, idleTO)
        other      -> throwIO (authFailureError "LOGON" other)
    RFailure Failure{code, message} -> throwIO (ResponseErrorFailure code message)
    _ -> throwIO (WrongMessageFormat "Unexpected response to HELLO")


handshakeLegacy
  :: HasCallStack
  => NC.Connection -> Int -> Version -> UserAgent -> Scheme -> Routing
  -> IO (Version, T.Text, T.Text, Bool, Maybe Int)
handshakeLegacy rawConn tout serverVersion userAgent authScheme routing = do
  -- Bolt 4.4: include patch_bolt=["utc"] to receive UTC-based DateTime (0x49/0x69).
  let needsPatch = serverVersion.major == 4
  sendRequestIO rawConn tout (RHello $ Hello userAgent authScheme routing needsPatch)
  response <- receiveResponseIO rawConn tout
  case response of
    RSuccess meta -> do
      let (agent, connId, _telem, idleTO) = extractHelloMeta meta
      pure (serverVersion, agent, connId, False, idleTO)
    other -> throwIO (authFailureError "HELLO" other)


extractHelloMeta :: HM.HashMap T.Text Ps -> (T.Text, T.Text, Bool, Maybe Int)
extractHelloMeta meta = (agent, connId, telem, idleTO)
  where
    agent  = psToText $ HM.lookupDefault (PsString "") "server" meta
    connId = psToText $ HM.lookupDefault (PsString "") "connection_id" meta
    telem  = case HM.lookup "hints" meta of
      Just (PsDictionary hints) -> case HM.lookup "telemetry.enabled" hints of
        Just (PsBoolean b) -> b
        _                  -> False
      _ -> False
    idleTO = case HM.lookup "hints" meta of
      Just (PsDictionary hints) -> case HM.lookup "connection.recv_timeout_seconds" hints of
        Just (PsInteger n) -> toIntegralSized n
        _                  -> Nothing
      _ -> Nothing
    psToText (PsString t) = t
    psToText _            = ""


-- | Check if a server version response matches any of the client's version specs.
-- The client sends compact version specs: word32 = @[0, range, minor, major]@.
-- The server responds with: word32 = @[0, 0, minor, major]@ (or @0@ if no version
-- could be negotiated).
versionAccepted :: Word32 -> [Word32] -> Bool
versionAccepted 0 _ = False
versionAccepted serverVer specs
  | (serverVer .&. 0xFFFF0000) /= 0 = False
  | otherwise = any matches specs
  where
    serverMajor = versionMajor serverVer
    serverMinor = versionMinor serverVer
    matches 0 = False
    matches spec =
      let specMajor = versionMajor spec
          specMinor = versionMinor spec
          specRange = fromIntegral ((spec `shiftR` 16) .&. 0xFF) :: Word8
      in serverMajor == specMajor
         && serverMinor <= specMinor
         && specMinor - serverMinor <= specRange


-- | Plain-IO core: receive and decode a chunked BOLT response from the wire.
-- Silently skips NOOP chunks (zero-length messages used as keep-alive probes
-- since Bolt 4.1).
receiveResponseIO :: HasCallStack => NC.Connection -> Int -> IO Response
receiveResponseIO rawConn tout = readMessage
  where
    readMessage = do
      chunks <- readChunks []
      let bs = BS.concat (reverse chunks)
      if BS.null bs
        then readMessage  -- NOOP: discard and read next message
        else case PS.unpack' bs of
          Left e         -> throwIO $ CannotReadResponse e
          Right response -> pure response

    readChunks acc = do
      size <- C.receiveWord16BE rawConn tout
      if size == 0
        then pure acc
        else do
          chunk <- C.receiveBytestring rawConn tout (fromIntegral size)
          readChunks (chunk : acc)


-- | Plain-IO core: serialize and send a BOLT request as chunked data on the wire.
sendRequestIO :: HasCallStack => NC.Connection -> Int -> Request -> IO ()
sendRequestIO rawConn tout request = sendPsIO rawConn tout (PS.toPs request)

-- | Plain-IO core: serialize and send multiple pipelined BOLT requests in a
-- single coalesced write (avoiding split TCP segments under @TCP_NODELAY@).
sendRequestsIO :: HasCallStack => NC.Connection -> Int -> [Request] -> IO ()
sendRequestsIO rawConn tout reqs =
  C.send rawConn tout $ BSL.toStrict $ BB.toLazyByteString $
    foldMap (chunkMessageBuilder . PS.pack . PS.toPs) reqs

sendPsIO :: HasCallStack => NC.Connection -> Int -> Ps -> IO ()
sendPsIO rawConn tout ps = C.send rawConn tout (chunkMessage (PS.pack ps))

chunkMessageBuilder :: BSL.ByteString -> BB.Builder
chunkMessageBuilder bs =
  foldMap addChunkHeader (chunksOfBSL 65_535 bs) <> BB.word16BE 0
  where
    addChunkHeader :: BSL.ByteString -> BB.Builder
    addChunkHeader chunk =
      let size = fromIntegral (BSL.length chunk) :: Word16
      in BB.word16BE size <> BB.lazyByteString chunk

-- | Frame a serialized PackStream message into Bolt 16-bit length-prefixed
-- chunks (max 65,535 bytes each), terminated by a @0x0000@ end-of-message marker.
chunkMessage :: BSL.ByteString -> BS.ByteString
chunkMessage = BSL.toStrict . BB.toLazyByteString . chunkMessageBuilder


-- | Send @LOGOFF@, expect @SUCCESS@, transition to 'Authentication' state.
-- Only valid on Bolt 5.1+ connections in 'Ready' state.
logoff :: HasCallStack => Connection -> IO ()
logoff conn@Connection{version, server_state} = do
  unless (supportsLogonLogoff version) $
    throwIO $ WrongMessageFormat "LOGOFF requires Bolt 5.1+"
  roundTripSuccessIO conn [Ready] "LOGOFF" RLogoff $ \_ ->
    writeIORef server_state Authentication


-- | Send @LOGON@ with credentials, expect @SUCCESS@, transition to 'Ready' state.
-- Only valid on Bolt 5.1+ connections in 'Authentication' state.
logon :: HasCallStack => Connection -> Scheme -> IO ()
logon conn@Connection{version, server_state} authScheme = do
  unless (supportsLogonLogoff version) $
    throwIO $ WrongMessageFormat "LOGON requires Bolt 5.1+"
  roundTripIO conn [Authentication] "LOGON" (RLogon $ Logon authScheme) $ \response _restore ->
    case response of
      RSuccess _ -> writeIORef server_state Ready
      other -> do
        writeIORef server_state Defunct
        throwIO (authFailureError "LOGON" other)


-- | Send a @TELEMETRY@ message if the server supports it (Bolt 5.4+).
-- No-op if telemetry is not enabled or version < 5.4.
sendTelemetry :: HasCallStack => Connection -> TelemetryApi -> IO ()
sendTelemetry conn@Connection{telemetry_enabled, version} api
  | telemetry_enabled && supportsTelemetry version =
      roundTripSuccessIO conn [Ready] "TELEMETRY" (RTelemetry api) (\_ -> pure ())
  | otherwise = pure ()


-- ---------------------------------------------------------------------------
-- Connection accessors
-- ---------------------------------------------------------------------------

-- | Get the negotiated BOLT protocol 'Version'.
connectionVersion :: Connection -> Version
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
touchConnection :: Connection -> IO ()
touchConnection Connection{lastActivity} = do
  now <- getMonotonicTimeNSec
  writeIORef lastActivity now

-- | Get the monotonic timestamp (in nanoseconds) of the last connection activity.
connectionLastActivity :: Connection -> IO Word64
connectionLastActivity Connection{lastActivity} = readIORef lastActivity

-- | Get the monotonic timestamp (in nanoseconds) when this connection was created.
connectionCreatedAt :: Connection -> Word64
connectionCreatedAt Connection{createdAt} = createdAt


-- ---------------------------------------------------------------------------
-- Transaction primitives (plain IO)
-- ---------------------------------------------------------------------------

-- | Try to reset a connection after a failure; if reset fails with a
-- synchronous error, mark the connection 'Defunct' instead of masking the
-- original error. No-op if not in a resettable state. Asynchronous exceptions
-- propagate.
safeReset :: Connection -> IO ()
safeReset conn = do
  st <- getState conn
  when (st `elem` resettableStates) $ do
    res <- trySync (reset conn)
    case res of
      Right () -> pure ()
      Left _   -> setState conn Defunct


-- | Log synchronous transaction-control failures (@BEGIN@\/@COMMIT@\/@ROLLBACK@)
-- through 'queryErrorLogger' when configured.
withTxErrorLog :: Connection -> T.Text -> IO a -> IO a
withTxErrorLog Connection{queryErrorLogger} label =
  withErrorLogger queryErrorLogger label HM.empty


-- | Begin an explicit transaction.
beginTx :: HasCallStack => Connection -> Begin -> IO ()
beginTx conn@Connection{server_state} params = withTxErrorLog conn "BEGIN" $
  roundTripSuccessIO conn [Ready] "BEGIN" (RBegin params) $ \_ ->
    writeIORef server_state TXready

-- | Commit the current transaction and return the bookmark (if any).
commitTx :: HasCallStack => Connection -> IO (Maybe T.Text)
commitTx conn@Connection{server_state} = withTxErrorLog conn "COMMIT" $
  roundTripSuccessIO conn [TXready] "COMMIT" RCommit $ \meta -> do
    writeIORef server_state Ready
    pure $ extractBookmark meta

-- | Unlogged @ROLLBACK@ primitive used by both 'rollbackTx' and 'tryRollback'.
rollbackTxRaw :: HasCallStack => Connection -> IO ()
rollbackTxRaw conn@Connection{server_state} =
  roundTripSuccessIO conn [TXready] "ROLLBACK" RRollback $ \_ ->
    writeIORef server_state Ready

-- | Roll back the current transaction.
rollbackTx :: HasCallStack => Connection -> IO ()
rollbackTx conn = withTxErrorLog conn "ROLLBACK" (rollbackTxRaw conn)


-- | Try to roll back the current transaction, ignoring synchronous errors.
-- Used as cleanup in transaction exception\/abort handlers without firing
-- 'queryErrorLogger'.
tryRollback :: Connection -> IO ()
tryRollback conn = do
  st <- getState conn
  case st of
    TXready -> do
      r <- trySync (rollbackTxRaw conn)
      case r of
        Right () -> pure ()
        Left _   -> do
          st' <- getState conn
          unless (st' == Ready || st' == Defunct || st' == Disconnected) $
            safeReset conn
    TXstreaming -> safeReset conn
    Failed      -> safeReset conn
    _           -> pure ()


-- | Complete an explicit-decision transaction ('RollbackTx' or 'CommitTx').
--
-- * 'RollbackTx': rolls back cleanly and returns @'TxRolledBack' val@.
-- * 'CommitTx': sends @COMMIT@ under the supplied @restore@ wrapper.
--   Explicit server rejections ('ResponseErrorFailure') and pre-send state
--   errors ('InvalidState') propagate as exceptions (keeping the connection
--   healthy in 'Ready' whenever reset succeeds), while genuinely ambiguous
--   wire\/timeout\/framing failures mark the connection 'Defunct' and return
--   @'TxCommitUnconfirmed' val err@.
finishTxOutcome
  :: HasCallStack
  => Connection
  -> (forall x. IO x -> IO x)
  -> (SomeException -> IO ())
  -> a
  -> TxDecision
  -> IO (TxOutcome a)
finishTxOutcome conn _restore _onErr val RollbackTx = do
  tryRollback conn
  pure (TxRolledBack val)
finishTxOutcome conn restore onErr val CommitTx = do
  commitRes <- trySync (restore (commitTx conn))
  case commitRes of
    Right mBm -> pure (TxCommitted val mBm)
    Left err -> case fromException @Error err of
      Just (ResponseErrorFailure _ _) -> do
        onErr err
        throwIO err
      Just ResponseErrorIgnored -> do
        onErr err
        throwIO err
      Just (InvalidState _ _) -> do
        tryRollback conn
        throwIO err
      _ -> do
        onErr err
        setState conn Defunct
        pure (TxCommitUnconfirmed val err)


-- ---------------------------------------------------------------------------
-- Plain IO wire helpers
-- ---------------------------------------------------------------------------

-- | Check the connection state, throwing 'InvalidState' if wrong.
requireStateIO :: HasCallStack => Connection -> [ServerState] -> T.Text -> IO ()
requireStateIO conn allowed action = withFrozenCallStack $ do
  st <- getState conn
  unless (st `elem` allowed) $ throwIO $ InvalidState st action

-- | Perform a masked Bolt wire round-trip (state check + send + receive) and
-- invoke the response handler while still masked so state transitions cannot
-- be split from the wire frame by an asynchronous exception. Any exception
-- during send or receive marks the connection 'Defunct'.
roundTripIO
  :: HasCallStack
  => Connection
  -> [ServerState]
  -> T.Text
  -> Request
  -> (Response -> (forall x. IO x -> IO x) -> IO a)
  -> IO a
roundTripIO conn@Connection{rawConnection, timeout_milliseconds} allowed label req handleResp =
  mask $ \restore -> do
    requireStateIO conn allowed label
    response <- restore (sendRequestIO rawConnection timeout_milliseconds req
                         >> receiveResponseIO rawConnection timeout_milliseconds)
                  `onException` setState conn Defunct
    handleResp response restore

-- | Masked wire round-trip for control messages expecting @RSuccess@.
roundTripSuccessIO
  :: HasCallStack
  => Connection
  -> [ServerState]
  -> T.Text
  -> Request
  -> (HM.HashMap T.Text Ps -> IO a)
  -> IO a
roundTripSuccessIO conn@Connection{server_state} allowed label req onSuccess =
  roundTripIO conn allowed label req $ \response restore ->
    case response of
      RSuccess meta -> onSuccess meta
      RFailure Failure{code, message} -> do
        writeIORef server_state Failed
        restore (safeReset conn)
        throwIO $ ResponseErrorFailure code message
      RIgnored -> do
        writeIORef server_state Failed
        restore (safeReset conn)
        throwIO ResponseErrorIgnored
      RRecord _ -> do
        writeIORef server_state Defunct
        throwIO $ WrongMessageFormat ("Unexpected RECORD response to " <> label)

markDefunctIfOpen :: Connection -> IO ()
markDefunctIfOpen conn = do
  st <- getState conn
  unless (st == Disconnected) $ setState conn Defunct

-- | Send a request, throwing on wire error and marking the connection 'Defunct'
-- (unless already 'Disconnected').
flushIO :: HasCallStack => Connection -> Request -> IO ()
flushIO conn@Connection{rawConnection, timeout_milliseconds} req =
  sendRequestIO rawConnection timeout_milliseconds req
    `onException` markDefunctIfOpen conn

-- | Receive a response, throwing on wire\/parse error and marking the connection
-- 'Defunct' (unless already 'Disconnected').
fetchIO :: HasCallStack => Connection -> IO Response
fetchIO conn@Connection{rawConnection, timeout_milliseconds} =
  receiveResponseIO rawConnection timeout_milliseconds
    `onException` markDefunctIfOpen conn
