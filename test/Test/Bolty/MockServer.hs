module Test.Bolty.MockServer
  ( MockReply(..)
  , MockServerError(..)
  , MockServerOpts(..)
  , defaultMockOpts
  , recvExact
  , recvBoltMsg
  , sendBoltResp
  , withMockBoltServer
  , withMockBoltServerMsg
  , withMockBoltServerOnGoodbye
  , withMockBoltServerCustom
  , withSilentTcpServer
  , withRefusingPort
  , mkLoopbackConfig
  , mkRoutingTableResp
  , mkRoutingTableRespFull
  ) where

import           Control.Concurrent               (MVar, ThreadId, forkIO, forkIOWithUnmask,
                                                   killThread, newEmptyMVar, putMVar, readMVar,
                                                   takeMVar, tryPutMVar)
import           Control.Exception                (Exception, IOException, SomeAsyncException, SomeException,
                                                   bracket, fromException, mask_, throwIO, try)
import           Control.Monad                    (void)
import           System.IO.Error                  (isUserError)
import qualified Control.Monad.Catch              as MC
import qualified Data.ByteString                  as BS
import           Data.Default                     (def)
import qualified Data.HashMap.Lazy                as H
import           Data.IORef                       (atomicModifyIORef', newIORef, readIORef)
import           Data.Int                         (Int64)
import           Data.Kind                        (Type)
import           Data.PackStream                  (pack, unpack')
import           Data.PackStream.Ps               (Ps(..), PackStream(..))
import qualified Data.Text                        as T
import qualified Data.Vector                      as V
import           Data.Word                        (Word8, Word16)
import qualified Network.Socket                   as NS
import qualified Network.Socket.ByteString        as NSB
import qualified Validation                       as Val

import           Database.Bolty                   (Config(..), ValidatedConfig, validateConfig)
import           Database.Bolty.Connection.Pipe   (chunkMessage)
import           Database.Bolty.Logging           (QueryErrorLog)
import           Database.Bolty.Message.Response  (Response(..))


-- | Framing or protocol error raised by the mock server on malformed client input.
type MockServerError :: Type
newtype MockServerError = MockServerError String
  deriving stock (Show)

instance Exception MockServerError

-- | What the mock Bolt server should do in response to a received message.
type MockReply :: Type
data MockReply
  = MockSend ![Response]        -- ^ Send 0 or more Bolt responses in order and continue.
  | MockSendRaw !BS.ByteString  -- ^ Send raw pre-framed bytes and continue.
  | MockClose                   -- ^ Close the socket immediately.

-- | Full configuration for a mock loopback Bolt server.
type MockServerOpts :: Type
data MockServerOpts = MockServerOpts
  { msNegotiatedBytes :: !BS.ByteString
    -- ^ 4-byte Bolt version reply (default: @[0x00, 0x00, 0x04, 0x05]@ for Bolt 5.4).
  , msOnHandshake     :: !(BS.ByteString -> IO ())
    -- ^ Hook receiving the client's 20-byte Bolt handshake.
  , msOnGoodbye       :: !(IO ())
    -- ^ Hook invoked when the client sends @GOODBYE@ (@0x02@).
  , msHandler         :: !((Word8, V.Vector Ps) -> IO MockReply)
    -- ^ Message handler invoked for each non-@GOODBYE@ request.
  }

defaultMockOpts :: ((Word8, V.Vector Ps) -> IO MockReply) -> MockServerOpts
defaultMockOpts h = MockServerOpts
  { msNegotiatedBytes = BS.pack [0x00, 0x00, 0x04, 0x05]
  , msOnHandshake     = const (pure ())
  , msOnGoodbye       = pure ()
  , msHandler         = h
  }

-- | Read exactly @n@ bytes from a connected TCP socket; returns 'Nothing' on EOF.
recvExact :: NS.Socket -> Int -> IO (Maybe BS.ByteString)
recvExact sock total = go total []
  where
    go 0 acc = pure $ Just (BS.concat (reverse acc))
    go remBytes acc = do
      bs <- NSB.recv sock remBytes
      if BS.null bs
        then pure Nothing
        else go (remBytes - BS.length bs) (bs : acc)

-- | Read a single Bolt chunked message from the socket.
-- Returns @Right Nothing@ on clean EOF, @Right (Just (tag, fields))@ on a valid
-- PackStream structure, or @Left err@ on malformed PackStream framing.
recvBoltMsg :: NS.Socket -> IO (Either String (Maybe (Word8, V.Vector Ps)))
recvBoltMsg sock = readChunks []
  where
    readChunks acc = do
      mHdr <- recvExact sock 2
      case mHdr of
        Nothing -> pure $ if null acc then Right Nothing else Left "MockServer: truncated Bolt chunk header"
        Just hdr ->
          let sz = fromIntegral (BS.index hdr 0) * 256 + fromIntegral (BS.index hdr 1)
          in if sz == 0
               then
                 let payload = BS.concat (reverse acc)
                 in if BS.null payload
                      then readChunks []
                      else case unpack' payload of
                        Right (PsStructure tag fs) -> pure (Right (Just (tag, fs)))
                        Right other                -> pure (Left ("MockServer: expected PsStructure, got " <> show other))
                        Left err                   -> pure (Left ("MockServer: PackStream unpack failed: " <> T.unpack err))
               else do
                 mBody <- recvExact sock sz
                 case mBody of
                   Nothing   -> pure (Left "MockServer: truncated Bolt chunk body")
                   Just body -> readChunks (body : acc)

-- | Send a Bolt chunked PackStream 'Response' over the socket.
sendBoltResp :: NS.Socket -> Response -> IO ()
sendBoltResp sock resp = NSB.sendAll sock (chunkMessage (pack (toPs resp)))

-- | Run a local loopback mock TCP Bolt 5.4 server on an ephemeral port.
withMockBoltServer :: (Word8 -> IO (Maybe Response)) -> (Word16 -> IO a) -> IO a
withMockBoltServer handler = withMockBoltServerMsg (\(tag, _) -> handler tag)

-- | Variant of 'withMockBoltServer' passing both the structure tag and payload fields.
withMockBoltServerMsg :: ((Word8, V.Vector Ps) -> IO (Maybe Response)) -> (Word16 -> IO a) -> IO a
withMockBoltServerMsg = withMockBoltServerOnGoodbye (pure ())

-- | Variant of 'withMockBoltServerMsg' that runs an @IO ()@ hook on @GOODBYE@.
withMockBoltServerOnGoodbye :: IO () -> ((Word8, V.Vector Ps) -> IO (Maybe Response)) -> (Word16 -> IO a) -> IO a
withMockBoltServerOnGoodbye onGoodbye handler =
  withMockBoltServerCustom (defaultMockOpts toReply) { msOnGoodbye = onGoodbye }
  where
    toReply msg = do
      mResp <- handler msg
      pure $ maybe MockClose (\r -> MockSend [r]) mResp

-- | Fully configurable mock loopback Bolt TCP server.
-- Captures unexpected synchronous exceptions raised by handler hooks or
-- malformed client framing and rethrows them on teardown so broken mock
-- handlers can never produce silent false positives.
withMockBoltServerCustom :: MockServerOpts -> (Word16 -> IO a) -> IO a
withMockBoltServerCustom MockServerOpts{..} action =
  bracket openListen NS.close $ \listenSock -> do
    port <- fromIntegral <$> NS.socketPort listenSock
    clientsRef <- newIORef ([] :: [(ThreadId, MVar ())])
    serverErrsRef <- newIORef ([] :: [SomeException])
    let cleanup acceptTid = do
          killThread acceptTid
          clients <- atomicModifyIORef' clientsRef (\cs -> ([], cs))
          mapM_ (killThread . fst) clients
          mapM_ (takeMVar . snd) clients
    res <- bracket (forkIO (acceptLoop listenSock clientsRef serverErrsRef)) cleanup $ \_ ->
      action port
    errs <- readIORef serverErrsRef
    case reverse errs of
      (e:_) -> throwIO e
      []    -> pure res
  where
    openListen = do
      s <- NS.socket NS.AF_INET NS.Stream NS.defaultProtocol
      NS.setSocketOption s NS.ReuseAddr 1
      NS.bind s (NS.SockAddrInet 0 (NS.tupleToHostAddress (127, 0, 0, 1)))
      NS.listen s 16
      pure s

    recordServerErr errsRef e
      | Just (_ :: SomeAsyncException) <- fromException e = pure ()
      | Just (ioe :: IOException) <- fromException e, not (isUserError ioe) = pure ()
      | otherwise = atomicModifyIORef' errsRef (\es -> (e : es, ()))

    acceptLoop listenSock clientsRef errsRef = do
      res <- mask_ $ do
        r <- try @SomeException (NS.accept listenSock)
        case r of
          Left _ -> pure False
          Right (clientSock, _) -> do
            doneVar <- newEmptyMVar
            tid <- forkIOWithUnmask $ \unmask -> do
              (try @SomeException (unmask (serveClient clientSock)) >>= either (recordServerErr errsRef) pure)
                `MC.finally` ((try @SomeException (NS.close clientSock) >> pure ()) `MC.finally` putMVar doneVar ())
            atomicModifyIORef' clientsRef (\cs -> ((tid, doneVar) : cs, ()))
            pure True
      if res then acceptLoop listenSock clientsRef errsRef else pure ()

    serveClient clientSock = do
      mHandshake <- recvExact clientSock 20
      case mHandshake of
        Nothing -> pure ()
        Just hs -> do
          msOnHandshake hs
          NSB.sendAll clientSock msNegotiatedBytes
          msgLoop clientSock

    msgLoop clientSock = do
      eMsg <- recvBoltMsg clientSock
      case eMsg of
        Left err             -> throwIO (MockServerError err)
        Right Nothing        -> pure ()
        Right (Just (0x02, _)) -> msOnGoodbye
        Right (Just msg)     -> do
          reply <- msHandler msg
          case reply of
            MockClose -> pure ()
            MockSend resps -> do
              mapM_ (sendBoltResp clientSock) resps
              msgLoop clientSock
            MockSendRaw raw -> do
              NSB.sendAll clientSock raw
              msgLoop clientSock

-- | Run a silent TCP listener that accepts connections and never sends bytes.
withSilentTcpServer :: (Word16 -> IO a) -> IO a
withSilentTcpServer action =
  bracket openListen NS.close $ \listenSock -> do
    port <- fromIntegral <$> NS.socketPort listenSock
    clientsRef <- newIORef ([] :: [(ThreadId, MVar ())])
    stopVar <- newEmptyMVar
    let cleanup acceptTid = do
          void $ tryPutMVar stopVar ()
          killThread acceptTid
          clients <- atomicModifyIORef' clientsRef (\cs -> ([], cs))
          mapM_ (killThread . fst) clients
          mapM_ (takeMVar . snd) clients
    bracket (forkIO (acceptLoop listenSock clientsRef stopVar)) cleanup $ \_ ->
      action port
  where
    openListen = do
      s <- NS.socket NS.AF_INET NS.Stream NS.defaultProtocol
      NS.setSocketOption s NS.ReuseAddr 1
      NS.bind s (NS.SockAddrInet 0 (NS.tupleToHostAddress (127, 0, 0, 1)))
      NS.listen s 16
      pure s

    acceptLoop listenSock clientsRef stopVar = do
      res <- mask_ $ do
        r <- try @SomeException (NS.accept listenSock)
        case r of
          Left _ -> pure False
          Right (clientSock, _) -> do
            doneVar <- newEmptyMVar
            tid <- forkIOWithUnmask $ \unmask ->
              unmask (readMVar stopVar)
                `MC.finally` ((try @SomeException (NS.close clientSock) >> pure ()) `MC.finally` putMVar doneVar ())
            atomicModifyIORef' clientsRef (\cs -> ((tid, doneVar) : cs, ()))
            pure True
      if res then acceptLoop listenSock clientsRef stopVar else pure ()

-- | Hold a bound, non-listening loopback TCP socket open so its ephemeral port
-- deterministically refuses connections without racing other processes.
withRefusingPort :: (Word16 -> IO a) -> IO a
withRefusingPort action =
  bracket (NS.socket NS.AF_INET NS.Stream NS.defaultProtocol) NS.close $ \s -> do
    NS.bind s (NS.SockAddrInet 0 (NS.tupleToHostAddress (127, 0, 0, 1)))
    p <- fromIntegral <$> NS.socketPort s
    action p

-- | Build a validated loopback 'ValidatedConfig' with TLS disabled.
mkLoopbackConfig :: Word16 -> Int -> Maybe (QueryErrorLog -> IO ()) -> IO ValidatedConfig
mkLoopbackConfig port toutMs mErrLog = do
  let cfg = def
        { host             = "127.0.0.1"
        , port             = port
        , use_tls          = False
        , timeout          = toutMs
        , queryErrorLogger = mErrLog
        }
  case validateConfig cfg of
    Val.Success vc -> pure vc
    Val.Failure e  -> fail ("mkLoopbackConfig failed: " <> show e)

-- | Build a Bolt @ROUTE@ 'RSuccess' response for the given role address lists.
mkRoutingTableResp :: Int64 -> [T.Text] -> [T.Text] -> [T.Text] -> Response
mkRoutingTableResp ttlSecs rtRouters rtReaders rtWriters =
  mkRoutingTableRespFull ttlSecs "neo4j" rtRouters rtReaders rtWriters

mkRoutingTableRespFull :: Int64 -> T.Text -> [T.Text] -> [T.Text] -> [T.Text] -> Response
mkRoutingTableRespFull ttlSecs dbName rtRouters rtReaders rtWriters =
  RSuccess $ H.singleton "rt" $ PsDictionary $ H.fromList
    [ ("ttl", PsInteger (fromIntegral ttlSecs))
    , ("db", PsString dbName)
    , ("servers", PsList $ V.fromList
        [ PsDictionary $ H.fromList
            [ ("role", PsString "ROUTE")
            , ("addresses", PsList $ V.fromList (map PsString rtRouters))
            ]
        , PsDictionary $ H.fromList
            [ ("role", PsString "READ")
            , ("addresses", PsList $ V.fromList (map PsString rtReaders))
            ]
        , PsDictionary $ H.fromList
            [ ("role", PsString "WRITE")
            , ("addresses", PsList $ V.fromList (map PsString rtWriters))
            ]
        ])
    ]
