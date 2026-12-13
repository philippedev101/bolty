-- | Internal module. Not part of the public API.
module Database.Bolty.Connection.Connection
  ( connect
  , close
  , send
  , receiveBytestring
  , receiveWord16BE
  , receiveWord32BE
  ) where

import           Control.Concurrent.MVar        (MVar, modifyMVar, newMVar)
import           Control.Exception              (Handler(..), IOException, SomeException,
                                                 bracketOnError, catches, throwIO, toException)
import           Data.Bits                      (shiftL, (.|.))
import qualified Data.ByteString                as BS
import           Data.Default                   (Default(..))
import qualified Data.Text                      as T
import           Data.Word                      (Word16, Word32, Word64)
import           GHC.Clock                      (getMonotonicTimeNSec)
import           GHC.Stack                      (HasCallStack, withFrozenCallStack)
import           Network.Connection             (Connection, ConnectionContext,
                                                 ConnectionParams(..), connectFromSocket,
                                                 connectionClose, connectionGetExact, connectionPut,
                                                 initConnectionContext)
import qualified Network.Socket                 as NS
import           System.IO.Unsafe               (unsafePerformIO)
import qualified System.Timeout                 as ST (timeout)

import           Database.Bolty.Connection.Type (Error(TimeOut))
import           Database.Bolty.Util            (showDecimal)


{-# NOINLINE sharedConnectionContext #-}
sharedConnectionContext :: MVar (Maybe ConnectionContext)
sharedConnectionContext = unsafePerformIO (newMVar Nothing)

getConnectionContext :: IO ConnectionContext
getConnectionContext = modifyMVar sharedConnectionContext $ \case
  Just ctx -> pure (Just ctx, ctx)
  Nothing  -> do
    ctx <- initConnectionContext
    pure (Just ctx, ctx)


timeoutThrow :: HasCallStack => Int -> T.Text -> IO a -> IO a
timeoutThrow milliseconds associatedData action = withFrozenCallStack $ do
  let us
        | milliseconds <= 0                   = 0
        | milliseconds > maxBound `div` 1_000 = maxBound
        | otherwise                           = milliseconds * 1_000
  res <- ST.timeout us action
  case res of
    Just a  -> pure a
    Nothing -> throwIO $ TimeOut associatedData


-- | Open a raw TCP connection to the given host and port with optional TLS.
-- Shares a single monotonic deadline across DNS resolution and all candidate
-- socket addresses so total connection time is bounded by @timeout@ while
-- still leaving budget to fail over across multiple resolved addresses.
connect :: HasCallStack => Bool -> T.Text -> Word16 -> Int -> IO (Connection, Int)
connect use_tls host port timeout = do
  startNs <- getMonotonicTimeNSec
  let totalNs :: Integer
      totalNs = toInteger startNs + toInteger (max 0 timeout) * 1_000_000
      deadlineNs :: Word64
      deadlineNs = if totalNs >= toInteger (maxBound :: Word64)
                     then maxBound
                     else fromInteger totalNs
      remainingMs :: T.Text -> IO Int
      remainingMs label = do
        now <- getMonotonicTimeNSec
        if now >= deadlineNs
          then throwIO $ TimeOut label
          else
            let remNs = deadlineNs - now
                remMs = ((remNs - 1) `div` 1_000_000) + 1
            in pure (fromIntegral (min remMs (fromIntegral (maxBound :: Int))))
  ctx <- getConnectionContext
  let params = ConnectionParams
        { connectionHostname  = T.unpack host
        , connectionPort      = fromIntegral port
        , connectionUseSecure = if use_tls then Just def else Nothing
        , connectionUseSocks  = Nothing
        }
  let hints = NS.defaultHints { NS.addrSocketType = NS.Stream }
  dnsMs <- remainingMs ("resolving " <> host)
  addrs <- timeoutThrow dnsMs ("resolving " <> host) $
    NS.getAddrInfo (Just hints) (Just $ T.unpack host) (Just $ show port)
  case addrs of
    [] -> fail $ "Cannot resolve " ++ T.unpack host
    _  -> tryAddrs remainingMs ctx params addrs
  where
    tryAddrs _ _ _ [] = fail $ "Cannot connect to " ++ T.unpack host ++ ":" ++ show port
    tryAddrs remainingMs ctx params (addr:rest) = do
      let label = "connecting to " <> host <> ":" <> showDecimal port
      connMs <- remainingMs label
      let attemptMs = max 1 (connMs `div` (1 + length rest))
      res <- (Right <$>
        bracketOnError (NS.openSocket addr) NS.close (\sock -> do
          NS.setSocketOption sock NS.NoDelay 1
          timeoutThrow attemptMs label $ do
            NS.connect sock (NS.addrAddress addr)
            conn <- connectFromSocket ctx sock params
            pure (conn, timeout)))
        `catches`
        [ Handler $ \(e :: IOException) -> pure (Left (toException e))
        , Handler $ \case
            e@(TimeOut _) -> pure (Left (toException e))
            other         -> throwIO other
        ]
      case res of
        Right ok -> pure ok
        Left (err :: SomeException)
          | null rest -> throwIO err
          | otherwise -> tryAddrs remainingMs ctx params rest


-- | Close a raw TCP connection.
close :: HasCallStack => Connection -> Int -> IO ()
close conn timeout = timeoutThrow timeout "closing connection" $ connectionClose conn


-- | Receive exactly @size@ bytes from the connection with a timeout.
receiveBytestring :: HasCallStack => Connection -> Int -> Int -> IO BS.ByteString
receiveBytestring conn timeout size =
  timeoutThrow timeout ("receiving " <> showDecimal size <> " bytes") $ connectionGetExact conn size


-- | Receive a big-endian 16-bit unsigned integer from the connection.
receiveWord16BE :: HasCallStack => Connection -> Int -> IO Word16
receiveWord16BE conn timeout = do
  bs <- timeoutThrow timeout "receiving 2 bytes" $ connectionGetExact conn 2
  pure $
    (fromIntegral (BS.index bs 0) `shiftL` 8)
    .|. fromIntegral (BS.index bs 1)


-- | Receive a big-endian 32-bit unsigned integer from the connection.
receiveWord32BE :: HasCallStack => Connection -> Int -> IO Word32
receiveWord32BE conn timeout = do
  bs <- timeoutThrow timeout "receiving 4 bytes" $ connectionGetExact conn 4
  pure $
    (fromIntegral (BS.index bs 0) `shiftL` 24)
    .|. (fromIntegral (BS.index bs 1) `shiftL` 16)
    .|. (fromIntegral (BS.index bs 2) `shiftL` 8)
    .|. fromIntegral (BS.index bs 3)


-- | Send raw bytes over the connection with a timeout.
send :: HasCallStack => Connection -> Int -> BS.ByteString -> IO ()
send conn timeout bytes = do
  let timeoutMessage = "sending " <> showDecimal (BS.length bytes) <> " bytes"
  timeoutThrow timeout timeoutMessage $ connectionPut conn bytes
