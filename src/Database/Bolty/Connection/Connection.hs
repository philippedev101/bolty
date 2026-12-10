-- | Internal module. Not part of the public API.
module Database.Bolty.Connection.Connection
  ( connect
  , close
  , send
  , receiveBytestring
  , receiveBinary
  ) where

import           Control.Exception                (Handler(..), IOException, SomeException,
                                                   bracketOnError, catches, throwIO, toException)
import           Data.Default                     (Default(..))
import           Data.Persist                     (HasEndianness, runGet, getBE)
import           Data.Word                        (Word16, Word64)
import           GHC.Clock                        (getMonotonicTimeNSec)
import           GHC.Stack                        (HasCallStack, withFrozenCallStack)
import           Network.Connection               (Connection, ConnectionParams(..),
                                                   connectFromSocket, connectionClose,
                                                   connectionGetExact, connectionPut,
                                                   initConnectionContext)
import qualified Data.ByteString                  as BS
import qualified Data.Text                        as T
import qualified Network.Socket                   as NS
import qualified System.Timeout                   as ST (timeout)
import           TextShow                         (showt)

import           Database.Bolty.Connection.Type   (Error(TimeOut))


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
  ctx <- initConnectionContext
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
      let label = "connecting to " <> host <> ":" <> showt port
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
  timeoutThrow timeout ("receiving " <> showt size <> " bytes") $ connectionGetExact conn size


-- | Receive and decode a big-endian binary value from the connection.
receiveBinary :: forall a. (HasEndianness a, HasCallStack) => Connection -> Int -> Int -> IO a
receiveBinary conn timeout size = do
  bs <- timeoutThrow timeout "receiving data" $ connectionGetExact conn size
  case runGet (getBE @a) bs of
    Left e  -> fail $ "receiveBinary: " ++ e
    Right a -> pure a


-- | Send raw bytes over the connection with a timeout.
send :: HasCallStack => Connection -> Int -> BS.ByteString -> IO ()
send conn timeout bytes = do
  let timeout_message = "sending " <> showt (BS.length bytes) <> " bytes"
  timeoutThrow timeout timeout_message $ connectionPut conn bytes
