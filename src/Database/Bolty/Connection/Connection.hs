{-# LANGUAGE RecordWildCards #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE FlexibleContexts #-}

module Database.Bolty.Connection.Connection
  ( connect
  , close
  , send
  , receiveBytestring
  , receiveBinary
  ) where

import           Control.Monad.Trans    (MonadIO(..))
import           Data.Binary            (Binary, decode, encode)
import           Data.Bits              (Bits, zeroBits)
import           Data.Default           (Default(..))
import           Data.Typeable          (Typeable)
import           Data.Word              (Word16)
import           Foreign.Storable       (Storable)
import           GHC.Stack              (HasCallStack, withFrozenCallStack)
import           Network.Connection     (ConnectionParams(..), connectTo, connectionClose,
                                        connectionGetExact, connectionPut,
                                        initConnectionContext)
import qualified Data.ByteString        as BS
import qualified Data.ByteString.Lazy   as BSL
import qualified Data.Text              as T
import qualified System.Timeout         as ST (timeout)
import           TextShow               (TextShow, showt)

import           Database.Bolty.Connection.Type (ConnectionWithTimeout(..))


timeoutThrow :: (HasCallStack, TextShow b) => Int -> b -> IO a -> IO a
timeoutThrow milliseconds associated_data action = withFrozenCallStack $ do
  res <- ST.timeout (milliseconds * 1_000) action
  case res of
    Just a  -> return a
    Nothing -> fail $ "Timeout: " ++ show (showt associated_data)


connect :: (MonadIO m, HasCallStack) => Bool -> T.Text -> Word16 -> Int -> m ConnectionWithTimeout
connect use_tls host port timeout = liftIO $ do
  ctx <- initConnectionContext
  let params = ConnectionParams
        { connectionHostname  = T.unpack host
        , connectionPort      = fromIntegral port
        , connectionUseSecure = if use_tls then Just def else Nothing
        , connectionUseSocks  = Nothing
        }
  conn <- timeoutThrow timeout ("connecting to " <> host <> ":" <> showt port) $ connectTo ctx params
  pure $ ConnectionWithTimeout conn timeout


close :: (MonadIO m, HasCallStack) => ConnectionWithTimeout -> m ()
close ConnectionWithTimeout{..} = liftIO $ timeoutThrow timeout_milliseconds ("closing connection" :: T.Text) $ connectionClose connection


receiveBytestring :: (MonadIO m, HasCallStack) => ConnectionWithTimeout -> Int -> m BS.ByteString
receiveBytestring ConnectionWithTimeout{connection, timeout_milliseconds} size =
  liftIO $ timeoutThrow timeout_milliseconds ("receiving " <> showt size <> " bytes") $ connectionGetExact connection size


receiveBinary :: (Typeable a, Binary a, Storable a, Bits a, MonadIO m, HasCallStack) => ConnectionWithTimeout -> Int -> m a
receiveBinary ConnectionWithTimeout{connection, timeout_milliseconds} size =
  fmap (decode . BSL.fromStrict) $ liftIO $ timeoutThrow timeout_milliseconds ("receiving data" :: T.Text) $ connectionGetExact connection size


send :: (Binary a, TextShow a, MonadIO m, HasCallStack) => ConnectionWithTimeout -> a -> m ()
send ConnectionWithTimeout{connection, timeout_milliseconds} bin_data = do
  let bytes = BSL.toStrict $ encode bin_data
  let timeout_message = "sending " <> showt (BS.length bytes) <> " bytes of data: " <> showt bin_data
  liftIO $ timeoutThrow timeout_milliseconds timeout_message $ connectionPut connection bytes
