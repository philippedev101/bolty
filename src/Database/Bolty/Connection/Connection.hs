{-# LANGUAGE RecordWildCards #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE FlexibleContexts #-}


module Database.Bolty.Connection.Connection where

import           Control.Applicative    (pure, (<$>))
import           Control.Exception      (throwIO)
import           Control.Monad          (forM_, when)
import           Control.Monad.Trans    (MonadIO (..))
import           Data.ByteString        (ByteString, null)
import           Data.Default           (Default (..))
import           GHC.Stack              (HasCallStack, withFrozenCallStack)
import           Network.Socket         (PortNumber)
import           Network.Connection     (ConnectionParams (..), connectTo, connectionClose,
                                        connectionGetExact, connectionPut, connectionSetSecure,
                                        initConnectionContext, Connection)
import           Prelude                hiding (null)
import           System.Timeout         (timeout)
import qualified Data.Text as T
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as BSL
import Data.Binary
import Foreign.Storable
import Data.Bits

import Database.Bolty.Connection.Type
import TextShow
import qualified          System.Timeout as ST         (timeout)
import Data.Typeable
import Data.Binary.Put

-- import           Database.Bolty.Connection.Type (BoltError (..), ConnectionWithTimeout (..))




timeoutThrow :: HasCallStack => TextShow b => Int -> b -> IO a -> IO a
timeoutThrow milliseconds associated_data action = withFrozenCallStack $ do
  res <- ST.timeout (milliseconds * 1_000) action
  case res of
    Just a  -> return a
    Nothing -> throwIO $ TimeOut (showt associated_data)


connect :: MonadIO m => HasCallStack => Bool -> T.Text -> Word16 -> Int -> m ConnectionWithTimeout
connect use_tls host port timeout = liftIO $ do
  ctx <- initConnectionContext

  let params = ConnectionParams
        { connectionHostname  = T.unpack $ host
        , connectionPort      = fromIntegral port
        , connectionUseSecure = if use_tls then Just def else Nothing
        , connectionUseSocks  = Nothing
        }

  conn <- timeoutThrow timeout ("connecting to " <> host <> ":" <> showt port)  $ connectTo ctx params

  pure $ ConnectionWithTimeout conn timeout



close :: MonadIO m => HasCallStack => ConnectionWithTimeout -> m ()
close ConnectionWithTimeout{..} = liftIO $ timeoutThrow timeout_milliseconds ("closing connection" :: T.Text) $ connectionClose connection


-- https://neo4j.com/docs/bolt/current/bolt/message/#chunking
-- max chunk size: 65,535


-- this is blocking until the timeout has been reached
receiveBytestring :: MonadIO m => HasCallStack => ConnectionWithTimeout -> Int -> m BS.ByteString
receiveBytestring ConnectionWithTimeout{connection, timeout_milliseconds} size = liftIO $ timeoutThrow timeout_milliseconds ("receiving " <> showt size <> " bytes") $ connectionGetExact connection size


-- receiveBinary :: Typeable a => Binary a => Storable a => Bits a => MonadIO m => HasCallStack => ConnectionWithTimeout -> m a
-- receiveBinary ConnectionWithTimeout{connection, timeout_milliseconds} =
--   let dummy :: Typeable a => Bits a => a
--       dummy = zeroBits
--       -- size :: Bits d => Storable d => d -> Int
--       -- size d = sizeOf d
--       -- timeout_message = "receiving data of type " <> (showt $ typeOf dummy) <> " (" <> showt (sizeOf dummy) <> " bytes)"
--       timeout_message = "receiving data"
--   in fmap (decode . BSL.fromStrict) $ liftIO $ timeoutThrow timeout_milliseconds timeout_message $ connectionGetExact connection (sizeOf dummy)



receiveBinary :: Typeable a => Binary a => Storable a => Bits a => MonadIO m => HasCallStack => ConnectionWithTimeout -> Int -> m a
receiveBinary ConnectionWithTimeout{connection, timeout_milliseconds} size =
  let dummy :: Typeable a => Bits a => a
      dummy = zeroBits
      -- size :: Bits d => Storable d => d -> Int
      -- size d = sizeOf d
      -- timeout_message = "receiving data of type " <> (showt $ typeOf dummy) <> " (" <> showt (sizeOf dummy) <> " bytes)"
      timeout_message :: T.Text = "receiving data"
  in fmap (decode . BSL.fromStrict) $ liftIO $ timeoutThrow timeout_milliseconds timeout_message $ connectionGetExact connection size




send :: Binary a => TextShow a => MonadIO m => HasCallStack => ConnectionWithTimeout -> a -> m ()
send ConnectionWithTimeout{connection, timeout_milliseconds} bin_data = do
  let bytes = BSL.toStrict $ encode bin_data
  -- let timeout_message = "sending data of type " <> (show $ typeOf bin_data) <> " (" <> (BS.length bytes ) <> " bytes)"
  let timeout_message = "sending " <> (showt $ BS.length bytes) <> " bytes of data: " <> showt bin_data
  liftIO $ timeoutThrow timeout_milliseconds timeout_message $ connectionPut connection bytes


