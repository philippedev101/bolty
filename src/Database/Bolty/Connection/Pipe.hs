{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE RecordWildCards #-}

module Database.Bolty.Connection.Pipe
  ( connect
  , close
  , reset
  , flush
  , fetch
  , sendRequest
  , receiveResponse
  , MonadPipe
  ) where

import           Control.Exception      (Exception, throwIO)
import           Control.Monad          (when)
import           Control.Monad.Trans    (MonadIO(..))
import           Control.Monad.Extra    (whenMaybe, whileJustM)
import           Control.Monad.Except
import           Data.Binary
import           Data.Binary.Put        (runPut)
import           Data.Word
import           GHC.Stack              (HasCallStack)
import           Prelude
import qualified Data.ByteString        as BS
import qualified Data.ByteString.Lazy   as BSL
import qualified Data.PackStream        as PS

import           Database.Bolty.Connection.Type
import qualified Database.Bolty.Connection.Connection as C
import           Database.Bolty.Message.Response
import           Database.Bolty.Message.Request
import           Database.Bolty.Value.Helpers
import           Database.Bolty.Util


type MonadPipe m = (HasCallStack, MonadIO m, MonadError Error m)


exceptToThrow :: (Exception e, MonadIO m) => ExceptT e m b -> m b
exceptToThrow f = runExceptT f >>= \case
  Right y -> pure y
  Left e  -> liftIO $ throwIO e


connect :: (MonadIO m, HasCallStack) => ValidatedConfig -> m Pipe
connect ValidatedConfig{..} = do
  c <- C.connect use_tls host port timeout
  server_version <- exceptToThrow $ handshake c ValidatedConfig{..}
  pure $ Pipe {connection = c, version = server_version, server_state = Ready}


close :: (MonadIO m, HasCallStack) => Pipe -> m ()
close Pipe{connection, version} = exceptToThrow $ do
  _ <- whenMaybe (isNewVersion version) $ sendRequest connection RGoodbye
  C.close connection


reset :: (MonadIO m, HasCallStack) => Pipe -> m ()
reset Pipe{connection} = exceptToThrow $ do
  sendRequest connection RReset
  response <- receiveResponse connection
  case response of
    (RSuccess _) -> pure ()
    _            -> throwError ResetFailed


handshake :: MonadPipe m => ConnectionWithTimeout -> ValidatedConfig -> m Word32
handshake c ValidatedConfig{versions, user_agent, scheme, routing} = do
    -- https://neo4j.com/docs/bolt/current/bolt/handshake/#_bolt_identification
    C.send c (encodeStrict (0x6060B017 :: Word32))
    C.send c $ BSL.toStrict $ runPut $ mapM_ Data.Binary.put versions
    server_version :: Word32 <- C.receiveBinary c 4
    when (server_version `notElem` versions) $ throwError $ UnsupportedServerVersion server_version
    sendRequest c $ RHello $ Hello{user_agent, scheme, routing}
    response <- receiveResponse c
    case response of
      (RSuccess _) -> pure server_version
      _            -> throwError AuthentificationFailed


receiveResponse :: MonadPipe m => ConnectionWithTimeout -> m Response
receiveResponse c = do
  bs :: BS.ByteString <- whileJustM $ do
          size :: Word16 <- C.receiveBinary c 2
          if size == 0 then
            pure Nothing
          else
            Just <$> C.receiveBytestring c (fromIntegral size)
  case PS.unpack' bs of
    Left e         -> throwError $ CannotReadResponse e
    Right response -> pure response


sendRequest :: MonadPipe m => ConnectionWithTimeout -> Request -> m ()
sendRequest c request = do
  let bs = PS.pack request
  let chunks = chunksOfBSL 65_535 bs
  _ <- traverse ((C.send c) . addChunkTerminator) chunks
  C.send c (BS.pack [0, 0])
  where addChunkTerminator :: BSL.ByteString -> BSL.ByteString
        addChunkTerminator chunk = let size = fromIntegral (BSL.length chunk) :: Word16
                                   in encode size <> chunk


flush :: MonadPipe m => Pipe -> Request -> m ()
flush Pipe{connection} request = sendRequest connection request


fetch :: MonadPipe m => Pipe -> m Response
fetch Pipe{connection} = receiveResponse connection
