{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RecordWildCards #-}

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
  , MonadPipe
  ) where

import           Control.Exception      (Exception, SomeException, throwIO, try)
import           Control.Monad          (when, unless)
import           Control.Monad.Trans    (MonadIO(..))
import           Control.Monad.Extra    (whenMaybe, whileJustM)
import           Control.Monad.Except
import           Data.Persist            (putBE, runPutLazy)
import qualified Data.Persist            as P
import           Data.IORef             (newIORef, readIORef, writeIORef)
import           GHC.Clock             (getMonotonicTimeNSec)
import           Data.Bits                      (shiftR, (.&.))
import           Data.Word
import           GHC.Stack              (HasCallStack)
import           Prelude
import qualified Data.ByteString        as BS
import qualified Data.ByteString.Lazy   as BSL
import qualified Data.HashMap.Lazy      as H
import qualified Data.Text              as T
import qualified Data.PackStream        as PS
import           Data.PackStream.Ps     (Ps(..))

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
  (server_version, agent, conn_id) <- exceptToThrow $ handshake c ValidatedConfig{..}
  stateRef <- liftIO $ newIORef Ready
  now <- liftIO getMonotonicTimeNSec
  actRef <- liftIO $ newIORef now
  pure $ Pipe { connection = c, version = server_version, server_state = stateRef
              , server_agent = agent, connection_id = conn_id, lastActivity = actRef }


close :: (MonadIO m, HasCallStack) => Pipe -> m ()
close Pipe{connection, version, server_state} = exceptToThrow $ do
  _ <- whenMaybe (isNewVersion version) $ sendRequest connection RGoodbye
  liftIO $ writeIORef server_state Disconnected
  C.close connection


reset :: (MonadIO m, HasCallStack) => Pipe -> m ()
reset Pipe{connection, server_state} = exceptToThrow $ do
  sendRequest connection RReset
  response <- receiveResponse connection
  case response of
    (RSuccess _) -> liftIO $ writeIORef server_state Ready
    _            -> throwError ResetFailed


-- | Check if a Pipe is alive by sending RESET and expecting SUCCESS.
-- Returns True if healthy, False otherwise. Catches all exceptions.
ping :: MonadIO m => Pipe -> m Bool
ping Pipe{connection, server_state} = liftIO $ do
  result <- try @SomeException $ runExceptT $ do
    sendRequest connection RReset
    response <- receiveResponse connection
    case response of
      (RSuccess _) -> liftIO $ writeIORef server_state Ready
      _            -> throwError ResetFailed
  pure $ case result of
    Right (Right _) -> True
    _               -> False


-- | Check that the connection is in one of the allowed states, or throw 'InvalidState'
requireState :: MonadPipe m => Pipe -> [ServerState] -> T.Text -> m ()
requireState Pipe{server_state} allowed action = do
  st <- liftIO $ readIORef server_state
  unless (st `elem` allowed) $
    throwError $ InvalidState st action


-- | Update the server state
setState :: MonadIO m => Pipe -> ServerState -> m ()
setState Pipe{server_state} st = liftIO $ writeIORef server_state st


-- | Get the current server state
getState :: MonadIO m => Pipe -> m ServerState
getState Pipe{server_state} = liftIO $ readIORef server_state


handshake :: MonadPipe m => ConnectionWithTimeout -> ValidatedConfig -> m (Word32, T.Text, T.Text)
handshake c ValidatedConfig{versions, user_agent, scheme, routing} = do
    -- https://neo4j.com/docs/bolt/current/bolt/handshake/#_bolt_identification
    C.send c (encodeStrict (0x6060B017 :: Word32))
    C.send c $ P.runPut $ mapM_ putBE versions
    server_version :: Word32 <- C.receiveBinary c 4
    when (not $ versionAccepted server_version versions) $ throwError $ UnsupportedServerVersion server_version
    sendRequest c $ RHello $ Hello{user_agent, scheme, routing}
    response <- receiveResponse c
    case response of
      RSuccess meta -> do
        let agent   = psToText $ H.lookupDefault (PsString "") "server" meta
        let conn_id = psToText $ H.lookupDefault (PsString "") "connection_id" meta
        pure (server_version, agent, conn_id)
      _ -> throwError AuthentificationFailed
  where
    psToText (PsString t) = t
    psToText _            = ""


-- | Check if a server version response matches any of the client's version specs.
-- The client sends compact version specs: word32 = [0, range, minor, major].
-- The server responds with: word32 = [0, 0, minor, major].
-- A server version matches a spec if the majors match and the server minor
-- falls in [spec_minor - range, spec_minor].
versionAccepted :: Word32 -> [Word32] -> Bool
versionAccepted serverVer = any matches
  where
    serverMajor = fromIntegral (serverVer .&. 0xFF) :: Word8
    serverMinor = fromIntegral ((serverVer `shiftR` 8) .&. 0xFF) :: Word8
    matches spec =
      let specMajor = fromIntegral (spec .&. 0xFF) :: Word8
          specMinor = fromIntegral ((spec `shiftR` 8) .&. 0xFF) :: Word8
          specRange = fromIntegral ((spec `shiftR` 16) .&. 0xFF) :: Word8
      in serverMajor == specMajor
         && serverMinor <= specMinor
         && serverMinor >= specMinor - specRange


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
  mapM_ (C.send c . BSL.toStrict . addChunkHeader) chunks
  C.send c (BS.pack [0, 0])
  where addChunkHeader :: BSL.ByteString -> BSL.ByteString
        addChunkHeader chunk = let size = fromIntegral (BSL.length chunk) :: Word16
                                in runPutLazy (putBE size) <> chunk


flush :: MonadPipe m => Pipe -> Request -> m ()
flush Pipe{connection} request = sendRequest connection request


fetch :: MonadPipe m => Pipe -> m Response
fetch Pipe{connection} = receiveResponse connection
