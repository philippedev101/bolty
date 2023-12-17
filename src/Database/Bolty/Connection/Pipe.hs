{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE RecordWildCards #-}

module Database.Bolty.Connection.Pipe where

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
                                        initConnectionContext)
import           Prelude                hiding (null)
import           System.Timeout         (timeout)
import qualified Data.ByteString.Lazy as BSL
-- import Control.Exception (assert)
import Control.Monad.Extra (whileJustM, whenMaybe, whenJust)
import Control.Monad.Except
import Database.Bolty.Connection.Type
import Control.Exception
import qualified Database.Bolty.Connection.Connection as C
import Database.Bolty.Message.Response
import Data.Word
import Database.Bolty.Message.Request
import qualified Data.ByteString as BS
import Database.Bolty.Value.Helpers
import Data.Binary
import Database.Bolty.Util
import Data.Binary.Put
import Data.Binary.Get
import Data.Int
import qualified Data.PackStream as PS


type MonadPipe m = (HasCallStack, MonadIO m, MonadError Error m)


exceptToThrow :: Exception e => MonadIO m => (ExceptT e m b) -> m b
exceptToThrow f = runExceptT f >>= \case
  Right y -> pure y
  Left e  -> liftIO $ throwIO e


-- maybeToExceptT :: Exception e => Maybe a -> e -> ExcepT e m a
-- maybeToExceptT maybe exception = case maybe of
--   Nothing -> throwE exception
--   Just a  -> pure a


ignoreMaybe :: Exception e => Monad m => Maybe a -> ExceptT e m ()
ignoreMaybe = \case
  Nothing -> pure ()
  Just a  -> pure ()



connect :: MonadPipe m => HasCallStack => ValidatedConfig -> m Pipe
connect config@ValidatedConfig{..} = do
  c <- C.connect use_tls host port timeout
  server_version <- exceptToThrow $ handshake c config
  pure $ Pipe {connection = c, version = server_version}


close :: MonadPipe m => HasCallStack => Pipe -> m ()
close pipe@Pipe{connection, version} = exceptToThrow $ do
  goodbye <- whenMaybe (isNewVersion version) $ sendRequest connection RGoodbye
  C.close connection
  ignoreMaybe goodbye



reset :: MonadPipe m => HasCallStack => Pipe -> m ()
reset Pipe{connection} = exceptToThrow $ do
  sendRequest connection RReset
  response <- receiveResponse connection
  case response of
    (RSuccess _) -> pure ()
    _            -> throwError ResetFailed


handshake :: MonadPipe m => HasCallStack => ConnectionWithTimeout -> ValidatedConfig -> m Word32
handshake c config@ValidatedConfig{versions} = do 
    -- https://neo4j.com/docs/bolt/current/bolt/handshake/#_bolt_identification 
    C.send c (encodeStrict (0x6060B017 :: Int64))
    C.send c $ runPut $ Data.Binary.putList versions
    server_version :: Word32 <- C.receiveBinary c 2
    when (server_version `notElem` versions) $ throwError $ UnsupportedServerVersion server_version
    sendRequest c $ configToHello config
    response <- receiveResponse c
    case response of
      (RSuccess _) -> pure server_version
      _            -> throwError AuthentificationFailed
  where configToHello :: ValidatedConfig -> Request
        configToHello ValidatedConfig{user_agent, scheme, routing} = RHello $ Hello{user_agent, scheme, routing}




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
  traverse ((C.send c) . addChunkTerminator) chunks
  C.send c (BS.pack [0, 0])
  where addChunkTerminator :: BSL.ByteString -> BSL.ByteString
        addChunkTerminator chunk = let size = fromIntegral (BSL.length chunk) :: Word16
                                   in encode size <> chunk


flush :: MonadPipe m => HasCallStack => Pipe -> Request -> m ()
flush Pipe{connection} request = sendRequest connection request





fetch :: MonadPipe m => HasCallStack => Pipe -> m Response
fetch Pipe{connection} = receiveResponse connection


-- processError :: MonadIO m => HasCallStack => Pipe -> m ()
-- processError pipe@Pipe{..} = if isNewVersion pipe_version
--                                then reset pipe
--                                else makeIO ackFailure pipe



{-
https://hackage.haskell.org/package/log-base-0.12.0.0

can i make two versions of a function where one version has some additional typeclasses i can use ?


https://downloads.haskell.org/ghc/9.6.1-alpha3/docs/users_guide/exts/default_signatures.html

class Wrapper m a where
  run :: m a

instance MonadIO m => Wrapper m a where
  run = functionA

instance Constraint m => MonadIO m => Wrapper m a where
  run = functionB
???
-}


