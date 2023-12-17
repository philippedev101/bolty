{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE DeriveFunctor #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE ApplicativeDo #-}

module Database.Bolty.Connection.Config where

import           Database.Bolty.Value.Type hiding (unpack)

import           Control.DeepSeq                 (NFData(..), rwhnf)
import           Control.Exception               (Exception (..), SomeException, handle)
import           Control.Monad.Trans             (MonadTrans (..), MonadIO (..))
import           Control.Monad.Reader            (MonadReader (..), ReaderT)
import           Control.Monad.Except            (MonadError (..), ExceptT (..))

import           Data.Default                    (Default (..))
import           Data.Map.Strict                 (Map)
import           Data.Monoid                     ()
import           Data.Text                       (Text, unpack)
import           Data.Word                       (Word16, Word32)
import           GHC.Stack                       (HasCallStack, callStack, prettyCallStack)
import           Network.Connection              (Connection)
import qualified Data.Aeson as J
import qualified Data.Aeson.Key as J
import qualified Data.Text.Lazy.Encoding as TB
import qualified Validation as V
import qualified Data.Text as T
import Database.Bolty.Connection.Version
import TextShow
import qualified Data.HashMap.Lazy as H
import Data.PackStream.Ps
import Data.PackStream.Result
import Control.Monad
-- import Database.Bolty.Util
import GHC.Generics (Generic)
import Data.PackStream.Generic
import Database.Bolty.Connection.Type
import Database.Bolty.Util



validateConfig :: Config -> V.Validation [T.Text] ValidatedConfig
validateConfig Config{host, port, scheme, use_tls, versions, timeout, user_agent} = do
  -- when (T.null host) $ Left "Host can not be empty"
  h <- whenInvalid host (T.null host) "Host can not be empty"
  s <- validateScheme scheme
  validated_versions <- boltVersionsToSpec versions
  -- when (timeout <= 0) $ Left "Timeout must be at least 1 millisecond"
  -- t <- whenInvalid timeout (timeout <= 0) "Timeout must be at least 1 millisecond"
  ua <- validateUserAgent user_agent
  pure $ ValidatedConfig {host = h, port, scheme = s, use_tls, versions = validated_versions, timeout, user_agent = ua}

validateScheme :: Scheme -> V.Validation [T.Text] Scheme
validateScheme s@(Basic principal credentials) = do
  p <- whenInvalid principal (T.null principal) "Scheme basic principal (username) can not be empty"
  c <- whenInvalid credentials (T.null credentials) "Scheme basic credentials (password) can not be empty"
  pure s
validateScheme s@(Bearer credentials) = do
  c <- whenInvalid credentials (T.null credentials) "Scheme bearer credentials (password) can not be empty"
  pure s
validateScheme scheme = pure scheme

validateUserAgent :: UserAgent -> V.Validation [T.Text] UserAgent
validateUserAgent ua@UserAgent{name, version} = do
  -- when (null name) $ Left "User agent name can not be empty"
  p <- whenInvalid name (T.null name) "User agent name can not be empty"
  -- when (null version) $ Left "User agent version can not be empty"
  p <- whenInvalid version (T.null version) "User agent version can not be empty"
  pure ua