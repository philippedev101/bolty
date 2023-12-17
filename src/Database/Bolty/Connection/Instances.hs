{-# LANGUAGE GADTs #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE DeriveFunctor #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE ApplicativeDo #-}

module Database.Bolty.Connection.Instances where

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






instance PackStream Scheme where
  toPs = genericToPs
  fromPs = genericFromPs





instance PackStream Routing where
  toPs (NoRouting                       ) = PsDictionary H.empty
  toPs (Routing                         ) = PsDictionary $ H.singleton "routing" $ PsDictionary H.empty
  toPs (RoutingSpec address query_params) = PsDictionary $ H.singleton "routing" $ PsDictionary $ H.union (H.singleton "address" (toPs address)) (H.map toPs query_params)
  toBinary routing = toBinary $ toPs routing
  fromPs ps = withDictionary "Routing" f ps
    where f :: H.HashMap T.Text Ps -> Result Routing
          f map | map == H.empty  = pure NoRouting
                | H.size map == 1 = pure Routing
                | otherwise         =
                    case H.lookup "address" map of
                      Nothing      -> Error $ "\"address\" not found in routing part"
                      Just address -> do
                        address2 <- fromPs address
                        remainder <- traverse fromPs $ H.delete "address" map
                        -- let wtf :: HashMap T.Text Ps -> Result (HashMap T.Text T.Text)
                        --     wtf = fromPs
                        -- remainder :: H.HashMap T.Text T.Text <- wtf $ H.delete "address" map
                        pure $ RoutingSpec address2 remainder




instance PackStream UserAgent where
  toPs (UserAgent name version) = toPs $ name <> "/" <> version
  toBinary (UserAgent name version) = putTextUtf8 $ name <> "/" <> version 
  fromPs = withString "UserAgent" f
    where f text = do
            let (name : version : xs) = T.splitOn "/" text
            pure $ UserAgent name version
