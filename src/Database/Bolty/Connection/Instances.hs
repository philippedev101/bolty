{-# OPTIONS_GHC -Wno-orphans #-}

-- | Internal module. Not part of the public API.
module Database.Bolty.Connection.Instances
  ( -- instances only
  ) where

import qualified Data.HashMap.Lazy               as H
import qualified Data.Text                       as T

import           Data.PackStream.Generic        (genericToPs, genericFromPs)
import           Data.PackStream.Ps
import           Data.PackStream.Put            (putString)
import           Data.PackStream.Result
import           Database.Bolty.Connection.Type


instance PackStream Scheme where
  toPs = genericToPs
  fromPs = genericFromPs


instance PackStream Routing where
  toPs NoRouting                          = PsDictionary H.empty
  toPs Routing                            = PsDictionary $ H.singleton "routing" $ PsDictionary H.empty
  toPs (RoutingSpec address query_params) = PsDictionary $ H.singleton "routing" $ PsDictionary $ H.union (H.singleton "address" (toPs address)) (H.map toPs query_params)
  toBinary routing = toBinary $ toPs routing
  fromPs = withDictionary "Routing" f
    where f :: H.HashMap T.Text Ps -> Result Routing
          f m = case H.lookup "routing" m of
            Nothing
              | H.null m  -> pure NoRouting
              | otherwise -> Error "unexpected keys in Routing dictionary (missing \"routing\")"
            Just (PsDictionary r)
              | H.null r  -> pure Routing
              | otherwise ->
                  case H.lookup "address" r of
                    Nothing      -> Error "\"address\" not found in routing part"
                    Just address -> do
                      address2 <- fromPs address
                      remainder <- traverse fromPs $ H.delete "address" r
                      pure $ RoutingSpec address2 remainder
            Just _ -> Error "\"routing\" field should be a dictionary"


instance PackStream UserAgent where
  toPs (UserAgent name version) = toPs $ name <> "/" <> version
  toBinary (UserAgent name version) = putString $ name <> "/" <> version
  fromPs = withString "UserAgent" f
    where f text = case T.breakOn "/" text of
            (name, rest)
              | Just version <- T.stripPrefix "/" rest, not (T.null name), not (T.null version) ->
                  pure $ UserAgent name version
            _ -> Error $ "Expected UserAgent in format \"name/version\", got: " <> text
