{-# LANGUAGE FlexibleInstances #-}
{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}

module Database.Bolty.Record where

import           Database.Bolty.Value.Type
-- import           Database.Bolty.Value.Instances      ()
import           Database.Bolty.Connection.Type

import           Control.Monad.Except               (MonadError (..), withExceptT)
import           Data.Map.Strict                    (Map)
import qualified Data.Map.Strict               as M (lookup)
import           Data.Text                          (Text)
import Data.Vector as V

import Prelude




type Record = V.Vector Bolt