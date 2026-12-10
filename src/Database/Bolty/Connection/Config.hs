{-# LANGUAGE ApplicativeDo #-}

-- | Internal module. Not part of the public API.
module Database.Bolty.Connection.Config
  ( validateConfig
  ) where

import qualified Data.Text as T
import qualified Validation as V

import           Database.Bolty.Connection.Type
import           Database.Bolty.Connection.Version (boltVersionsToSpec)
import           Database.Bolty.Util               (whenInvalid)


-- | Validate a 'Config', returning either validation errors or a 'ValidatedConfig'.
validateConfig :: Config -> V.Validation [T.Text] ValidatedConfig
validateConfig cfg@Config{host, scheme, versions, timeout, user_agent} = do
  _ <- whenInvalid host (T.null host) "Host can not be empty"
  _ <- validateScheme scheme
  validatedVersions <- boltVersionsToSpec versions
  _ <- whenInvalid timeout (timeout <= 0 || timeout > maxBound `div` 1_000) "Timeout must be positive and fit in Int microseconds"
  _ <- validateUserAgent user_agent
  pure ValidatedConfig
    { vcConfig    = cfg
    , vcVersions  = validatedVersions
    , vcFetchSize = 1000
    }

validateScheme :: Scheme -> V.Validation [T.Text] Scheme
validateScheme s@(Basic principal credentials) = do
  _ <- whenInvalid principal (T.null principal) "Scheme basic principal (username) can not be empty"
  _ <- whenInvalid credentials (T.null credentials) "Scheme basic credentials (password) can not be empty"
  pure s
validateScheme s@(Bearer credentials) = do
  _ <- whenInvalid credentials (T.null credentials) "Scheme bearer credentials (password) can not be empty"
  pure s
validateScheme s@(Kerberos credentials) = do
  _ <- whenInvalid credentials (T.null credentials) "Scheme kerberos credentials (ticket) can not be empty"
  pure s
validateScheme s = pure s

validateUserAgent :: UserAgent -> V.Validation [T.Text] UserAgent
validateUserAgent ua@UserAgent{name, version} = do
  _ <- whenInvalid name (T.null name) "User agent name can not be empty"
  _ <- whenInvalid version (T.null version) "User agent version can not be empty"
  pure ua
