{-# LANGUAGE ApplicativeDo #-}

-- | Internal module. Not part of the public API.
module Database.Bolty.Connection.Config
  ( validateConfig
  ) where

import qualified Data.Text                         as T
import qualified Validation                        as V

import           Database.Bolty.Connection.Type
import           Database.Bolty.Connection.Version (boltVersionsToSpec)
import           Database.Bolty.Util               (whenInvalid)


-- | Validate a 'Config', returning either validation errors or a 'ValidatedConfig'.
validateConfig :: Config -> V.Validation [T.Text] ValidatedConfig
validateConfig cfg@Config{host, port, scheme, versions, timeout, routing, user_agent} = do
  _ <- whenInvalid host (T.null (T.strip host)) "Host can not be empty"
  _ <- whenInvalid port (port == 0) "Port must be between 1 and 65535"
  _ <- validateScheme scheme
  validatedVersions <- boltVersionsToSpec versions
  _ <- whenInvalid timeout (timeout <= 0 || timeout > maxBound `div` 1_000) "Timeout must be positive and fit in Int microseconds"
  _ <- validateRouting routing
  _ <- validateUserAgent user_agent
  pure ValidatedConfig
    { vcConfig    = cfg
    , vcVersions  = validatedVersions
    , vcFetchSize = 1000
    }

validateRouting :: Routing -> V.Validation [T.Text] Routing
validateRouting r@(RoutingSpec addr _) =
  whenInvalid r (T.null (T.strip addr)) "RoutingSpec address can not be empty"
validateRouting r = pure r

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
  _ <- whenInvalid name (T.null (T.strip name)) "User agent name can not be empty"
  _ <- whenInvalid name (T.any (== '/') name) "User agent name must not contain '/'"
  _ <- whenInvalid version (T.null (T.strip version)) "User agent version can not be empty"
  pure ua
