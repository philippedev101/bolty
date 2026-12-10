module Integration.Harness
  ( PersonResult(..)
  , neo4j5Config
  , neo4j2026Config
  , neo4j44Config
  , noAuthConfig
  , mkGetConfig
  , mkWithConn
  , withCleanLabel
  , withClosedPort
  , isAuthFailed
  ) where

import           Control.Exception          (SomeException, bracket, finally, fromException)
import           Control.Monad              (void)
import           Data.Default               (def)
import           Data.Int                   (Int64)
import           Data.Kind                  (Type)
import           Data.Maybe                 (fromMaybe)
import qualified Data.Text                  as T
import           Data.Word                  (Word16)
import qualified Network.Socket             as NS
import           System.Environment         (lookupEnv)
import           Text.Read                  (readMaybe)
import qualified Validation                 as Val

import           Database.Bolty
import           Database.Bolty.Connection  (queryIO)


-- | Example type used to test 'FromBolt' decoding.
type PersonResult :: Type
data PersonResult = PersonResult T.Text Int64
  deriving stock (Show, Eq)

instance FromBolt PersonResult where
  rowDecoder = PersonResult
    <$> field "name" Database.Bolty.text
    <*> field "age" int64


lookupPort :: String -> Word16 -> IO Word16
lookupPort var defPort = fromMaybe defPort . (>>= readMaybe) <$> lookupEnv var

-- | Neo4j 5.26 LTS config: reads NEO4J_HOST/NEO4J_PORT, defaults to 127.0.0.1:7687
neo4j5Config :: IO Config
neo4j5Config = do
  h <- maybe "127.0.0.1" T.pack <$> lookupEnv "NEO4J_HOST"
  p <- lookupPort "NEO4J_PORT" 7687
  pure def
    { host    = h
    , port    = p
    , scheme  = Basic "neo4j" "testpassword"
    , use_tls = False
    }

-- | Neo4j 2026 CalVer config: reads NEO4J_HOST/NEO4J_2026_PORT, defaults to 127.0.0.1:7690
neo4j2026Config :: IO Config
neo4j2026Config = do
  h <- maybe "127.0.0.1" T.pack <$> lookupEnv "NEO4J_HOST"
  p <- lookupPort "NEO4J_2026_PORT" 7690
  pure def
    { host    = h
    , port    = p
    , scheme  = Basic "neo4j" "testpassword"
    , use_tls = False
    }

-- | Neo4j 4.4 config: reads NEO4J_HOST/NEO4J_44_PORT, defaults to 127.0.0.1:7688
neo4j44Config :: IO Config
neo4j44Config = do
  h <- maybe "127.0.0.1" T.pack <$> lookupEnv "NEO4J_HOST"
  p <- lookupPort "NEO4J_44_PORT" 7688
  pure def
    { host    = h
    , port    = p
    , scheme  = Basic "neo4j" "testpassword"
    , use_tls = False
    }

-- | Config for the no-auth Neo4j instance (port 7689)
noAuthConfig :: IO Config
noAuthConfig = do
  h <- maybe "127.0.0.1" T.pack <$> lookupEnv "NEO4J_HOST"
  p <- lookupPort "NEO4J_NOAUTH_PORT" 7689
  pure def
    { host    = h
    , port    = p
    , scheme  = None
    , use_tls = False
    }

-- | Validate a config or fail.
mkGetConfig :: IO Config -> IO ValidatedConfig
mkGetConfig mkConfig = do
  cfg <- mkConfig
  case validateConfig cfg of
    Val.Failure errs -> fail $ "Config invalid: " <> show errs
    Val.Success vc   -> pure vc

-- | Connect, run action, close (bracketed so errors never leak sockets).
mkWithConn :: IO Config -> (Connection -> IO a) -> IO a
mkWithConn mkConfig f = do
  cfg <- mkGetConfig mkConfig
  bracket (connect cfg) close f

-- | Clear all nodes with the given label before and after an action (even on
-- exceptions) so mid-test assertion failures can never poison later runs.
withCleanLabel :: IO Config -> T.Text -> (T.Text -> IO a) -> IO a
withCleanLabel mkConfig lbl action = do
  let clear = mkWithConn mkConfig $ \p ->
        void $ queryIO p ("MATCH (n:" <> lbl <> ") DETACH DELETE n")
  clear
  action lbl `finally` clear

-- | Hold a bound, non-listening ephemeral localhost TCP socket open so
-- connections deterministically receive ECONNREFUSED.
withClosedPort :: (Word16 -> IO a) -> IO a
withClosedPort action = bracket open NS.close $ \sock -> do
  NS.bind sock (NS.SockAddrInet 0 (NS.tupleToHostAddress (127, 0, 0, 1)))
  port <- fromIntegral <$> NS.socketPort sock
  action port
  where
    open = NS.socket NS.AF_INET NS.Stream NS.defaultProtocol

-- | Check if an exception is 'AuthentificationFailed'.
isAuthFailed :: SomeException -> Bool
isAuthFailed e = case fromException e of
  Just AuthentificationFailed -> True
  _                           -> False
