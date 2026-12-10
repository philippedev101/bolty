-- | Query logging types for observability.
module Database.Bolty.Logging
  ( QueryLog(..)
  , QueryErrorLog(..)
  ) where

import           Control.Exception       (SomeException)
import           Data.Int                (Int64)
import           Data.Kind               (Type)
import qualified Data.HashMap.Lazy       as H
import qualified Data.Text               as T
import           Data.PackStream.Ps      (Ps)


-- | Information about a completed query, passed to the 'Database.Bolty.queryLogger' callback.
type QueryLog :: Type
data QueryLog = QueryLog
  { qlCypher      :: !T.Text
  -- ^ The Cypher query text.
  , qlParameters  :: !(H.HashMap T.Text Ps)
  -- ^ The query parameters (empty map if none).
  , qlRowCount    :: !Int
  -- ^ Number of result records returned.
  -- Server-reported timing
  , qlServerFirst :: !Int64
  -- ^ @t_first@: milliseconds until the first record was available on the server.
  , qlServerLast  :: !Int64
  -- ^ @t_last@: milliseconds until the last record was consumed on the server.
  -- Client-measured timing
  , qlClientTime  :: !Double
  -- ^ Wall-clock milliseconds for the full round-trip (RUN send to PULL complete),
  -- measured with 'GHC.Clock.getMonotonicTimeNSec'. Includes network latency,
  -- serialization, and deserialization overhead.
  }
  deriving stock (Show)


-- | Information about a failed query, passed to the
-- 'Database.Bolty.queryErrorLogger' callback before the exception
-- propagates to the caller.
--
-- Mirrors 'QueryLog' for the exception path so metrics and tracing
-- layers can record error counts, error latency, and error spans
-- without wrapping every query call site.
type QueryErrorLog :: Type
data QueryErrorLog = QueryErrorLog
  { qelCypher     :: !T.Text
  -- ^ The Cypher query text that was being executed.
  , qelParameters :: !(H.HashMap T.Text Ps)
  -- ^ The query parameters (empty map if none).
  , qelClientTime :: !Double
  -- ^ Wall-clock milliseconds spent before the failure was observed,
  -- measured with 'GHC.Clock.getMonotonicTimeNSec'. Includes time spent
  -- on the wire and in any pipelined PULL drain after a RUN failure.
  , qelError      :: !SomeException
  -- ^ The exception that aborted the query. Typically a
  -- t'Database.Bolty.Connection.Type.Error', but any 'SomeException'
  -- raised on the query path is forwarded here.
  }
  deriving stock (Show)
