-- | Internal wire, connection, streaming, and protocol primitives.
--
-- __Stability warning:__ This module is exposed strictly for companion
-- packages (such as @bolty-streamly@ and @bolty-otel@) and @bolty@'s own test
-- suites. It is /not/ part of the stable public API and may change without a
-- major version bump. Application code should import "Database.Bolty" (or
-- "Database.Bolty.Mtl") instead.
module Database.Bolty.Internal
  ( -- * Connection & wire state
    Connection(..)
  , ValidatedConfig(..)
  , ServerState(..)
  , encodeSchemeFields
  , decodeSchemeFields
  , routingContextMap
  , getState
  , setState
  , requireStateIO
  , touchConnection
  , connectionLastActivity
  , connectionCreatedAt
    -- * Low-level IO queries & streaming primitives
  , queryIO
  , queryPIO
  , queryIO'
  , queryPIO'
  , queryPWithFieldsIO
  , queryPMetaIO
  , requestRunStreamWithModeIO
  , requestRunStreamWithModeDbIO
  , requestPullBatchIO
  , requestDiscardIO
  , fireStreamLogger
  , fireErrorLogger
  , fireErrorLoggerTo
  , withErrorLogger
    -- * Low-level transaction & wire helpers
  , beginTx
  , commitTx
  , rollbackTx
  , tryRollback
  , safeReset
  , trySync
  , flushIO
  , fetchIO
  , sendRequestIO
  , sendRequestsIO
  , receiveResponseIO
  , roundTripIO
  , roundTripSuccessIO
  , chunkMessage
  , versionAccepted
    -- * Protocol version & signature helpers
  , boltVersionsToSpec
  , isNewVersion
  , versionMajor
  , versionMinor
  , supportsLogonLogoff
  , supportsTelemetry
  , sigNode, sigRel, sigURel, sigPath
  , sigDate, sigTime, sigLocalTime, sigDateTime, sigDateTimeZoneId, sigLocalDateTime, sigDuration
  , sigPoint2D, sigPoint3D
    -- * Wire request messages
  , Request(..)
  , Hello(..)
  , Logon(..)
  , RunExplicitTransaction(..)
  , RunAutoCommitTransaction(..)
  , mkRunAutoCommit
  , mkRunAutoCommitWithMode
  , mkRunAutoCommitWithModeDb
  , Discard(..)
  , Begin(..)
  , txConfigToBegin
  , Pull(..)
  , defaultPull
  , Route(..)
  , RouteExtra(..)
  , RunExtra(..)
  , defaultRunExtra
    -- * Wire response messages
  , Response(..)
  , Failure(..)
  , SuccessRun(..)
  , successFields
  , successTFirst
  , successQid
  , SuccessRunAutoCommitTransaction(..)
  , SuccessRunExplicitTransaction(..)
  , makeResponseRunAutoCommitTransaction
  , SuccessPull(..)
  , makeSuccessPull
  , parseRoutingTable
  , extractBookmark
    -- * Pool, routing & session internals
  , PreBeginUnavailable(..)
  , withConnectionBeginTx
  , withRoutingConnectionBeginTx
  , retryTxLoop
  , isConnectionError
  , SessionPool(..)
  , sPool
  , sBookmarks
  , sConfig
  , sRetry
  , sTelemetrySent
  ) where

import           Database.Bolty.Connection         (fireErrorLogger, fireStreamLogger, queryIO,
                                                    queryIO', queryPIO, queryPIO', queryPMetaIO,
                                                    queryPWithFieldsIO, requestDiscardIO,
                                                    requestPullBatchIO,
                                                    requestRunStreamWithModeDbIO,
                                                    requestRunStreamWithModeIO)
import           Database.Bolty.Connection.Pipe    (beginTx, chunkMessage, commitTx,
                                                    connectionCreatedAt, connectionLastActivity,
                                                    fetchIO, fireErrorLoggerTo, flushIO, getState,
                                                    receiveResponseIO, requireStateIO, rollbackTx,
                                                    roundTripIO, roundTripSuccessIO, safeReset,
                                                    sendRequestIO, sendRequestsIO, setState,
                                                    touchConnection,
                                                    tryRollback, trySync, versionAccepted,
                                                    withErrorLogger)
import           Database.Bolty.Connection.Type    (Connection(..), ServerState(..),
                                                    ValidatedConfig(..), decodeSchemeFields,
                                                    encodeSchemeFields, routingContextMap)
import           Database.Bolty.Connection.Version (boltVersionsToSpec)
import           Database.Bolty.Internal.Wire      (Begin(..), Discard(..), Failure(..), Hello(..),
                                                    Logon(..), Pull(..), Request(..), Response(..),
                                                    Route(..), RouteExtra(..),
                                                    RunAutoCommitTransaction(..),
                                                    RunExplicitTransaction(..), RunExtra(..),
                                                    SuccessPull(..), SuccessRun(..),
                                                    SuccessRunAutoCommitTransaction(..),
                                                    SuccessRunExplicitTransaction(..), defaultPull,
                                                    defaultRunExtra, extractBookmark,
                                                    makeResponseRunAutoCommitTransaction,
                                                    makeSuccessPull, mkRunAutoCommit,
                                                    mkRunAutoCommitWithMode,
                                                    mkRunAutoCommitWithModeDb, parseRoutingTable,
                                                    successFields, successQid, successTFirst,
                                                    txConfigToBegin)
import           Database.Bolty.Pool               (PreBeginUnavailable(..), isConnectionError,
                                                    retryTxLoop, withConnectionBeginTx)
import           Database.Bolty.Routing            (withRoutingConnectionBeginTx)
import           Database.Bolty.Session            (SessionPool(..), sBookmarks, sConfig, sPool,
                                                    sRetry, sTelemetrySent)
import           Database.Bolty.Value.Helpers      (isNewVersion, sigDate, sigDateTime,
                                                    sigDateTimeZoneId, sigDuration,
                                                    sigLocalDateTime, sigLocalTime, sigNode,
                                                    sigPath, sigPoint2D, sigPoint3D, sigRel,
                                                    sigTime, sigURel, supportsLogonLogoff,
                                                    supportsTelemetry, versionMajor, versionMinor)
