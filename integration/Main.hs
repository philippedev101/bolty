module Main (main) where

import Test.Sandwich

import Integration.CoreSpec                 (coreTestSuite, packstreamWireTestSuite,
                                             temporalTestSuite, validationTestSuite)
import Integration.DecodePoolSpec           (decodeTestSuite, poolConfigTestSuite)
import Integration.Harness                  (neo4j2026Config, neo4j44Config, neo4j5Config)
import Integration.ObservabilityTxSpec      (loggingTestSuite, notificationTestSuite,
                                             statsTestSuite, txOutcomeTestSuite)
import Integration.ProtocolV5Spec           (authSchemeTests, logonLogoffTestSuite,
                                             serverHintTestSuite, telemetryTestSuite)
import Integration.RoutingSessionSpec       (failoverTests, routingEdgeCaseTests,
                                             routingSessionTests, routingTestSuite,
                                             sessionTestSuite)

main :: IO ()
main = runSandwichWithCommandLineArgs defaultOptions $ do
  -- Parameterized multi-version suites across Neo4j 5.26 LTS, Neo4j 2026 CalVer, and Neo4j 4.4
  coreTestSuite           "Neo4j 5.26" neo4j5Config
  coreTestSuite           "Neo4j 2026" neo4j2026Config
  coreTestSuite           "Neo4j 4.4"  neo4j44Config
  packstreamWireTestSuite "Neo4j 5.26" neo4j5Config
  packstreamWireTestSuite "Neo4j 2026" neo4j2026Config
  packstreamWireTestSuite "Neo4j 4.4"  neo4j44Config
  validationTestSuite     "Neo4j 5.26" neo4j5Config
  validationTestSuite     "Neo4j 2026" neo4j2026Config
  validationTestSuite     "Neo4j 4.4"  neo4j44Config
  routingTestSuite        "Neo4j 5.26" neo4j5Config
  routingTestSuite        "Neo4j 2026" neo4j2026Config
  routingTestSuite        "Neo4j 4.4"  neo4j44Config
  sessionTestSuite        "Neo4j 5.26" neo4j5Config
  sessionTestSuite        "Neo4j 2026" neo4j2026Config
  sessionTestSuite        "Neo4j 4.4"  neo4j44Config
  temporalTestSuite       "Neo4j 5.26" neo4j5Config
  temporalTestSuite       "Neo4j 2026" neo4j2026Config
  temporalTestSuite       "Neo4j 4.4"  neo4j44Config

  -- Neo4j 5.26 + no-auth feature suites
  routingSessionTests
  failoverTests
  authSchemeTests
  routingEdgeCaseTests
  logonLogoffTestSuite
  telemetryTestSuite
  loggingTestSuite
  notificationTestSuite
  statsTestSuite
  txOutcomeTestSuite
  serverHintTestSuite
  decodeTestSuite
  poolConfigTestSuite
