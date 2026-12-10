#!/usr/bin/env bash
set -euo pipefail

docker compose up -d --wait neo4j neo4j2026 neo4j44 neo4j-noauth

echo "=== Running integration tests against Neo4j 5.26 (7687), Neo4j 2026 (7690), Neo4j 4.4 (7688), and no-auth (7689) ==="
NEO4J_PORT=7687 NEO4J_2026_PORT=7690 NEO4J_44_PORT=7688 NEO4J_NOAUTH_PORT=7689 stack test bolty:bolty-integration --flag bolty:dev

echo "All version tests passed."
