#!/usr/bin/env bash
set -euo pipefail

docker compose up -d --wait

echo "=== Testing against Neo4j 5 (port 7687) ==="
NEO4J_PORT=7687 stack test bolty:bolty-integration

echo "=== Testing against Neo4j 4.4 (port 7688) ==="
NEO4J_PORT=7688 stack test bolty:bolty-integration

echo "All version tests passed."
