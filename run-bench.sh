#!/usr/bin/env bash
set -euo pipefail

# Usage: ./run-bench.sh [SEED]
# Builds and runs the PackStream benchmark suite with reproducible settings.
# Results are saved to bench-results/<timestamp>/

SEED="${1:-$(date +%s)}"
TIMESTAMP="$(date +%Y-%m-%d_%H-%M-%S)"
RESULTS_DIR="bench-results/${TIMESTAMP}"

echo "=== PackStream Benchmark Runner ==="
echo "Seed:       $SEED"
echo "Results in: $RESULTS_DIR"
echo ""

# Build (without running)
echo "Building benchmark..."
stack build bolty:bolty-bench --bench --no-run-benchmarks
echo "Build complete."
echo ""

# Create results directory
mkdir -p "$RESULTS_DIR"

# Run benchmark
echo "Running benchmarks (this will take a while)..."
stack bench bolty:bolty-bench \
  --ba "--seed ${SEED} --csv ${RESULTS_DIR}/results.csv --json ${RESULTS_DIR}/results.json --time-limit 10 +RTS -N1 -RTS" \
  2>&1 | tee "${RESULTS_DIR}/run.log"

# Save metadata
cat > "${RESULTS_DIR}/metadata.txt" <<EOF
Benchmark run: $TIMESTAMP
Seed: $SEED
Command: stack bench bolty:bolty-bench --ba '--seed $SEED --csv ... --json ... --time-limit 10 +RTS -N1 -RTS'
EOF

echo ""
echo "=== Done ==="
echo "Results saved to: $RESULTS_DIR/"
echo "  results.csv  - CSV data for analysis"
echo "  results.json - Detailed criterion statistics"
echo "  run.log      - Full benchmark output"
echo "  metadata.txt - Run parameters"
