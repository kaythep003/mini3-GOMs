#!/usr/bin/env bash

set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
BIN="${CARGO_TARGET_DIR:-$ROOT/target}/release"
cargo build --release || exit 1
mkdir -p results
{
  "$BIN/experiments" balance  --out-dir results
  "$BIN/experiments" movement --out-dir results
  KEYS=50000  ./scripts/run-latency.sh
  KEYS=300000 ./scripts/run-latency.sh
  ./scripts/bench-router.sh
} 2>&1 | tee results/experiments.txt
python3 scripts/plot.py
