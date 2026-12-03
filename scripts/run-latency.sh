#!/usr/bin/env bash

set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
BIN="${CARGO_TARGET_DIR:-$ROOT/target}/release"

./scripts/stop-cluster.sh >/dev/null
./scripts/start-cluster.sh >/dev/null || exit 1
trap './scripts/stop-cluster.sh >/dev/null' EXIT
NEW=$(MRC_NODE_SEQ=1 ./scripts/start-node.sh | tail -1)

mkdir -p results
"$BIN/experiments" latency \
  --router 127.0.0.1:6379 --coordinator 127.0.0.1:7000 \
  --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003 \
  --new-node "$NEW" --keys "${KEYS:-50000}" \
  --out-dir "results/latency-${KEYS:-50000}" "$@"
