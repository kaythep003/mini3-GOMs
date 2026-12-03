#!/usr/bin/env bash
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
BIN="${CARGO_TARGET_DIR:-$ROOT/target}/release"

./scripts/stop-cluster.sh >/dev/null
./scripts/start-cluster.sh >/dev/null || exit 1
trap './scripts/stop-cluster.sh >/dev/null' EXIT

"$BIN/mrc-check" run \
  --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003 \
  --start-node "$ROOT/scripts/start-node.sh" \
  --stop-node "$ROOT/scripts/stop-node.sh" \
  --ctl "$BIN/cluster-ctl --coordinator 127.0.0.1:7000" \
  --router-pid @run/router-6379.pid --router-pid @run/router-6380.pid \
  --history run/history.jsonl \
  "$@"
