#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${CARGO_TARGET_DIR:-$ROOT/target}/release"
PORT=$((7100 + ${MRC_NODE_SEQ:-1}))
mkdir -p "$ROOT/run"
nohup "$BIN/storage-node" --port "$PORT" > "$ROOT/run/node-$PORT.log" 2>&1 &
echo $! > "$ROOT/run/node-$PORT.pid"
for _ in $(seq 1 100); do
  (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null && { echo "127.0.0.1:$PORT"; exit 0; }
  sleep 0.1
done
echo "storage node did not start on port $PORT" >&2
exit 1
