#!/usr/bin/env bash

set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
BIN="${CARGO_TARGET_DIR:-$ROOT/target}/release"
N="${N:-200000}"
C="${C:-50}"
KEYSPACE="${KEYSPACE:-100000}"

command -v redis-benchmark >/dev/null || { echo "redis-benchmark not found (install redis-tools)"; exit 1; }

./scripts/stop.sh >/dev/null
./scripts/start.sh >/dev/null || exit 1
mkdir -p run

"$BIN/storage-node" --port 7200 > run/node-7200.log 2>&1 &
echo $! > run/node-7200.pid
trap './scripts/stop.sh >/dev/null' EXIT
sleep 0.5

bench() { # label, port
  echo "== $1 (port $2)"
  redis-benchmark -p "$2" -t set,get -n "$N" -c "$C" -r "$KEYSPACE" -d 100 -q 2>&1 \
    | tr '\r' '\n' | grep -E "requests per second" | tail -2
}

echo "requests: $N, connections: $C, keyspace: $KEYSPACE, value size: 100 bytes"
bench "direct to one storage node" 7200
bench "through a router, 3 storage nodes" 6379
