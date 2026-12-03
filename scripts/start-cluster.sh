#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --release
BIN=target/release
[ -n "${CARGO_TARGET_DIR:-}" ] && BIN="$CARGO_TARGET_DIR/release"
mkdir -p run

start() { # name, args...
  local name=$1; shift
  "$@" > "run/$name.log" 2>&1 &
  echo $! > "run/$name.pid"
}
wait_port() {
  for _ in $(seq 1 100); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    sleep 0.1
  done
  echo "port $1 did not open" >&2; exit 1
}

for p in 7001 7002 7003; do
  start "node-$p" "$BIN/storage-node" --port "$p"
done
for p in 7001 7002 7003; do wait_port "$p"; done

start coordinator "$BIN/coordinator" --listen 127.0.0.1:7000 \
  --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003
wait_port 7000

start router-6379 "$BIN/router" --listen 127.0.0.1:6379 --coordinator 127.0.0.1:7000
start router-6380 "$BIN/router" --listen 127.0.0.1:6380 --coordinator 127.0.0.1:7000
wait_port 6379; wait_port 6380

echo "cluster is up: routers on 6379 and 6380, coordinator on 7000"
echo "try: $BIN/cluster-ctl status"
