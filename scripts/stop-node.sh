#!/usr/bin/env bash
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PORT="${MRC_NODE_ADDR##*:}"
F="$ROOT/run/node-$PORT.pid"
[ -e "$F" ] && kill "$(cat "$F")" 2>/dev/null
rm -f "$F"
exit 0
