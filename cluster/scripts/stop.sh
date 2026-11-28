#!/usr/bin/env bash
cd "$(dirname "$0")/.."
for f in run/*.pid; do
  [ -e "$f" ] || continue
  kill "$(cat "$f")" 2>/dev/null || true
  rm -f "$f"
done
echo "cluster stopped"
