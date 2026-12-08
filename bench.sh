#!/usr/bin/env bash
# Linux/macOS convenience script: benchmark minikv with ./bench, and real Redis
# (same tool, same settings) if redis-server is installed.
# On Windows run:  minikv.exe 6379 none   then in another window:  bench.exe 6379
set -u
N=${1:-200000}
[ -x ./bench ] || { echo "run 'make' first"; exit 1; }
run() { # label port
  echo "== $1"
  for P in 1 16; do ./bench "$2" "$N" 50 "$P" 64 | sed "s/^/   /"; done
}
rm -f /tmp/bench.aof
./minikv 7101 none 2>/dev/null & P1=$!
./minikv 7102 /tmp/bench.aof 2>/dev/null & P2=$!
if command -v redis-server >/dev/null; then
  redis-server --port 7103 --save "" --appendonly no >/dev/null 2>&1 & P3=$!
fi
sleep 1
run "minikv (no AOF)" 7101
run "minikv (AOF everysec)" 7102
[ -n "${P3:-}" ] && run "redis-server (reference)" 7103
kill -INT $P1 $P2 ${P3:-} 2>/dev/null
wait 2>/dev/null
