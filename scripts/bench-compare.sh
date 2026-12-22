#!/usr/bin/env bash
# Runs redis-benchmark against this server, and against real Redis if it is installed.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd); BIN=$ROOT/bin/redis-go; D=$(mktemp -d)
[ -x "$BIN" ] || (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "$BIN" ./cmd/server)
"$BIN" --port 6390 --dir "$D" --appendfsync everysec >/dev/null 2>&1 & A=$!
PIDS=$A
if command -v redis-server >/dev/null; then
  mkdir -p "$D/r"; redis-server --port 6391 --dir "$D/r" --appendonly yes --appendfsync everysec --save "" >/dev/null 2>&1 & PIDS="$PIDS $!"
fi
trap 'kill $PIDS 2>/dev/null; rm -rf "$D"' EXIT; sleep 1
b() { local port=$1; shift; redis-benchmark -p "$port" -q "$@" 2>&1 | tr '\r' '\n' | grep "requests per second" | sed -E 's/^([A-Z]+): ([0-9.]+) requests per second.*/\1=\2/' | tr '\n' ' '; echo; }
echo "== 50 clients, no pipelining"; echo -n "redis-go : "; b 6390 -t set,get,incr,lpush,lpop -n 100000 -c 50
command -v redis-server >/dev/null && { echo -n "redis    : "; b 6391 -t set,get,incr,lpush,lpop -n 100000 -c 50; }
echo "== pipeline depth 16"; echo -n "redis-go : "; b 6390 -t set,get -n 300000 -c 50 -P 16
command -v redis-server >/dev/null && { echo -n "redis    : "; b 6391 -t set,get -n 300000 -c 50 -P 16; }
