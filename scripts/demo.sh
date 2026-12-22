#!/usr/bin/env bash
# Starts a master (6379), a replica (6380) and a test server (6381) for trying things out.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
BIN=$ROOT/bin/redis-go
DIR=${DEMO_DIR:-/tmp/redis-go-demo}
PASS=${REDIS_PASSWORD:-demo-pass}

build() { [ -x "$BIN" ] || (cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o "$BIN" ./cmd/server); }
alive() { [ -f "$DIR/$1.pid" ] && kill -0 "$(cat "$DIR/$1.pid")" 2>/dev/null; }
wait_port() { for _ in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/"$1") 2>/dev/null && return 0; sleep 0.1; done; echo "port $1 did not open" >&2; return 1; }
stop() { if alive "$1"; then kill "$(cat "$DIR/$1.pid")" 2>/dev/null || true; sleep 0.3; fi; rm -f "$DIR/$1.pid"; }

# Starts a program in the background and saves its process id.
launch() {
  local name=$1 log=$2; shift 2
  local runner='echo $$ >"$0"; exec "$@"'
  if command -v setsid >/dev/null; then
    setsid -f bash -c "$runner" "$DIR/$name.pid" "$@" >>"$log" 2>&1 </dev/null
  else
    nohup bash -c "$runner" "$DIR/$name.pid" "$@" >>"$log" 2>&1 </dev/null &
  fi
}
start_master() {
  mkdir -p "$DIR/master"
  launch master "$DIR/master.log" "$BIN" --port 6379 --dir "$DIR/master" --requirepass "$PASS" \
         --user viewer:viewer-pass:ro --metrics-addr 127.0.0.1:9121
  wait_port 6379
}
start_replica() {
  mkdir -p "$DIR/replica"
  launch replica "$DIR/replica.log" "$BIN" --port 6380 --dir "$DIR/replica" --requirepass "$PASS" \
         --replicaof "127.0.0.1 6379" --masterauth "$PASS"
  wait_port 6380
}

case "${1:-}" in
  up)           build; mkdir -p "$DIR"; alive master || start_master; alive replica || start_replica
                echo "master :6379  replica :6380  logs in $DIR";;
  start-master) build; mkdir -p "$DIR"; alive master || start_master; echo "master restarted";;
  kill9)        kill -9 "$(cat "$DIR/master.pid")"; rm -f "$DIR/master.pid"; echo "master killed with SIGKILL";;
  scratch)      build; mkdir -p "$DIR/scratch"; stop scratch
                launch scratch "$DIR/scratch.log" "$BIN" --port 6381 --dir "$DIR/scratch" --appendonly=false --maxmemory 60kb
                wait_port 6381; echo "scratch :6381 (no auth, maxmemory 60kb)";;
  status)       for n in master replica scratch; do alive $n && echo "$n: up (pid $(cat "$DIR/$n.pid"))" || echo "$n: down"; done;;
  logs)         tail -n 30 "$DIR"/master.log "$DIR"/replica.log;;
  down)         for n in scratch replica master; do stop $n; done; echo "stopped";;
  reset)        "$0" down; rm -rf "$DIR"; echo "state wiped";;
  *)            echo "usage: $0 up | down | reset | kill9 | start-master | scratch | status | logs"; exit 1;;
esac
