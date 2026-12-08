#!/usr/bin/env bash
# Compares taukv-server with Redis using redis-benchmark. Both servers run on
# this machine; Redis and the redis-benchmark client run from the official
# Redis image (podman or docker) with host networking.
#
# Usage: scripts/bench-redis.sh [output.csv]
# Environment: N (requests, default 1000000), NP (requests when pipelining,
# default 4000000), RUNS (repetitions, default 3), DATA_DIR (where TauKV
# stores data; must be on a real disk, not tmpfs, default ~/.cache/taukv-bench).
set -euo pipefail

N=${N:-1000000}
NP=${NP:-4000000}
RUNS=${RUNS:-3}
CLIENTS=50
KEYSPACE=100000
VALUE_SIZE=100
IMAGE=docker.io/library/redis:7.4
TAUKV_PORT=16380
REDIS_PORT=16379
ENGINE=${ENGINE:-$(command -v podman || command -v docker)}
DATA_DIR=${DATA_DIR:-$HOME/.cache/taukv-bench}
OUT=${1:-bench-redis.csv}

mkdir -p "$DATA_DIR"
BIN=$(mktemp -d)
go build -o "$BIN/taukv-server" ./cmd/taukv-server

TAUKV_PID=""
cleanup() {
	[ -n "$TAUKV_PID" ] && kill "$TAUKV_PID" 2>/dev/null || true
	"$ENGINE" rm -f taukv-bench-redis >/dev/null 2>&1 || true
	rm -rf "$BIN"
}
trap cleanup EXIT

wait_port() {
	for _ in $(seq 100); do
		if "$ENGINE" run --rm --network host "$IMAGE" redis-cli -p "$1" PING >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.2
	done
	echo "server on port $1 did not start" >&2
	exit 1
}

start_taukv() { # $1 = sync mode
	rm -rf "$DATA_DIR/taukv"
	"$BIN/taukv-server" -addr "127.0.0.1:$TAUKV_PORT" -dir "$DATA_DIR/taukv" -sync "$1" 2>/dev/null &
	TAUKV_PID=$!
	wait_port "$TAUKV_PORT"
}

stop_taukv() {
	kill "$TAUKV_PID"
	wait "$TAUKV_PID" 2>/dev/null || true
	TAUKV_PID=""
}

# Redis writes its append-only file inside the container's storage, which
# for rootless podman lives under ~/.local/share/containers (a real disk).
start_redis() { # $1 = appendfsync policy
	"$ENGINE" run -d --rm --name taukv-bench-redis --network host "$IMAGE" \
		redis-server --port "$REDIS_PORT" --save "" --appendonly yes --appendfsync "$1" >/dev/null
	wait_port "$REDIS_PORT"
}

stop_redis() { "$ENGINE" rm -f taukv-bench-redis >/dev/null; }

bench() { # $1 = server label, $2 = durability label, $3 = port
	for pipeline in 1 16; do
		n=$N
		[ "$pipeline" -gt 1 ] && n=$NP
		for run in $(seq "$RUNS"); do
			"$ENGINE" run --rm --network host "$IMAGE" redis-benchmark \
				-p "$3" -t set,get -n "$n" -c "$CLIENTS" -r "$KEYSPACE" -d "$VALUE_SIZE" \
				-P "$pipeline" --threads 4 --csv 2>/dev/null |
				tail -n +2 | sed "s/^/\"$1\",\"$2\",$pipeline,$run,/" >>"$OUT"
		done
	done
}

echo '"server","durability","pipeline","run","test","rps","avg_ms","min_ms","p50_ms","p95_ms","p99_ms","max_ms"' >"$OUT"
for durability in batch always; do
	redis_policy=everysec
	[ "$durability" = always ] && redis_policy=always
	echo "== TauKV -sync=$durability"
	start_taukv "$durability"
	bench taukv "$durability" "$TAUKV_PORT"
	stop_taukv
	echo "== Redis appendfsync=$redis_policy"
	start_redis "$redis_policy"
	bench redis "$durability" "$REDIS_PORT"
	stop_redis
done
echo "results written to $OUT"
