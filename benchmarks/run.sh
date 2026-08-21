#!/bin/sh
set -eu

if ! command -v ab >/dev/null 2>&1; then
  echo "ApacheBench (ab) is required" >&2
  exit 1
fi

FAULTGATE_BENCH_ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
FAULTGATE_BENCH_TMP=$(mktemp -d)
FAULTGATE_PROXY_PID=
FAULTGATE_UPSTREAM_PIDS=

cleanup() {
  if [ -n "$FAULTGATE_PROXY_PID" ]; then kill "$FAULTGATE_PROXY_PID" 2>/dev/null || true; fi
  for faultgate_pid in $FAULTGATE_UPSTREAM_PIDS; do kill "$faultgate_pid" 2>/dev/null || true; done
  rm -rf "$FAULTGATE_BENCH_TMP"
}
trap cleanup EXIT INT TERM

cd "$FAULTGATE_BENCH_ROOT"
go build -o "$FAULTGATE_BENCH_TMP/faultgate" ./cmd/faultgate
go build -o "$FAULTGATE_BENCH_TMP/upstream" ./cmd/example-upstream

for faultgate_port in 19001 19002 19003; do
  "$FAULTGATE_BENCH_TMP/upstream" -listen "127.0.0.1:$faultgate_port" -name "backend-$faultgate_port" >"$FAULTGATE_BENCH_TMP/upstream-$faultgate_port.log" 2>&1 &
  FAULTGATE_UPSTREAM_PIDS="$FAULTGATE_UPSTREAM_PIDS $!"
done
"$FAULTGATE_BENCH_TMP/faultgate" run benchmarks/config.yaml >"$FAULTGATE_BENCH_TMP/faultgate.log" 2>&1 &
FAULTGATE_PROXY_PID=$!

faultgate_attempt=0
until curl -fsS http://127.0.0.1:18080/api/ready >/dev/null 2>&1; do
  faultgate_attempt=$((faultgate_attempt + 1))
  if [ "$faultgate_attempt" -ge 50 ]; then
    echo "benchmark environment did not become ready" >&2
    exit 1
  fi
  sleep 0.1
done

echo "Running 100,000 requests with 64 concurrent keep-alive connections"
ab -n 100000 -c 64 -k -l http://127.0.0.1:18080/api/orders
