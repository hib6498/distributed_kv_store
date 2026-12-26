#!/usr/bin/env bash
# Benchmarks writes against one server. Every run gets a fresh server and an empty data directory.
# Snapshots are disabled by default so they do not stall writes mid-run.
#
# Build first:  ./gradlew :server:installDist :bench:installDist
# Run:          bash scripts/bench.sh
#
# Settings (environment variables): CONNECTIONS, RUNS, WARMUP, DURATION, VALUE_SIZE, PORT,
# METRICS (on|off), APPENDFSYNC (always|everysec|no), DATA_DIR,
# SNAPSHOT_MS (snapshot interval; 0, the default, disables snapshots). Keep DATA_DIR on a real disk: on a RAM-backed filesystem fsync costs
# almost nothing and the results are meaningless.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SERVER="$ROOT/server/build/install/server/bin/server"
BENCH="$ROOT/bench/build/install/bench/bin/bench"
CONNECTIONS="${CONNECTIONS:-1 16 64 256}"
RUNS="${RUNS:-3}"
WARMUP="${WARMUP:-10}"
DURATION="${DURATION:-30}"
VALUE_SIZE="${VALUE_SIZE:-100}"
PORT="${PORT:-9100}"
METRICS="${METRICS:-on}"
APPENDFSYNC="${APPENDFSYNC:-always}"
SNAPSHOT_MS="${SNAPSHOT_MS:-0}"
DATA_DIR="${DATA_DIR:-$ROOT/bench-data}"
OUT="$ROOT/bench-results/$(date +%Y%m%d-%H%M%S)-$APPENDFSYNC"

[[ -x "$SERVER" && -x "$BENCH" ]] || {
    echo "Build first: ./gradlew :server:installDist :bench:installDist" >&2
    exit 1
}

server_pid=""
stop_server() {
    if [[ -n "$server_pid" ]]; then
        kill -TERM "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
        server_pid=""
    fi
}
trap stop_server EXIT

mkdir -p "$OUT" "$DATA_DIR"
{
    uname -a
    java -version 2>&1
    df -PT "$DATA_DIR" 2>/dev/null || df -P "$DATA_DIR"
    echo "warmup=$WARMUP duration=$DURATION value_size=$VALUE_SIZE metrics=$METRICS appendfsync=$APPENDFSYNC snapshot_ms=$SNAPSHOT_MS"
} > "$OUT/environment.txt"

for connections in $CONNECTIONS; do
    for run in $(seq 1 "$RUNS"); do
        log="$OUT/server-c$connections-run$run.log"
        rm -rf "${DATA_DIR:?}/node"
        "$SERVER" "$DATA_DIR/node" "$PORT" "$SNAPSHOT_MS" --appendfsync "$APPENDFSYNC" \
            --metrics "$METRICS" --metrics-warmup-seconds "$WARMUP" > "$log" 2>&1 &
        server_pid=$!
        for _ in $(seq 1 75); do
            grep -q "Listening on port" "$log" && break
            kill -0 "$server_pid" 2>/dev/null || { cat "$log" >&2; exit 1; }
            sleep 0.2
        done
        grep -q "Listening on port" "$log" || { echo "Server did not start; see $log" >&2; exit 1; }

        result="$("$BENCH" --port "$PORT" --connections "$connections" \
            --warmup "$WARMUP" --duration "$DURATION" --value-size "$VALUE_SIZE" | grep '^RESULT')"
        echo "run=$run ${result#RESULT }" | tee -a "$OUT/summary.txt"
        stop_server
    done
done

rm -rf "${DATA_DIR:?}/node"
echo "Results and per-stage tables: $OUT"
