#!/usr/bin/env bash
# Repeatedly starts the CrashTestHarness, kills it with SIGKILL at a random
# moment, restarts it, and checks that everything acknowledged (WROTE) before
# the kill is present after recovery (RECOVERED count covers it).
#
# Usage: ./crash_test.sh [iterations] [jar-or-classpath-setup]
#
# Expects the persistence module to already be built, e.g.:
#   ./gradlew :persistence:installDist
# which produces persistence/build/install/persistence/bin/persistence and
# persistence/build/install/persistence/lib/*.jar — adjust RUN_CMD below if
# your build layout differs.

set -uo pipefail

ITERATIONS="${1:-20}"
DATA_DIR="/tmp/kv-crash-test"
LOG_FILE="/tmp/kv-crash-test.log"
RUN_CMD="./persistence/build/install/persistence/bin/persistence"

rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

pass=0
fail=0

for i in $(seq 1 "$ITERATIONS"); do
    echo "=== Iteration $i ==="

    "$RUN_CMD" "$DATA_DIR" 100000 > "$LOG_FILE" 2>&1 &
    pid=$!

    # Kill at a random point between 0.1s and 2s in — covers both "barely
    # started" and "mid-run, possibly mid-snapshot" timing.
    sleep_ms=$(( (RANDOM % 1900) + 100 ))
    sleep "$(echo "scale=3; $sleep_ms/1000" | bc)"

    kill -9 "$pid" 2>/dev/null
    wait "$pid" 2>/dev/null

    last_wrote=$(grep -o 'WROTE key-[0-9]*' "$LOG_FILE" | tail -1 | grep -o '[0-9]*')
    last_wrote="${last_wrote:--1}"

    "$RUN_CMD" "$DATA_DIR" 0 > "${LOG_FILE}.recover" 2>&1
    recovered=$(grep -o 'RECOVERED size=[0-9]*' "${LOG_FILE}.recover" | grep -o '[0-9]*$')
    recovered="${recovered:-0}"

    # last_wrote is the index i in "key-i"; a recovered size of last_wrote+1
    # means every acked key, including key-0, survived.
    expected_min=$((last_wrote + 1))

    if [ "$recovered" -ge "$expected_min" ]; then
        echo "PASS: last acked key-$last_wrote, recovered size=$recovered"
        pass=$((pass + 1))
    else
        echo "FAIL: last acked key-$last_wrote, but only recovered size=$recovered"
        echo "  -- see $LOG_FILE and ${LOG_FILE}.recover for this iteration"
        cp "$LOG_FILE" "/tmp/kv-crash-test-FAIL-${i}.log"
        cp "${LOG_FILE}.recover" "/tmp/kv-crash-test-FAIL-${i}.recover.log"
        fail=$((fail + 1))
    fi
done

echo ""
echo "=== Results: $pass passed, $fail failed (of $ITERATIONS) ==="
if [ "$fail" -gt 0 ]; then
    exit 1
fi
