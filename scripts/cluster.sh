#!/usr/bin/env bash
# Manage a local 3-node cluster for demos and testing.
#
#   scripts/cluster.sh start [N]    start all nodes, or just node N (1-3)
#   scripts/cluster.sh stop  [N]    clean shutdown (SIGTERM): the shutdown hook runs
#   scripts/cluster.sh kill  N      hard kill (SIGKILL): simulates a crash / power loss
#   scripts/cluster.sh restart N    stop N then start N
#   scripts/cluster.sh status       what is running
#   scripts/cluster.sh logs  N      last lines of node N's log
#   scripts/cluster.sh nodes        the --nodes string the CLI uses
#   scripts/cluster.sh reset        stop everything and DELETE all node data
#
# Node N listens on port 9000+N, keeps its files in /tmp/kv-cluster/nodeN
# (override with KV_CLUSTER_DIR) and is known to clients as id "nN".
# KV_APPENDFSYNC (always|everysec|no) sets when writes are flushed to disk.
#
# Build the server launcher first:  ./gradlew :server:installDist

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${KV_SERVER_BIN:-$ROOT/server/build/install/server/bin/server}"
BASE="${KV_CLUSTER_DIR:-/tmp/kv-cluster}"
BASE_PORT=9001
NODES=3

port_of()  { echo $((BASE_PORT + $1 - 1)); }
pidfile()  { echo "$BASE/node$1.pid"; }
logfile()  { echo "$BASE/node$1.log"; }
datadir()  { echo "$BASE/node$1"; }

is_running() {
    local pf
    pf="$(pidfile "$1")"
    [[ -f "$pf" ]] && kill -0 "$(cat "$pf")" 2>/dev/null
}

start_node() {
    local n=$1
    if is_running "$n"; then
        echo "node$n already running (pid $(cat "$(pidfile "$n")"))"
        return 0
    fi
    if [[ ! -x "$BIN" ]]; then
        echo "Server launcher not found: $BIN"
        echo "Build it first:  ./gradlew :server:installDist"
        return 1
    fi
    mkdir -p "$(datadir "$n")"
    nohup "$BIN" "$(datadir "$n")" "$(port_of "$n")" \
        --appendfsync "${KV_APPENDFSYNC:-always}" > "$(logfile "$n")" 2>&1 &
    echo $! > "$(pidfile "$n")"

    local i
    for i in $(seq 1 75); do   # up to ~15 s
        if grep -q "Listening on port" "$(logfile "$n")" 2>/dev/null; then
            echo "node$n up on port $(port_of "$n") (pid $(cat "$(pidfile "$n")")) - $(grep -h 'Recovered' "$(logfile "$n")")"
            return 0
        fi
        if ! is_running "$n"; then
            echo "node$n died during startup. Its log:"
            cat "$(logfile "$n")"
            return 1
        fi
        sleep 0.2
    done
    echo "node$n did not report ready within 15 s; see $(logfile "$n")"
    return 1
}

stop_node() {
    local n=$1 pid i
    if ! is_running "$n"; then
        echo "node$n is not running"
        rm -f "$(pidfile "$n")"
        return 0
    fi
    pid="$(cat "$(pidfile "$n")")"
    kill -TERM "$pid"
    for i in $(seq 1 50); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
        echo "node$n did not stop within 5 s; try:  $0 kill $n"
        return 1
    fi
    rm -f "$(pidfile "$n")"
    echo "node$n stopped cleanly"
}

kill_node() {
    local n=$1 pid
    if ! is_running "$n"; then
        echo "node$n is not running"
        rm -f "$(pidfile "$n")"
        return 0
    fi
    pid="$(cat "$(pidfile "$n")")"
    kill -KILL "$pid"
    sleep 0.2
    rm -f "$(pidfile "$n")"
    echo "node$n KILLED with SIGKILL (pid $pid): no shutdown hook, no cleanup, like a crash"
}

status() {
    local n
    for n in $(seq 1 "$NODES"); do
        if is_running "$n"; then
            echo "node$n  RUNNING  port $(port_of "$n")  pid $(cat "$(pidfile "$n")")  data $(datadir "$n")"
        else
            echo "node$n  stopped  port $(port_of "$n")  data $(datadir "$n")"
        fi
    done
}

nodes_string() {
    local n out=""
    for n in $(seq 1 "$NODES"); do
        out+="${out:+,}n$n=localhost:$(port_of "$n")"
    done
    echo "$out"
}

# Resolve the optional node-number argument into a list of node numbers.
targets() {
    local arg="${1:-}"
    if [[ -z "$arg" ]]; then
        seq 1 "$NODES"
    elif [[ "$arg" =~ ^[0-9]+$ ]] && (( arg >= 1 && arg <= NODES )); then
        echo "$arg"
    else
        echo "Node must be a number from 1 to $NODES (got '$arg')" >&2
        return 1
    fi
}

usage() { sed -n '2,16p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; }

cmd="${1:-help}"
arg="${2:-}"
mkdir -p "$BASE"

case "$cmd" in
    start)   list="$(targets "$arg")" || exit 2; rc=0; for n in $list; do start_node "$n" || rc=1; done; exit $rc ;;
    stop)    list="$(targets "$arg")" || exit 2; rc=0; for n in $list; do stop_node  "$n" || rc=1; done; exit $rc ;;
    kill)    [[ -n "$arg" ]] || { echo "usage: $0 kill N" >&2; exit 2; }
             list="$(targets "$arg")" || exit 2; for n in $list; do kill_node "$n"; done ;;
    restart) [[ -n "$arg" ]] || { echo "usage: $0 restart N" >&2; exit 2; }
             list="$(targets "$arg")" || exit 2; for n in $list; do stop_node "$n"; start_node "$n"; done ;;
    status)  status ;;
    logs)    [[ -n "$arg" ]] || { echo "usage: $0 logs N" >&2; exit 2; }
             list="$(targets "$arg")" || exit 2; for n in $list; do tail -n 20 "$(logfile "$n")"; done ;;
    nodes)   nodes_string ;;
    reset)   for n in $(seq 1 "$NODES"); do is_running "$n" && kill_node "$n"; done
             rm -rf "$BASE"; echo "all node data deleted ($BASE)" ;;
    help|-h|--help) usage ;;
    *)       echo "unknown command '$cmd'" >&2; usage; exit 2 ;;
esac
