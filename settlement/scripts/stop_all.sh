#!/usr/bin/env bash
# Stop every process started by start_all.sh / run_topology.py (redis included).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"

# Prefer the supervisor's own clean shutdown if it is still running.
if [[ -f "$ROOT/run/topology.pid" ]]; then
    PID="$(cat "$ROOT/run/topology.pid")"
    if kill -0 "$PID" 2>/dev/null; then
        kill -TERM "$PID" || true
        sleep 2
    fi
fi

# Reap anything still alive by recorded per-process pid file.
for pidfile in "$ROOT"/run/*.pid; do
    [[ -e "$pidfile" ]] || continue
    PID="$(cat "$pidfile")"
    if kill -0 "$PID" 2>/dev/null; then
        kill -TERM "$PID" 2>/dev/null || true
    fi
    rm -f "$pidfile"
done

# Last resort: stop any redis servers bound to the topology's default ports.
for PORT in 6379 6380; do
    redis-cli -p "$PORT" shutdown nosave 2>/dev/null || true
done

echo "topology stopped"
