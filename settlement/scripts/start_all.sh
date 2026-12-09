#!/usr/bin/env bash
# Start the full two-source topology as local processes (no Docker needed).
# Override the interpreter / redis binary via the environment:
#   PYTHON_BIN=/path/to/python REDIS_BIN=/path/to/redis-server bash scripts/start_all.sh
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"

export PYTHON_BIN="${PYTHON_BIN:-python3}"
export REDIS_BIN="${REDIS_BIN:-redis-server}"
export PRODUCER_INTERVAL="${PRODUCER_INTERVAL:-0.7}"

mkdir -p "$ROOT/logs" "$ROOT/run" "$ROOT/data"

# Run in the background; use stop_all.sh to terminate. PID files live in run/.
nohup "$PYTHON_BIN" "$ROOT/scripts/run_topology.py" \
    > "$ROOT/logs/topology.log" 2>&1 &
echo "$!" > "$ROOT/run/topology.pid"
echo "topology starting (pid $(cat "$ROOT/run/topology.pid")); logs in $ROOT/logs"
