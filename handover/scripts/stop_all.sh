#!/usr/bin/env bash
# 停止本地拓扑全部进程
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RUN="$ROOT/run"
for pidfile in "$RUN"/*.pid; do
  [ -e "$pidfile" ] || continue
  pid=$(cat "$pidfile")
  kill "$pid" 2>/dev/null || true
  rm -f "$pidfile"
done
sleep 1
pkill -f "redis-server.*6379" 2>/dev/null || true
pkill -f "redis-server.*6380" 2>/dev/null || true
pkill -f "app.worker" 2>/dev/null || true
pkill -f "app.producer" 2>/dev/null || true
pkill -f "app.api" 2>/dev/null || true
echo "stopped"
