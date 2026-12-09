#!/usr/bin/env bash
# 本地进程拓扑 (与 docker-compose.yml 等价):
#   2 台独立 redis-server (6379/6380) + 2 生产者 + 4 工作进程 + 1 API
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RUN="$ROOT/run"
REDIS_SRC="${REDIS_SRC:-/tmp/redissrc/redis-7.4.2}"
REDIS_SERVER="$REDIS_SRC/src/redis-server"
mkdir -p "$RUN/logs"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export STATION_A_REDIS_URL="redis://127.0.0.1:6379/0"
export STATION_B_REDIS_URL="redis://127.0.0.1:6380/0"
export BARRIER_REDIS_A="redis://127.0.0.1:6379/0"
export BARRIER_REDIS_B="redis://127.0.0.1:6380/0"

start_redis() {
  local port=$1 dir=$2
  mkdir -p "$dir"
  "$REDIS_SERVER" --port "$port" --daemonize yes --dir "$dir" \
    --pidfile "$dir/redis.pid" --logfile "$dir/redis.log" --save "" --appendonly no
}

start_bg() {
  local name=$1; shift
  nohup "$@" > "$RUN/logs/$name.log" 2>&1 &
  echo $! > "$RUN/$name.pid"
  echo "started $name pid=$(cat "$RUN/$name.pid")"
}

start_redis 6379 "$RUN/redis-a"
start_redis 6380 "$RUN/redis-b"

STATION=A start_bg producer-a python3 -m app.producer
STATION=B start_bg producer-b python3 -m app.producer
STATION=A WORKER_NAME=worker-A1 start_bg worker-a1 python3 -m app.worker
STATION=A WORKER_NAME=worker-A2 start_bg worker-a2 python3 -m app.worker
STATION=B WORKER_NAME=worker-B1 start_bg worker-b1 python3 -m app.worker
STATION=B WORKER_NAME=worker-B2 start_bg worker-b2 python3 -m app.worker
API_PORT=8080 start_bg api python3 -m app.api

# 等待健康
for i in $(seq 1 50); do
  if curl -sf http://127.0.0.1:8080/health >/dev/null 2>&1; then
    echo "all services up"; exit 0
  fi
  sleep 0.3
done
echo "API did not come up" >&2; exit 1
