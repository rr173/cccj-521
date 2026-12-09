"""Launch the full two-source topology as local processes (no Docker needed).

Processes (mirrors docker-compose.yml):
  redis-a, redis-b                 independent Redis servers
  receiver-old, receiver-new      durable inboxes (SQLite)
  control-api                      operator HTTP API
  worker-a1/a2, worker-b1/b2       RQ workers + pump + reconciler
  producer-a, producer-b           continuous job producers

A venv python and a redis-server binary can be supplied via env:
  PYTHON_BIN (default: the interpreter running this script)
  REDIS_BIN  (default: redis-server on PATH)
"""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]          # .../settlement
RUN_DIR = ROOT / 'run'
LOG_DIR = ROOT / 'logs'
DATA_DIR = ROOT / 'data'

DEFAULT_PORTS = {
    'redis-a': 6379,
    'redis-b': 6380,
    'receiver-old': 9101,
    'receiver-new': 9102,
    'api': 8080,
}


def _python() -> str:
    return os.environ.get('PYTHON_BIN', sys.executable)


def _redis_bin() -> str:
    return os.environ.get('REDIS_BIN', 'redis-server')


class ProcessSupervisor:
    def __init__(self, base_env: dict[str, str]):
        self.base_env = base_env
        self.processes: dict[str, subprocess.Popen] = {}
        RUN_DIR.mkdir(exist_ok=True)
        LOG_DIR.mkdir(exist_ok=True)
        DATA_DIR.mkdir(exist_ok=True)

    def _logfile(self, name: str):
        return open(LOG_DIR / f'{name}.log', 'ab', buffering=0)

    def start(self, name: str, cmd: list[str], env: dict[str, str] | None = None) -> None:
        full_env = dict(os.environ)
        full_env.update(self.base_env)
        if env:
            full_env.update(env)
        log = self._logfile(name)
        proc = subprocess.Popen(cmd, env=full_env, stdout=log, stderr=subprocess.STDOUT, cwd=str(ROOT))
        self.processes[name] = proc
        (RUN_DIR / f'{name}.pid').write_text(str(proc.pid))
        print(f'started {name} (pid {proc.pid})')

    def start_python(self, name: str, role: str, env: dict[str, str]) -> None:
        self.start(name, [_python(), '-m', 'settle.runtime.entrypoint'], {**env, 'ROLE': role})

    def wait_http(self, url: str, timeout: float = 15.0) -> None:
        import urllib.request

        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(url, timeout=2) as resp:
                    if resp.status == 200:
                        return
            except Exception as exc:  # pragma: no cover - startup polling
                last = exc
                time.sleep(0.3)
        raise RuntimeError(f'service at {url} did not become ready: {last}')

    def stop_all(self) -> None:
        for name, proc in reversed(list(self.processes.items())):
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
        deadline = time.time() + 10
        for name, proc in self.processes.items():
            remaining = max(0.1, deadline - time.time())
            try:
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
            pidfile = RUN_DIR / f'{name}.pid'
            if pidfile.exists():
                pidfile.unlink()
        print('all processes stopped')

    def any_crashed(self) -> list[str]:
        return [name for name, proc in self.processes.items() if proc.poll() is not None]


def build_topology(sup: ProcessSupervisor, *, with_producers: bool, producer_kind: str) -> None:
    ports = DEFAULT_PORTS
    # ---- independent Redis servers (no shared data) ----
    for name, port in (('redis-a', ports['redis-a']), ('redis-b', ports['redis-b'])):
        sup.start(name, [_redis_bin(), '--port', str(port), '--save', '', '--appendonly', 'no'])
    time.sleep(1.0)

    urls = f"A=redis://127.0.0.1:{ports['redis-a']}/0,B=redis://127.0.0.1:{ports['redis-b']}/0"
    base = {'SETTLE_REDIS_URLS': urls, 'PYTHONUNBUFFERED': '1'}

    # ---- receivers ----
    sup.start_python('receiver-old', 'receiver', {
        **base, 'RECEIVER_ID': 'old-rx', 'RECEIVER_PORT': str(ports['receiver-old']),
        'RECEIVER_DB': str(DATA_DIR / 'old-rx.sqlite')})
    sup.start_python('receiver-new', 'receiver', {
        **base, 'RECEIVER_ID': 'new-rx', 'RECEIVER_PORT': str(ports['receiver-new']),
        'RECEIVER_DB': str(DATA_DIR / 'new-rx.sqlite')})
    sup.wait_http(f"http://127.0.0.1:{ports['receiver-old']}/health")
    sup.wait_http(f"http://127.0.0.1:{ports['receiver-new']}/health")

    # ---- control API (initialize both sources to the old receiver) ----
    sup.start_python('control-api', 'api', {
        **base, 'API_PORT': str(ports['api']),
        'INITIAL_RECEIVER_ID': 'old-rx',
        'INITIAL_RECEIVER_URL': f"http://127.0.0.1:{ports['receiver-old']}"})
    sup.wait_http(f"http://127.0.0.1:{ports['api']}/health")

    # ---- workers (two per source) ----
    for source, port in (('A', ports['redis-a']), ('B', ports['redis-b'])):
        for idx in (1, 2):
            name = f'worker-{source.lower()}{idx}'
            sup.start_python(name, 'worker', {
                **base, 'STATION': source, 'WORKER_NAME': name,
                'PUMP_POLL_INTERVAL': '0.3', 'RECONCILE_INTERVAL': '1.0'})

    # ---- producers ----
    if with_producers:
        for source in ('A', 'B'):
            sup.start_python(f'producer-{source.lower()}', 'producer', {
                **base, 'STATION': source, 'PRODUCER_INTERVAL': os.environ.get('PRODUCER_INTERVAL', '0.7'),
                'PRODUCER_KIND': producer_kind})


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--duration', type=float, default=0,
                        help='run for N seconds then stop (0 = run until Ctrl-C)')
    parser.add_argument('--no-producers', action='store_true')
    parser.add_argument('--producer-kind', default='mixed')
    args = parser.parse_args()

    sup = ProcessSupervisor(base_env={})
    build_topology(sup, with_producers=not args.no_producers, producer_kind=args.producer_kind)

    def _shutdown(signum, frame):
        sup.stop_all()
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    if args.duration > 0:
        deadline = time.time() + args.duration
        while time.time() < deadline:
            crashed = sup.any_crashed()
            if crashed:
                print('crashed processes:', crashed)
                sup.stop_all()
                raise SystemExit(1)
            time.sleep(0.5)
        sup.stop_all()
    else:
        while True:
            crashed = sup.any_crashed()
            if crashed:
                print('crashed processes:', crashed)
                sup.stop_all()
                raise SystemExit(1)
            time.sleep(1.0)


if __name__ == '__main__':
    main()
