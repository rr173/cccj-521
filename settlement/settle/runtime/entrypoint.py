"""Process entrypoint used by every container role.

Role is selected with the ``ROLE`` environment variable:

* ``producer``  – enqueues demo jobs into this source's Redis on a schedule
* ``worker``    – RQ worker plus in-process delivery pump and reconciler
* ``api``       – control-plane HTTP API for all sources
* ``receiver``  – one durable settlement receiver inbox

Configuration is entirely environment-driven so the same image runs anywhere.
"""

from __future__ import annotations

import logging
import os
import signal
import time

from redis import Redis

from .. import settings
from ..api import ControlAPI, build_managers_from_env
from ..manager import SettlementManager
from ..receiver import ReceiverServer
from ..rq_integration import SettlementQueue, build_worker
from .. import tasks  # noqa: F401  ensure demo tasks are importable

logger = logging.getLogger('settle.runtime')


def _redis_url_for(source: str) -> str:
    urls = settings.env_sources()
    if source not in urls:
        raise RuntimeError(f'no Redis URL configured for source {source!r}; set SETTLE_REDIS_URLS')
    return urls[source]


def _configure_logging() -> None:
    level = os.environ.get('LOG_LEVEL', 'INFO').upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format='%(asctime)s %(levelname)s %(name)s: %(message)s',
    )


# --------------------------------------------------------------------------- #
# Worker
# --------------------------------------------------------------------------- #
def run_worker() -> None:
    source = os.environ['STATION']
    queue_name = os.environ.get('QUEUE_NAME', 'default')
    simple = os.environ.get('WORKER_SIMPLE', '0') == '1'
    connection = Redis.from_url(_redis_url_for(source))
    worker, manager, pump, reconciler = build_worker(
        connection, source,
        queue_name=queue_name,
        simple=simple,
        name=os.environ.get('WORKER_NAME'),
        pump_poll_interval=float(os.environ.get('PUMP_POLL_INTERVAL', '0.5')),
        reconcile_interval=float(os.environ.get('RECONCILE_INTERVAL', '2.0')),
        lease_seconds=float(os.environ.get('DELIVERY_LEASE_SECONDS', '30')),
    )
    logger.info('worker starting source=%s queue=%s simple=%s', source, queue_name, simple)

    stopping = {'flag': False}

    def _handle(signum, frame):
        if stopping['flag']:
            return
        stopping['flag'] = True
        logger.info('worker received signal %s; shutting down', signum)
        if pump:
            pump.stop()
        if reconciler:
            reconciler.stop()
        worker.request_stop(signum, frame)

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)
    try:
        worker.work(with_scheduler=not simple)
    finally:
        if pump:
            pump.stop()
        if reconciler:
            reconciler.stop()


# --------------------------------------------------------------------------- #
# Producer
# --------------------------------------------------------------------------- #
def run_producer() -> None:
    from rq import Retry

    source = os.environ['STATION']
    queue_name = os.environ.get('QUEUE_NAME', 'default')
    interval = float(os.environ.get('PRODUCER_INTERVAL', '1.0'))
    connection = Redis.from_url(_redis_url_for(source))

    # The producer needs a registered manager only if it performs local
    # bootstrap/initialization; otherwise the queue just serializes callbacks.
    manager = SettlementManager(connection, source, queue_name=queue_name)
    settings.register_manager(manager, default=True)
    _ensure_initialized(manager, source)

    queue = SettlementQueue(queue_name, connection=connection)
    logger.info('producer starting source=%s every %.2fs', source, interval)
    counter = 0
    while True:
        counter += 1
        kind = os.environ.get('PRODUCER_KIND', 'mixed')
        try:
            if kind == 'echo':
                job = queue.enqueue(tasks.echo, counter, source=source)
            elif kind == 'slow':
                job = queue.enqueue(tasks.slow_echo, delay=float(os.environ.get('JOB_DELAY', '0.2')))
            elif kind == 'flaky':
                job = queue.enqueue(tasks.flaky, fail_times=int(os.environ.get('FLAKY_FAIL_TIMES', '2')),
                                    retry=Retry(max=int(os.environ.get('JOB_RETRIES', '3')), interval=0))
            elif kind == 'failing':
                job = queue.enqueue(tasks.always_failing,
                                    retry=Retry(max=int(os.environ.get('JOB_RETRIES', '2')), interval=0))
            else:  # mixed: mostly echo, occasional flaky/failing/slow
                mode = counter % 5
                if mode == 0:
                    job = queue.enqueue(tasks.flaky, fail_times=2, retry=Retry(max=3, interval=0))
                elif mode == 1:
                    job = queue.enqueue(tasks.always_failing, retry=Retry(max=2, interval=0))
                elif mode == 2:
                    job = queue.enqueue(tasks.slow_echo, delay=0.15)
                else:
                    job = queue.enqueue(tasks.echo, counter, source=source)
            logger.info('producer %s enqueued job %s (#%d)', source, job.id, counter)
        except Exception:
            logger.exception('producer %s failed to enqueue', source)
        time.sleep(interval)


def _ensure_initialized(manager: SettlementManager, source: str) -> None:
    """Optionally register the initial receiver from env at first boot."""
    if manager.switchboard.is_initialized:
        return
    receiver_id = os.environ.get('INITIAL_RECEIVER_ID')
    base_url = os.environ.get('INITIAL_RECEIVER_URL')
    if receiver_id and base_url:
        manager.initialize(receiver_id, base_url)
        logger.info('source %s initialized with receiver %s', source, receiver_id)


# --------------------------------------------------------------------------- #
# Control API
# --------------------------------------------------------------------------- #
def run_api() -> None:
    host = os.environ.get('API_HOST', '0.0.0.0')
    port = int(os.environ.get('API_PORT', '8080'))
    queue_name = os.environ.get('QUEUE_NAME', 'default')
    managers = build_managers_from_env(settings.env_sources(), queue_name=queue_name)
    # Auto-initialize each source from env if requested (idempotent).
    for source, manager in managers.items():
        _ensure_initialized(manager, source)
    server = ControlAPI(host, port, managers, verbose=os.environ.get('API_VERBOSE', '0') == '1')
    logger.info('control API listening on %s:%d for sources %s', host, port, list(managers))

    def _handle(signum, frame):
        logger.info('control API shutting down')
        server.shutdown()

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)
    server.serve_forever()


# --------------------------------------------------------------------------- #
# Receiver
# --------------------------------------------------------------------------- #
def run_receiver() -> None:
    host = os.environ.get('RECEIVER_HOST', '0.0.0.0')
    port = int(os.environ.get('RECEIVER_PORT', '9000'))
    receiver_id = os.environ['RECEIVER_ID']
    db_path = os.environ.get('RECEIVER_DB', f'/data/receiver-{receiver_id}.sqlite')
    server = ReceiverServer(host, port, receiver_id, db_path,
                            verbose=os.environ.get('RECEIVER_VERBOSE', '0') == '1')
    logger.info('receiver %s listening on %s:%d db=%s', receiver_id, host, port, db_path)

    def _handle(signum, frame):
        logger.info('receiver %s shutting down', receiver_id)
        server.shutdown()

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)
    server.serve_forever()
    server.server_close()


ROLES = {
    'worker': run_worker,
    'producer': run_producer,
    'api': run_api,
    'receiver': run_receiver,
}


def main() -> None:
    _configure_logging()
    role = os.environ.get('ROLE')
    if role not in ROLES:
        raise SystemExit(f'ROLE must be one of {sorted(ROLES)}, got {role!r}')
    ROLES[role]()


if __name__ == '__main__':
    main()
