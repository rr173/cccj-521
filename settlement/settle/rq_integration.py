"""RQ integration: settlement-aware queue and worker bootstrap.

Producers use :class:`SettlementQueue` exactly like an RQ ``Queue``; every
enqueued one-shot job carries the settlement success/failure callbacks. The
receiver URL is deliberately *not* stored on the job — attribution is decided at
terminal time from the source's live switchboard, which is what makes online
cutover work for jobs already sitting in a backlog.
"""

from __future__ import annotations

import logging
import os
import threading
from typing import Any

from rq import Callback, Queue, SimpleWorker, Worker

from .manager import SettlementManager, settle_failure, settle_success
from .pump import DeliveryPump
from .settings import register_manager

logger = logging.getLogger('settle.rq')


class SettlementQueue(Queue):
    """RQ queue that tags every job with the settlement terminal callbacks."""

    def enqueue(self, f, *args, **kwargs) -> Any:  # type: ignore[override]
        kwargs.setdefault('on_success', Callback(settle_success))
        kwargs.setdefault('on_failure', Callback(settle_failure))
        return super().enqueue(f, *args, **kwargs)

    def enqueue_at(self, *args, **kwargs) -> Any:
        kwargs.setdefault('on_success', Callback(settle_success))
        kwargs.setdefault('on_failure', Callback(settle_failure))
        return super().enqueue_at(*args, **kwargs)


class Reconciler:
    """Periodically backfills notifications for terminal jobs lacking one."""

    def __init__(self, manager: SettlementManager, interval: float = 2.0):
        self.manager = manager
        self.interval = interval
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name=f'reconcile-{self.manager.source}',
                                        daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            try:
                result = self.manager.reconcile()
                if result.get('created'):
                    logger.info('reconciler %s backfilled %d notification(s)',
                                self.manager.source, result['created'])
            except Exception:
                logger.exception('reconciler %s cycle failed', self.manager.source)


def build_worker(
    connection,
    source: str,
    *,
    queue_name: str = 'default',
    simple: bool = False,
    pump_owner: str | None = None,
    start_pump: bool = True,
    start_reconciler: bool = True,
    pump_poll_interval: float = 0.5,
    reconcile_interval: float = 2.0,
    lease_seconds: float = 30.0,
    name: str | None = None,
) -> tuple[Any, SettlementManager, DeliveryPump | None, Reconciler | None]:
    """Build (but do not start) a settlement-enabled worker and its sidecars.

    Returns ``(worker, manager, pump, reconciler)`` so callers/tests control the
    lifecycle. The pump delivers notifications; the reconciler closes the gap
    for terminal paths without a callback (retry-exhausted jobs).
    """
    manager = SettlementManager(connection, source, queue_name=queue_name)
    register_manager(manager, default=True)

    queue = SettlementQueue(queue_name, connection=connection)
    worker_cls = SimpleWorker if simple else Worker
    worker = worker_cls([queue], connection=connection, name=name)

    pump: DeliveryPump | None = None
    if start_pump:
        # Unique owner per process so co-located workers on one source have
        # distinct lease holders (useful for diagnosing takeover).
        default_owner = f'pump-{source}-{name or "w"}-pid{os.getpid()}'
        pump = DeliveryPump(
            manager.ledger,
            owner=pump_owner or default_owner,
            poll_interval=pump_poll_interval,
            lease_seconds=lease_seconds,
        )
        pump.start()

    reconciler: Reconciler | None = None
    if start_reconciler:
        reconciler = Reconciler(manager, interval=reconcile_interval)
        reconciler.start()

    return worker, manager, pump, reconciler
