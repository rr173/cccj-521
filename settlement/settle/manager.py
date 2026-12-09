"""High-level settlement orchestration for one source.

Binds the :class:`Switchboard` (receiver generations) to the :class:`Ledger`
(notifications) and the RQ registries (the source of truth for terminal jobs).
"""

from __future__ import annotations

import logging
from typing import Any

from rq.job import Job, JobStatus, Retry
from rq.registry import FailedJobRegistry, FinishedJobRegistry

from .ids import normalize_source
from .ledger import Ledger, NotificationRecord
from .switchboard import Receiver, Switchboard

logger = logging.getLogger('settle.manager')


class SettlementManager:
    def __init__(self, connection, source: str, queue_name: str = 'default',
                 key_prefix: str = 'settle'):
        self.connection = connection
        self.source = normalize_source(source)
        self.queue_name = queue_name
        self.switchboard = Switchboard(connection, self.source, key_prefix=key_prefix)
        self.ledger = Ledger(connection, self.source, key_prefix=key_prefix)
        self._key_prefix = key_prefix

    # ------------------------------------------------------------- bootstrap
    def initialize(self, receiver_id: str, base_url: str) -> Receiver:
        """Idempotent: initialize only when no generation exists yet."""
        if self.switchboard.is_initialized:
            return self.switchboard.current()
        return self.switchboard.initialize(receiver_id, base_url)

    # ------------------------------------------------------------- cutover
    def switch_receiver(self, receiver_id: str, base_url: str) -> Receiver:
        """Online cutover. Returns the newly current receiver generation."""
        if not self.switchboard.is_initialized:
            self.initialize(receiver_id, base_url)
        new_receiver = self.switchboard.switch(receiver_id, base_url)
        logger.info('source %s: receiver cutover -> generation %d (%s @ %s)',
                    self.source, new_receiver.generation, receiver_id, base_url)
        return new_receiver

    def current_receiver(self) -> Receiver:
        return self.switchboard.current()

    def receiver_history(self) -> list[Receiver]:
        return self.switchboard.history()

    # ------------------------------------------------------------- terminal
    def settle_terminal_job(self, job: Job, terminal_status: str,
                            *, now: float | None = None) -> tuple[NotificationRecord, bool]:
        """Record the single notification for a terminal job.

        The receiver generation is resolved *now*, so this call's placement
        relative to a cutover decides attribution. Idempotent: a repeat for the
        same ``(job, terminal_status)`` returns the existing record unchanged.
        """
        receiver = self.switchboard.current()
        payload = self.build_payload(job, terminal_status)
        record, created = self.ledger.record_terminal(
            job_id=job.id,
            terminal_status=terminal_status,
            generation=receiver.generation,
            receiver_id=receiver.receiver_id,
            receiver_url=receiver.base_url,
            payload=payload,
            terminal_at=(job.ended_at.isoformat() if job.ended_at else ''),
            now=now,
        )
        if created:
            logger.info('source %s: notification %s for job %s attributed to gen %d (%s)',
                        self.source, record.ntf_id, job.id, record.generation, record.receiver_id)
        return record, created

    def reconcile(self, *, now: float | None = None) -> dict[str, int]:
        """Backstop: create notifications for terminal jobs missing one.

        Covers terminal paths that cannot carry a callback (a job that returns
        ``Retry`` until exhausted is marked FAILED without a failure callback)
        and any job settled while a switchboard write briefly failed. Ledger
        creation is idempotent, so overlapping with a live callback is harmless.
        """
        registries = (
            (FinishedJobRegistry(self.queue_name, connection=self.connection), JobStatus.FINISHED),
            (FailedJobRegistry(self.queue_name, connection=self.connection), JobStatus.FAILED),
        )
        created = already = missing = 0
        for registry, status in registries:
            terminal_status = 'finished' if status == JobStatus.FINISHED else 'failed'
            for job_id in registry.get_job_ids():
                existing = self.ledger.find_by_job(job_id)
                if existing is not None:
                    already += 1
                    continue
                job = self._fetch_job(job_id)
                if job is None:
                    missing += 1
                    continue
                # Only settle genuinely terminal jobs; a registry should only
                # hold those, but guard against races during requeue.
                if job.get_status() not in (JobStatus.FINISHED, JobStatus.FAILED, JobStatus.STOPPED):
                    continue
                _, was_created = self.settle_terminal_job(job, terminal_status, now=now)
                created += int(was_created)
        return {'created': created, 'already_settled': already, 'missing_jobs': missing}

    # ------------------------------------------------------------- queries
    def notification_for_job(self, job_id: str) -> NotificationRecord | None:
        return self.ledger.find_by_job(job_id)

    def list_notifications(self, **filters) -> list[NotificationRecord]:
        return self.ledger.list_notifications(**filters)

    def stats(self) -> dict[str, Any]:
        return {
            'source': self.source,
            'current_generation': self.switchboard.current().generation
            if self.switchboard.is_initialized else None,
            **self.ledger.stats(),
        }

    @staticmethod
    def build_payload(job: Job, terminal_status: str) -> dict[str, Any]:
        result: Any = None
        exc_string: str | None = None
        worker_name: str | None = None

        # At callback time the Result row is not persisted yet (RQ writes it
        # after the callback), so the in-memory job attributes are authoritative
        # then. For a later reconciliation fetch they are unset and the persisted
        # Result row fills them in.
        try:
            if terminal_status == 'finished':
                result = getattr(job, '_result', None)
            else:
                exc_string = getattr(job, '_exc_info', None)

            latest = job.latest_result()
            if latest is not None:
                worker_name = latest.worker_name or None
                if terminal_status == 'finished' and result is None:
                    result = latest.return_value
                if terminal_status != 'finished' and not exc_string:
                    exc_string = latest.exc_string
        except Exception:  # expired result / deserialization issue must not block settlement
            pass

        return {
            'job_id': job.id,
            'func_name': job.func_name,
            'queue': job.origin,
            'status': terminal_status,
            'enqueued_at': job.enqueued_at.isoformat() if job.enqueued_at else None,
            'ended_at': job.ended_at.isoformat() if job.ended_at else None,
            'result': result,
            'exc_info': exc_string,
            'worker_name': worker_name,
        }

    def _fetch_job(self, job_id: str):
        try:
            return Job.fetch(job_id, connection=self.connection)
        except Exception:
            logger.warning('source %s: registry references missing job %s', self.source, job_id)
            return None


# --------------------------------------------------------------------------- #
# Callback entry points. Importable by dotted path so RQ can serialize them on
# the job. They look up connection/source from environment-driven configuration.
# --------------------------------------------------------------------------- #
def _manager_for(job: Job) -> SettlementManager:
    # Local import to avoid a hard settings import cycle at module load.
    from .settings import get_manager_for_connection

    return get_manager_for_connection(job.connection, queue_name=job.origin)


def settle_success(job: Job, connection, result) -> None:
    """RQ success callback: fires only at the terminal FINISHED state.

    RQ invokes the success callback even when the job *returns* a ``Retry``
    object (it is requeued afterwards rather than finishing). Such an in-flight
    retry must not produce a settlement notification, so we ignore it; the job's
    eventual FINISHED or terminal FAILED settles it.
    """
    if isinstance(result, Retry):
        return
    try:
        manager = _manager_for(job)
        manager.settle_terminal_job(job, 'finished')
    except Exception:
        logger.exception('settle_success failed for job %s; reconciliation will backfill', job.id)


def settle_failure(job: Job, connection, *exc_info) -> None:
    """RQ failure callback.

    RQ runs this before deciding whether the raised exception is retried. An
    exception with retries remaining is an *intermediate* failure and must not
    be settled; only a failure that exhausts the retry budget is terminal. The
    reconciler additionally covers the retry-exhausted path that never invokes a
    failure callback at all.

    RQ passes the formatted traceback via ``exc_info`` but does not store it on
    the job at callback time (the Result row is written later), so stash it on
    the job for payload construction.
    """
    if getattr(job, 'retries_left', None):
        # RQ decrements retries_left inside job.retry(), which runs after this
        # callback; a positive value here means the failure will be retried.
        return
    try:
        import traceback as _tb

        if exc_info and exc_info[0] is not None:
            try:
                job._exc_info = ''.join(_tb.format_exception(*exc_info))
            except Exception:
                job._exc_info = None
        manager = _manager_for(job)
        manager.settle_terminal_job(job, 'failed')
    except Exception:
        logger.exception('settle_failure failed for job %s; reconciliation will backfill', job.id)
