"""Background delivery pump.

Claims due notifications under expiring leases and POSTs them to the receiver
generation captured on each record. A failed or unacknowledged delivery is
rescheduled with capped exponential backoff; a notification is retried until
the receiver confirms it. A crashed pump only holds leases until they expire,
after which another pump (or the next loop) re-claims them.
"""

from __future__ import annotations

import json
import logging
import random
import threading
import time
import urllib.error
import urllib.request
from typing import Callable

from .ledger import Ledger, NotificationState

logger = logging.getLogger('settle.pump')


class DeliveryPump:
    def __init__(
        self,
        ledger: Ledger,
        *,
        owner: str,
        poll_interval: float = 0.5,
        lease_seconds: float = 30.0,
        batch_size: int = 16,
        base_backoff: float = 0.5,
        max_backoff: float = 30.0,
        transport: Callable[[str, dict, float], tuple[int, str]] | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.ledger = ledger
        self.owner = owner
        self.poll_interval = poll_interval
        self.lease_seconds = lease_seconds
        self.batch_size = batch_size
        self.base_backoff = base_backoff
        self.max_backoff = max_backoff
        self._transport = transport or self._http_post
        self._sleep = sleep
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._in_flight = 0

    # ------------------------------------------------------------- lifecycle
    def start(self) -> None:
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self.run, name=f'pump-{self.owner}', daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None

    def run_forever(self) -> None:
        while not self._stop.is_set():
            try:
                processed = self.run_once()
            except Exception:
                logger.exception('pump %s: delivery cycle failed', self.owner)
                processed = 0
            if not processed:
                self._wait(self.poll_interval)

    # alias used by start()
    run = run_forever

    def run_once(self, *, now: float | None = None) -> int:
        """One claim+deliver cycle. Returns the number of notifications handled."""
        now = time.time() if now is None else now
        claimed = self.ledger.claim_due(
            self.owner, batch_size=self.batch_size, lease_seconds=self.lease_seconds, now=now
        )
        for record in claimed:
            if self._stop.is_set():
                break
            self._in_flight += 1
            try:
                self._deliver(record, now=now)
            finally:
                self._in_flight -= 1
        return len(claimed)

    def run_until_drained(self, *, max_wait: float = 10.0, require_confirmed: bool = True) -> None:
        """Test/helper helper: keep cycling until nothing is pending/in-flight or timeout."""
        deadline = time.time() + max_wait
        while time.time() < deadline:
            now = time.time()
            handled = self.run_once(now=now)
            stats = self.ledger.stats()
            open_count = stats[NotificationState.PENDING.value] + stats[NotificationState.IN_FLIGHT.value]
            if open_count == 0 and handled == 0:
                return
            if open_count == 0:
                return
            self._wait(min(self.poll_interval, max(0.0, deadline - time.time())))
        if require_confirmed:
            stats = self.ledger.stats()
            open_count = stats[NotificationState.PENDING.value] + stats[NotificationState.IN_FLIGHT.value]
            if open_count:
                raise TimeoutError(f'pump did not drain {open_count} notification(s) within {max_wait}s')

    # ------------------------------------------------------------- internals
    def _deliver(self, record, *, now: float) -> None:
        url = record.receiver_url.rstrip('/') + '/notifications'
        body = {
            'ntf_id': record.ntf_id,
            'source': record.source,
            'job_id': record.job_id,
            'status': record.status,
            'generation': record.generation,
            'receiver_id': record.receiver_id,
            'terminal_at': record.terminal_at,
            'payload': record.payload,
        }
        try:
            http_status, detail = self._transport(url, body, self.lease_seconds)
        except Exception as exc:  # network error, timeout, ...
            self._reschedule(record, now, error=f'{type(exc).__name__}: {exc}', http_status='000')
            return

        if 200 <= http_status < 300:
            self.ledger.confirm(record.ntf_id, http_status=http_status, now=now)
            logger.info('pump %s: confirmed %s -> %s', self.owner, record.ntf_id, record.receiver_id)
        else:
            self._reschedule(record, now, error=f'HTTP {http_status} {detail}',
                             http_status=str(http_status))

    def _reschedule(self, record, now: float, *, error: str, http_status: str) -> None:
        # Capped exponential backoff based on attempts so a long receiver outage
        # retries gently but still recovers promptly once healthy again.
        backoff = min(self.max_backoff, self.base_backoff * (2 ** min(record.attempts, 8)))
        jitter = random.uniform(0, backoff * 0.1)
        next_due = now + backoff + jitter
        self.ledger.fail_delivery(
            record.ntf_id, error=error, http_status=http_status, next_due=next_due, now=now
        )
        logger.warning('pump %s: delivery of %s failed (%s); retry at %.2f',
                       self.owner, record.ntf_id, error, next_due)

    def _wait(self, seconds: float) -> None:
        if seconds > 0:
            self._sleep(seconds)

    @staticmethod
    def _http_post(url: str, body: dict, timeout: float) -> tuple[int, str]:
        data = json.dumps(body).encode('utf-8')
        request = urllib.request.Request(
            url, data=data, method='POST',
            headers={'Content-Type': 'application/json', 'Accept': 'application/json'},
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as resp:
                return resp.status, resp.read().decode('utf-8', 'replace')[:200]
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode('utf-8', 'replace')[:200] if exc.fp else ''
            return exc.code, detail
