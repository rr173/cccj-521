"""Settlement receiver: durable, idempotent notification inbox.

Two receivers (old and new) each run one of these. Storage is SQLite in WAL
mode, keyed by the globally-unique notification id, so a redelivered
notification is recorded exactly once and can be re-confirmed any number of
times.

Failure simulation (for cutover/resilience drills) is controllable at runtime:

* ``ok``             – normal ingest and acknowledgement
* ``fail_no_store``  – reject with 503 before persisting (ordinary outage)
* ``store_then_fail``– persist first, then answer 503. This reproduces "the
  receiver recorded the notification but its reply never reached the sender".
  The next redelivery finds the existing row and acknowledges it as a
  duplicate, still exactly one stored record.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class ReceiverStore:
    SCHEMA = """
    CREATE TABLE IF NOT EXISTS notifications (
        ntf_id        TEXT PRIMARY KEY,
        source        TEXT NOT NULL,
        job_id        TEXT NOT NULL,
        status        TEXT NOT NULL,
        generation    INTEGER NOT NULL,
        receiver_id   TEXT NOT NULL,
        payload_json  TEXT NOT NULL,
        first_seen_at REAL NOT NULL,
        confirmed_at  REAL NOT NULL,
        confirm_count INTEGER NOT NULL DEFAULT 1
    );
    CREATE INDEX IF NOT EXISTS idx_notif_source_job ON notifications(source, job_id);
    """

    def __init__(self, path: str):
        self.path = path
        if path != ':memory:':
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute('PRAGMA journal_mode=WAL')
        self._conn.execute('PRAGMA synchronous=NORMAL')
        with self._lock:
            self._conn.executescript(self.SCHEMA)
            self._conn.commit()

    def ingest(self, notification: dict) -> tuple[dict, bool]:
        """Insert if new; otherwise count another confirmation. Returns (row, created)."""
        import time

        ntf_id = notification['ntf_id']
        now = time.time()
        with self._lock:
            existing = self._conn.execute(
                'SELECT * FROM notifications WHERE ntf_id = ?', (ntf_id,)
            ).fetchone()
            if existing is not None:
                self._conn.execute(
                    'UPDATE notifications SET confirm_count = confirm_count + 1, confirmed_at = ? '
                    'WHERE ntf_id = ?',
                    (now, ntf_id),
                )
                self._conn.commit()
                refreshed = self._conn.execute(
                    'SELECT * FROM notifications WHERE ntf_id = ?', (ntf_id,)
                ).fetchone()
                return dict(refreshed), False
            self._conn.execute(
                'INSERT INTO notifications (ntf_id, source, job_id, status, generation, receiver_id, '
                'payload_json, first_seen_at, confirmed_at, confirm_count) VALUES (?,?,?,?,?,?,?,?,?,1)',
                (
                    ntf_id,
                    notification['source'],
                    notification['job_id'],
                    notification['status'],
                    int(notification['generation']),
                    notification['receiver_id'],
                    json.dumps(notification.get('payload', {}), default=str),
                    now,
                    now,
                ),
            )
            self._conn.commit()
            row = self._conn.execute(
                'SELECT * FROM notifications WHERE ntf_id = ?', (ntf_id,)
            ).fetchone()
            return dict(row), True

    def get(self, ntf_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                'SELECT * FROM notifications WHERE ntf_id = ?', (ntf_id,)
            ).fetchone()
            return dict(row) if row else None

    def list(self, *, source: str | None = None, job_id: str | None = None) -> list[dict]:
        query = 'SELECT * FROM notifications WHERE 1=1'
        params: list = []
        if source is not None:
            query += ' AND source = ?'
            params.append(source)
        if job_id is not None:
            query += ' AND job_id = ?'
            params.append(job_id)
        query += ' ORDER BY first_seen_at'
        with self._lock:
            return [dict(r) for r in self._conn.execute(query, params).fetchall()]

    def count(self) -> int:
        with self._lock:
            return self._conn.execute('SELECT COUNT(*) AS c FROM notifications').fetchone()['c']

    def close(self) -> None:
        with self._lock:
            self._conn.close()


class _Handler(BaseHTTPRequestHandler):
    server_version = 'SettlementReceiver/1.0'

    def log_message(self, fmt, *args):  # quieter logging
        if getattr(self.server, 'verbose', False):
            super().log_message(fmt, *args)

    @property
    def store(self) -> ReceiverStore:
        return self.server.store  # type: ignore[attr-defined]

    def _send_json(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _read_json(self) -> dict:
        length = int(self.headers.get('Content-Length', 0))
        if not length:
            return {}
        return json.loads(self.rfile.read(length).decode('utf-8'))

    # ---------------------------------------------------------------- routes
    def do_GET(self) -> None:
        path = self.path.split('?', 1)[0]
        if path == '/health':
            self._send_json(200, {'ok': True, 'receiver_id': self.server.receiver_id,  # type: ignore[attr-defined]
                                  'stored': self.store.count()})
            return
        if path == '/notifications':
            query = self.path.split('?', 1)[1] if '?' in self.path else ''
            params = dict(pair.split('=', 1) for pair in query.split('&') if '=' in pair)
            rows = self.store.list(source=params.get('source'), job_id=params.get('job_id'))
            self._send_json(200, {'notifications': rows})
            return
        if path.startswith('/notifications/'):
            ntf_id = path.split('/', 2)[2]
            row = self.store.get(ntf_id)
            if row is None:
                self._send_json(404, {'error': 'not_found', 'ntf_id': ntf_id})
            else:
                self._send_json(200, row)
            return
        self._send_json(404, {'error': 'unknown_route', 'path': path})

    def do_POST(self) -> None:
        path = self.path.split('?', 1)[0]
        if path == '/control/mode':
            body = self._read_json()
            mode = body.get('mode')
            if mode not in ('ok', 'fail_no_store', 'store_then_fail'):
                self._send_json(400, {'error': 'bad_mode', 'mode': mode})
                return
            self.server.fail_mode = mode  # type: ignore[attr-defined]
            self._send_json(200, {'ok': True, 'fail_mode': mode})
            return

        if path == '/notifications':
            notification = self._read_json()
            if 'ntf_id' not in notification or 'job_id' not in notification:
                self._send_json(400, {'error': 'missing ntf_id/job_id'})
                return
            mode = getattr(self.server, 'fail_mode', 'ok')
            if mode == 'fail_no_store':
                self._send_json(503, {'error': 'receiver_unavailable', 'stored': False})
                return
            row, created = self.store.ingest(notification)
            if mode == 'store_then_fail':
                # Persisted, but the response is lost to the sender.
                self._send_json(503, {'error': 'reply_lost_after_store', 'stored': True})
                return
            self._send_json(200, {'ok': True, 'ntf_id': notification['ntf_id'],
                                  'duplicate': not created, 'stored': created})
            return

        if path.endswith('/reconfirm') and path.startswith('/notifications/'):
            ntf_id = path.split('/')[2]
            row = self.store.get(ntf_id)
            if row is None:
                self._send_json(404, {'error': 'not_found', 'ntf_id': ntf_id})
                return
            with self.store._lock:
                self.store._conn.execute(
                    'UPDATE notifications SET confirm_count = confirm_count + 1 WHERE ntf_id = ?',
                    (ntf_id,),
                )
                self.store._conn.commit()
            self._send_json(200, {'ok': True, 'ntf_id': ntf_id, 'duplicate': True})
            return

        self._send_json(404, {'error': 'unknown_route', 'path': path})


class ReceiverServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, host: str, port: int, receiver_id: str, db_path: str, verbose: bool = False):
        super().__init__((host, port), _Handler)
        self.receiver_id = receiver_id
        self.store = ReceiverStore(db_path)
        self.fail_mode = 'ok'
        self.verbose = verbose

    def stop(self) -> None:
        self.shutdown()
        self.server_close()
        self.store.close()
