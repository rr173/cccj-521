"""Operator-facing control-plane HTTP API.

One API process holds a :class:`~settle.manager.SettlementManager` per source
(each pointing at that source's own independent Redis). It exposes cutover,
receiver history and notification attribution/delivery queries. All expected
business errors return ``4xx`` with ``{error, code}``; only unexpected faults
are ``5xx``.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, is_dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from redis import Redis

from .ledger import NotificationState
from .manager import SettlementManager
from .switchboard import UnknownReceiverError

logger = logging.getLogger('settle.api')


def _json_default(obj):
    if is_dataclass(obj):
        return asdict(obj)
    if isinstance(obj, (set, tuple)):
        return list(obj)
    return str(obj)


class ControlAPI(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, host: str, port: int, managers: dict[str, SettlementManager], verbose: bool = False):
        super().__init__((host, port), _ControlHandler)
        self.managers = managers
        self.verbose = verbose

    def manager(self, source: str) -> SettlementManager:
        manager = self.managers.get(source)
        if manager is None:
            raise _APIError(404, 'unknown_source', f'no source registered as {source!r}')
        return manager


class _APIError(Exception):
    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


class _ControlHandler(BaseHTTPRequestHandler):
    server_version = 'SettlementControl/1.0'

    def log_message(self, fmt, *args):
        if getattr(self.server, 'verbose', False):
            super().log_message(fmt, *args)

    def _send(self, status: int, body: dict) -> None:
        data = json.dumps(body, default=_json_default).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _body(self) -> dict:
        length = int(self.headers.get('Content-Length', 0))
        if not length:
            return {}
        try:
            return json.loads(self.rfile.read(length).decode('utf-8'))
        except (ValueError, TypeError) as exc:
            raise _APIError(400, 'bad_json', f'request body is not valid JSON: {exc}')

    def _query(self) -> dict[str, str]:
        parsed = urlparse(self.path)
        return {k: v[0] for k, v in parse_qs(parsed.query).items()}

    # ------------------------------------------------------------------ GET
    def do_GET(self) -> None:
        try:
            path = urlparse(self.path).path
            parts = [p for p in path.split('/') if p]
            # /health
            if parts == ['health']:
                self._send(200, {'ok': True, 'sources': list(self.server.managers)})
                return
            # /sources
            if parts == ['sources']:
                self._send(200, {'sources': [self._source_summary(s, m) for s, m in self.server.managers.items()]})
                return
            if len(parts) >= 2 and parts[0] == 'sources':
                source = parts[1]
                manager = self.server.manager(source)
                rest = parts[2:]
                if rest == ['receivers']:
                    self._send(200, {'source': source, 'current': manager.current_receiver(),
                                     'history': manager.receiver_history()})
                    return
                if rest == ['stats']:
                    self._send(200, manager.stats())
                    return
                if rest == ['notifications']:
                    q = self._query()
                    state = NotificationState(q['state']) if q.get('state') else None
                    records = manager.list_notifications(state=state,
                                                          receiver_id=q.get('receiver_id'),
                                                          job_id=q.get('job_id'))
                    self._send(200, {'source': source, 'notifications': [r.to_dict() for r in records]})
                    return
                if len(rest) == 3 and rest[0] == 'notifications' and rest[1] == 'by-job':
                    record = manager.notification_for_job(rest[2])
                    if record is None:
                        raise _APIError(404, 'notification_not_found',
                                        f'no settlement notification for job {rest[2]!r} in source {source!r}')
                    self._send(200, record.to_dict())
                    return
                if len(rest) == 2 and rest[0] == 'notifications':
                    record = manager.ledger.get(rest[1])
                    self._send(200, record.to_dict())
                    return
            raise _APIError(404, 'unknown_route', f'no route for {path}')
        except _APIError as exc:
            self._send(exc.status, {'error': exc.message, 'code': exc.code})
        except (KeyError, ValueError) as exc:
            self._send(400, {'error': str(exc), 'code': 'bad_request'})
        except Exception:
            logger.exception('unexpected API failure')
            self._send(500, {'error': 'internal error', 'code': 'internal'})

    # ------------------------------------------------------------------ POST
    def do_POST(self) -> None:
        try:
            path = urlparse(self.path).path
            parts = [p for p in path.split('/') if p]
            if len(parts) == 3 and parts[0] == 'sources' and parts[2] == 'initialize':
                manager = self.server.manager(parts[1])
                body = self._body()
                self._require(body, ['receiver_id', 'base_url'])
                receiver = manager.initialize(body['receiver_id'], body['base_url'])
                self._send(200, {'source': parts[1], 'receiver': receiver})
                return
            if len(parts) == 3 and parts[0] == 'sources' and parts[2] == 'switch':
                manager = self.server.manager(parts[1])
                body = self._body()
                self._require(body, ['receiver_id', 'base_url'])
                receiver = manager.switch_receiver(body['receiver_id'], body['base_url'])
                self._send(200, {'source': parts[1], 'switched': True, 'receiver': receiver})
                return
            if len(parts) == 3 and parts[0] == 'sources' and parts[2] == 'reconcile':
                manager = self.server.manager(parts[1])
                self._send(200, {'source': parts[1], 'result': manager.reconcile()})
                return
            raise _APIError(404, 'unknown_route', f'no route for {path}')
        except _APIError as exc:
            self._send(exc.status, {'error': exc.message, 'code': exc.code})
        except UnknownReceiverError as exc:
            self._send(404, {'error': str(exc), 'code': 'unknown_receiver'})
        except (ValueError, KeyError) as exc:
            self._send(400, {'error': str(exc), 'code': 'bad_request'})
        except Exception:
            logger.exception('unexpected API failure')
            self._send(500, {'error': 'internal error', 'code': 'internal'})

    @staticmethod
    def _require(body: dict, fields: list[str]) -> None:
        missing = [f for f in fields if not body.get(f)]
        if missing:
            raise _APIError(400, 'missing_fields', f'missing required field(s): {", ".join(missing)}')

    @staticmethod
    def _source_summary(source: str, manager: SettlementManager) -> dict:
        current = manager.switchboard.current() if manager.switchboard.is_initialized else None
        return {'source': source, 'initialized': manager.switchboard.is_initialized,
                'current_generation': current.generation if current else None,
                'current_receiver': current.receiver_id if current else None}


def build_managers_from_env(redis_urls: dict[str, str], queue_name: str = 'default',
                            key_prefix: str = 'settle') -> dict[str, SettlementManager]:
    managers: dict[str, SettlementManager] = {}
    for source, url in sorted(redis_urls.items()):
        managers[source] = SettlementManager(Redis.from_url(url), source,
                                             queue_name=queue_name, key_prefix=key_prefix)
    return managers
