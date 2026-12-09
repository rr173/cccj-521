"""HTTP client for the settlement control API and for receiver test controls."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from urllib.parse import quote, urlencode


class SettlementAPIError(RuntimeError):
    def __init__(self, status: int, message: str):
        super().__init__(f'HTTP {status}: {message}')
        self.status = status
        self.message = message


class SettlementClient:
    def __init__(self, base_url: str, timeout: float = 10.0):
        self.base_url = base_url.rstrip('/')
        self.timeout = timeout

    # ------------------------------------------------------------- low level
    def _request(self, method: str, path: str, body: dict | None = None,
                 params: dict | None = None) -> dict:
        url = self.base_url + path
        if params:
            url += '?' + urlencode({k: v for k, v in params.items() if v is not None})
        data = None
        headers = {'Accept': 'application/json'}
        if body is not None:
            data = json.dumps(body).encode('utf-8')
            headers['Content-Type'] = 'application/json'
        request = urllib.request.Request(url, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode('utf-8'))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode('utf-8', 'replace')
            try:
                parsed = json.loads(detail)
                message = parsed.get('error', detail)
            except (ValueError, TypeError):
                message = detail
            raise SettlementAPIError(exc.code, message) from None

    # ------------------------------------------------------------- sources
    def initialize_source(self, source: str, receiver_id: str, base_url: str) -> dict:
        return self._request('POST', f'/sources/{quote(source)}/initialize',
                             {'receiver_id': receiver_id, 'base_url': base_url})

    def switch(self, source: str, receiver_id: str, base_url: str) -> dict:
        return self._request('POST', f'/sources/{quote(source)}/switch',
                             {'receiver_id': receiver_id, 'base_url': base_url})

    def receivers(self, source: str) -> dict:
        return self._request('GET', f'/sources/{quote(source)}/receivers')

    def stats(self, source: str) -> dict:
        return self._request('GET', f'/sources/{quote(source)}/stats')

    def reconcile(self, source: str) -> dict:
        return self._request('POST', f'/sources/{quote(source)}/reconcile')

    # ------------------------------------------------------------- notifications
    def notification_for_job(self, source: str, job_id: str) -> dict:
        return self._request('GET', f'/sources/{quote(source)}/notifications/by-job/{quote(job_id)}')

    def notification(self, source: str, ntf_id: str) -> dict:
        return self._request('GET', f'/sources/{quote(source)}/notifications/{quote(ntf_id)}')

    def list_notifications(self, source: str, *, state: str | None = None,
                           receiver_id: str | None = None, job_id: str | None = None) -> dict:
        return self._request('GET', f'/sources/{quote(source)}/notifications',
                             params={'state': state, 'receiver_id': receiver_id, 'job_id': job_id})

    # ------------------------------------------------------------- receiver test controls
    @staticmethod
    def set_receiver_mode(receiver_base_url: str, mode: str, timeout: float = 10.0) -> dict:
        """Switch a receiver's failure-simulation mode (drill support)."""
        request = urllib.request.Request(
            receiver_base_url.rstrip('/') + '/control/mode',
            data=json.dumps({'mode': mode}).encode('utf-8'),
            method='POST', headers={'Content-Type': 'application/json'},
        )
        with urllib.request.urlopen(request, timeout=timeout) as resp:
            return json.loads(resp.read().decode('utf-8'))
