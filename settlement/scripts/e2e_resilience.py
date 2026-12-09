"""Resilience drill: delivery reliability under pump/receiver failures.

Complements e2e_cutover.py by focusing on delivery guarantees rather than
attribution:

* a pump that claims notifications and then dies leaves leases that another
  pump reclaims after expiry, so nothing is stranded or double-confirmed;
* a fully-down receiver (fail_no_store) makes deliveries stay pending and keep
  retrying; on recovery every notification is confirmed exactly once;
* the receiver's explicit re-confirm endpoint re-acknowledges a stored
  notification without creating a second row;
* confirmed records remain queryable throughout.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.request
from pathlib import Path

SETTLE_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SETTLE_ROOT))

from settle.client import SettlementClient  # noqa: E402
from settle.rq_integration import SettlementQueue  # noqa: E402
from settle import tasks  # noqa: E402
from scripts.run_topology import ProcessSupervisor, build_topology, DEFAULT_PORTS  # noqa: E402

PASS = 0


def check(label, condition, detail=''):
    global PASS
    print(f"  [{'PASS' if condition else 'FAIL'}] {label}" + (f' — {detail}' if detail else ''))
    if not condition:
        raise AssertionError(label)
    PASS += 1


def http_get(url):
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read().decode())


def wait_until(desc, predicate, timeout=30.0, interval=0.5):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as exc:
            last = exc
        time.sleep(interval)
    raise AssertionError(f'timeout waiting for {desc} (last: {last})')


def main():
    os.environ.setdefault('PYTHON_BIN', sys.executable)
    os.environ.setdefault('REDIS_BIN', '/tmp/redis-bin/redis-server')
    os.environ.setdefault('PRODUCER_INTERVAL', '0.7')

    sup = ProcessSupervisor(base_env={})
    api_url = f"http://127.0.0.1:{DEFAULT_PORTS['api']}"
    old_url = f"http://127.0.0.1:{DEFAULT_PORTS['receiver-old']}"
    new_url = f"http://127.0.0.1:{DEFAULT_PORTS['receiver-new']}"
    client = SettlementClient(api_url)

    # Producers off: this drill submits a controlled, fixed job set itself.
    try:
        build_topology(sup, with_producers=False, producer_kind='echo')
        client.initialize_source('A', 'old-rx', old_url)
        client.initialize_source('B', 'old-rx', old_url)
        print('\n== topology ready (no producers) ==')

        import redis
        redis_a = redis.Redis.from_url('redis://127.0.0.1:6379/0')
        qA = SettlementQueue('default', connection=redis_a)

        # ------------------------------------------------ 1. full outage
        print('\n[1] Receiver fully down: notifications stay pending, then confirm on recovery')
        SettlementClient.set_receiver_mode(old_url, 'fail_no_store')
        ids = [f'outage-{i}' for i in range(6)]
        for jid in ids:
            qA.enqueue(tasks.echo, jid, job_id=jid)
        # workers still process jobs even though the receiver is down
        wait_until('all six notifications exist (jobs processed despite outage)',
                   lambda: all(client.notification_for_job('A', jid) for jid in ids)
                   if _safe_all(client, ids) else False, timeout=25)
        # give the pumps a few attempts; nothing can confirm
        time.sleep(4)
        stats = client.stats('A')
        check('no confirmations while receiver is down', stats['confirmed'] == 0,
              f"confirmed={stats['confirmed']}")
        check('notifications remain pending/in_flight (retriable, not dropped)',
              stats['pending'] + stats['in_flight'] == 6)
        # receiver stored nothing during fail_no_store
        rows = http_get(f'{old_url}/notifications')['notifications']
        check('receiver persisted nothing during hard outage', len(rows) == 0)

        # recover: every notification confirms, each exactly once
        SettlementClient.set_receiver_mode(old_url, 'ok')
        wait_until('all six confirm after recovery',
                   lambda: client.stats('A')['confirmed'] == 6, timeout=30)
        check('zero open notifications after recovery',
              client.stats('A')['pending'] + client.stats('A')['in_flight'] == 0)
        rows = http_get(f'{old_url}/notifications')['notifications']
        check('receiver holds exactly six rows', len(rows) == 6)
        check('all rows stored once', len({r['ntf_id'] for r in rows}) == 6)

        # ------------------------------------------------ 2. re-confirm
        print('\n[2] Explicit re-confirm re-acknowledges without a second row')
        target = rows[0]['ntf_id']
        req = urllib.request.Request(f'{old_url}/notifications/{target}/reconfirm',
                                     data=b'', method='POST')
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode())
        check('reconfirm reports duplicate', body.get('duplicate') is True)
        row = http_get(f'{old_url}/notifications/{target}')
        total_rows = len(http_get(f'{old_url}/notifications')['notifications'])
        check('reconfirm increments confirm_count but keeps one row',
              row['confirm_count'] >= 2 and total_rows == 6)

        # ------------------------------------------------ 3. pump crash
        print('\n[3] A dead pump is replaced: lease expiry lets surviving pumps finish delivery')
        # Stop BOTH source-A workers (which host the pumps), after enqueuing more jobs.
        SettlementClient.set_receiver_mode(old_url, 'store_then_fail')
        crash_ids = [f'crash-{i}' for i in range(4)]
        for jid in crash_ids:
            qA.enqueue(tasks.echo, jid, job_id=jid)
        wait_until('crash jobs recorded while replies are lost',
                   lambda: _safe_all(client, crash_ids), timeout=25)
        # Kill the A workers; their leases will expire without confirmation.
        for name in ('worker-a1', 'worker-a2'):
            sup.processes[name].terminate()
        time.sleep(2)
        mid = client.stats('A')
        check('terminated workers leave unconfirmed (in-flight/pending) notifications',
              mid['in_flight'] + mid['pending'] >= 4)
        # Restart one replacement worker (fresh pump) for source A.
        urls = 'A=redis://127.0.0.1:6379/0,B=redis://127.0.0.1:6380/0'
        sup.start_python('worker-a1-replacement', 'worker', {
            'SETTLE_REDIS_URLS': urls, 'STATION': 'A', 'WORKER_NAME': 'worker-A-replacement',
            'PUMP_POLL_INTERVAL': '0.3', 'RECONCILE_INTERVAL': '1.0',
            'DELIVERY_LEASE_SECONDS': '5'})
        # make the receiver healthy again so the replacement pump can confirm
        SettlementClient.set_receiver_mode(old_url, 'ok')
        wait_until('replacement pump confirms all crash jobs',
                   lambda: all(client.notification_for_job('A', jid)['state'] == 'confirmed'
                               for jid in crash_ids), timeout=40)
        final_rows = http_get(f'{old_url}/notifications')['notifications']
        crash_rows = [r for r in final_rows if r['job_id'].startswith('crash-')]
        check('each crash notification stored exactly once', len(crash_rows) == 4
              and len({r['ntf_id'] for r in crash_rows}) == 4)
        check('new receiver never saw source-A traffic',
              len(http_get(f'{new_url}/notifications')['notifications']) == 0)

        print(f'\nALL RESILIENCE CHECKS PASSED ({PASS} assertions)')
    finally:
        sup.stop_all()


def _safe_all(client, ids):
    try:
        return all(client.notification_for_job('A', jid) for jid in ids)
    except Exception:
        return False


if __name__ == '__main__':
    main()
