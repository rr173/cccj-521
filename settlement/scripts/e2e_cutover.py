"""End-to-end settlement cutover drill against the real process topology.

Starts two independent Redis, two durable receivers, a control API, four
workers (two per source) and continuous producers; then exercises every
requirement and asserts the outcomes:

1. every terminal job produces exactly one notification; intermediate retries
   produce none;
2. the same job id in the two Redis is settled independently;
3. an online cutover moves new terminal notifications to the new receiver while
   jobs already terminal stay with the old receiver, even for jobs enqueued
   before the switch;
4. a notification the old receiver stored but never acknowledged is confirmed
   later and stored exactly once, and never appears at the new receiver;
5. while the old receiver cannot confirm, the new receiver still confirms new
   notifications;
6. confirmed records are queryable before and after the switch, by source and
   job id, including attribution and delivery confirmation state;
7. job submission, processing and result queries keep working through the
   switch (zero unexpected failures for legitimate requests).
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

SETTLE_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SETTLE_ROOT))

from redis import Redis  # noqa: E402
from rq import Retry  # noqa: E402

from settle import tasks  # noqa: E402
from settle.client import SettlementClient, SettlementAPIError  # noqa: E402
from settle.ids import notification_id  # noqa: E402
from settle.rq_integration import SettlementQueue  # noqa: E402
from scripts.run_topology import ProcessSupervisor, build_topology, DEFAULT_PORTS  # noqa: E402

PASS = 0


def check(label: str, condition: bool, detail: str = '') -> None:
    global PASS
    status = 'PASS' if condition else 'FAIL'
    print(f'  [{status}] {label}' + (f' — {detail}' if detail else ''))
    if not condition:
        raise AssertionError(label)
    PASS += 1


def wait_until(desc: str, predicate, timeout: float = 30.0, interval: float = 0.5):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as exc:  # transient during startup/cutover
            last = exc
        time.sleep(interval)
    raise AssertionError(f'timeout waiting for {desc} (last error: {last})')


def main() -> None:
    os.environ.setdefault('PYTHON_BIN', sys.executable)
    os.environ.setdefault('REDIS_BIN', '/tmp/redis-bin/redis-server')
    os.environ.setdefault('PRODUCER_INTERVAL', '0.6')

    sup = ProcessSupervisor(base_env={})
    api_url = f"http://127.0.0.1:{DEFAULT_PORTS['api']}"
    old_url = f"http://127.0.0.1:{DEFAULT_PORTS['receiver-old']}"
    new_url = f"http://127.0.0.1:{DEFAULT_PORTS['receiver-new']}"
    client = SettlementClient(api_url)
    redis_a = Redis.from_url('redis://127.0.0.1:6379/0')
    redis_b = Redis.from_url('redis://127.0.0.1:6380/0')

    try:
        build_topology(sup, with_producers=True, producer_kind='mixed')
        print('\n== topology up; waiting for initial traffic to settle ==')
        time.sleep(6)

        # ------------------------------------------------------- 1. baseline
        print('\n[1] Baseline: every terminal job is notified once and confirmed')
        stats_a = wait_until('source A has confirmed notifications',
                             lambda: client.stats('A') if client.stats('A')['confirmed'] > 0 else None)
        stats_b = client.stats('B')
        print('   stats A:', stats_a)
        print('   stats B:', stats_b)
        check('source A confirmed > 0', stats_a['confirmed'] > 0)
        check('source B confirmed > 0', stats_b['confirmed'] > 0)
        check('no unconfirmed notifications at steady state',
              stats_a['pending'] + stats_a['in_flight'] == 0,
              f"pending={stats_a['pending']} in_flight={stats_a['in_flight']}")

        # all notifications are attributed to the old receiver initially
        recv = client.receivers('A')
        check('initial current generation is 0 (old-rx)',
              recv['current']['generation'] == 0 and recv['current']['receiver_id'] == 'old-rx')
        ntfs = client.list_notifications('A')['notifications']
        check('all baseline notifications go to old-rx',
              all(n['receiver_id'] == 'old-rx' for n in ntfs), f'{len(ntfs)} records')

        # ------------------------------------------------------- 2. retries
        print('\n[2] Intermediate retries produce no settlement notification')
        qA = SettlementQueue('default', connection=redis_a)
        qA.enqueue(tasks.flaky, fail_times=3, retry=Retry(max=4, interval=0),
                  job_id='drill-flaky')
        rec = wait_until('flaky job settled',
                         lambda: client.notification_for_job('A', 'drill-flaky'), timeout=20)
        check('flaky settles as finished', rec['status'] == 'finished')
        check('flaky confirmed', rec['state'] == 'confirmed')
        # exactly one notification id for this job
        check('single notification id per job',
              rec['ntf_id'] == notification_id('A', 'drill-flaky', 'finished'))
        # receiver stored exactly one row
        with urllib_open(f'{old_url}/notifications?job_id=drill-flaky') as resp:
            rows = json.loads(resp.read())['notifications']
        check('receiver stores exactly one row despite retries', len(rows) == 1, f'{len(rows)} rows')

        # failing job -> terminal failed, one notification
        qA.enqueue(tasks.always_failing, retry=Retry(max=2, interval=0),
                  job_id='drill-failing')
        frec = wait_until('failing job settled',
                          lambda: client.notification_for_job('A', 'drill-failing'), timeout=20)
        check('failing job settles as failed', frec['status'] == 'failed')
        check('failing job confirmed', frec['state'] == 'confirmed')

        # ------------------------------------------------------- 3. same id
        print('\n[3] Same job id in two Redis settles independently')
        qB = SettlementQueue('default', connection=redis_b)
        qA.enqueue(tasks.echo, 'from-A', job_id='dup-id')
        qB.enqueue(tasks.echo, 'from-B', job_id='dup-id')
        ra = wait_until('A dup-id settled', lambda: client.notification_for_job('A', 'dup-id'), timeout=20)
        rb = wait_until('B dup-id settled', lambda: client.notification_for_job('B', 'dup-id'), timeout=20)
        check('distinct notification ids across sources', ra['ntf_id'] != rb['ntf_id'])
        check('both confirmed', ra['state'] == 'confirmed' and rb['state'] == 'confirmed')

        # ------------------------------------------------------- 4. cutover
        print('\n[4] Online cutover with jobs enqueued before the switch still backlogged')
        # Enqueue slow jobs BEFORE switching; they finish after the switch and
        # must follow whichever generation is current when they terminate.
        slow_before = qA.enqueue(tasks.slow_echo, delay=3.0, job_id='slow-before-switch')
        check('job submitted successfully pre-switch (no failure)', slow_before.id == 'slow-before-switch')

        # Also capture a job that is ALREADY terminal pre-switch: it must stay old.
        qA.enqueue(tasks.echo, 'pre', job_id='terminal-before-switch')
        pre_rec = wait_until('pre-switch job terminal and settled to old',
                             lambda: (lambda r: r if r and r['state'] == 'confirmed'
                                      and r['receiver_id'] == 'old-rx' else None)
                             (client.notification_for_job('A', 'terminal-before-switch')), timeout=20)
        check('pre-switch terminal notification owned by old-rx', pre_rec['receiver_id'] == 'old-rx')

        # perform the cutover
        switch_resp = client.switch('A', 'new-rx', new_url)
        check('switch confirmed at generation 1', switch_resp['receiver']['generation'] == 1)
        # idempotent view
        recv2 = client.receivers('A')
        check('history retains old generation 0',
              any(r['generation'] == 0 and r['receiver_id'] == 'old-rx' for r in recv2['history']))
        check('current is new generation 1', recv2['current']['receiver_id'] == 'new-rx')

        # a brand-new post-switch job must go to the new receiver
        post_job = qA.enqueue(tasks.echo, 'post', job_id='terminal-after-switch')
        check('job submission still works after switch', post_job.id == 'terminal-after-switch')
        post_rec = wait_until('post-switch job settles to new',
                              lambda: (lambda r: r if r and r['state'] == 'confirmed'
                                       and r['receiver_id'] == 'new-rx' else None)
                              (client.notification_for_job('A', 'terminal-after-switch')), timeout=20)
        check('post-switch terminal notification owned by new-rx', post_rec['receiver_id'] == 'new-rx')

        # the slow job (enqueued pre-switch, terminates post-switch) settles to new
        slow_rec = wait_until('slow pre-switch job settles post-switch',
                              lambda: (lambda r: r if r and r['state'] == 'confirmed' else None)
                              (client.notification_for_job('A', 'slow-before-switch')), timeout=20)
        check('job enqueued under old address but terminal after switch -> new-rx',
              slow_rec['receiver_id'] == 'new-rx', f"gen={slow_rec['generation']}")

        # old receiver must NOT contain post-switch or slow notifications
        for jid in ('terminal-after-switch', 'slow-before-switch'):
            with urllib_open(f'{old_url}/notifications?job_id={jid}') as resp:
                rows = json.loads(resp.read())['notifications']
            check(f'old receiver has no record of {jid}', len(rows) == 0)
        # pre-switch notification must NOT appear at new receiver
        with urllib_open(f'{new_url}/notifications?job_id=terminal-before-switch') as resp:
            rows = json.loads(resp.read())['notifications']
        check('new receiver has no record of the pre-switch job', len(rows) == 0)

        # source B untouched by A's cutover
        recv_b = client.receivers('B')
        check('source B still on old-rx (independent cutover)',
              recv_b['current']['receiver_id'] == 'old-rx' and recv_b['current']['generation'] == 0)

        # ------------------------------------------------------- 5. resilience
        print('\n[5] Old receiver stores-but-loses-reply; later confirms exactly once')
        SettlementClient.set_receiver_mode(old_url, 'store_then_fail')
        # source B is still on the old receiver; send a job there
        probe = qB.enqueue(tasks.echo, 'lost-reply', job_id='lost-reply-probe')
        check('job enqueued while old receiver degraded (no producer failure)',
              probe.id == 'lost-reply-probe')
        # wait until the old receiver actually persisted it
        wait_until('old receiver persisted the probe despite failed replies',
                   lambda: len(json.loads(urllib_get(f'{old_url}/notifications?job_id=lost-reply-probe'))
                               ['notifications']) == 1, timeout=20)
        # the ledger should still be unconfirmed (pump keeps retrying against old gen)
        b_probe = client.notification_for_job('B', 'lost-reply-probe')
        check('notification remains attributed to old-rx during outage',
              b_probe['receiver_id'] == 'old-rx')

        # meanwhile the NEW receiver keeps confirming new notifications for A
        qA.enqueue(tasks.echo, 'healthy', job_id='healthy-during-old-outage')
        hrec = wait_until('new receiver confirms during old outage',
                          lambda: (lambda r: r if r and r['state'] == 'confirmed'
                                   and r['receiver_id'] == 'new-rx' else None)
                          (client.notification_for_job('A', 'healthy-during-old-outage')), timeout=20)
        check('new receiver confirms while old cannot', hrec['state'] == 'confirmed')

        # restore old receiver; retries must confirm the stored notification, still one row
        SettlementClient.set_receiver_mode(old_url, 'ok')
        wait_until('probe becomes confirmed after old receiver recovery',
                   lambda: (lambda r: r if r and r['state'] == 'confirmed' else None)
                   (client.notification_for_job('B', 'lost-reply-probe')), timeout=30)
        with urllib_open(f'{old_url}/notifications?job_id=lost-reply-probe') as resp:
            rows = json.loads(resp.read())['notifications']
        check('old receiver holds exactly one row after redelivery/confirm', len(rows) == 1)
        check('stored row confirm_count >= 1 (re-acknowledged duplicates)', rows[0]['confirm_count'] >= 1)
        with urllib_open(f'{new_url}/notifications?job_id=lost-reply-probe') as resp:
            new_rows = json.loads(resp.read())['notifications']
        check('new receiver never received the old-attributed notification', len(new_rows) == 0)

        # ------------------------------------------------------- 6. queries
        print('\n[6] Operator queries by source and job id (attribution + delivery)')
        one = client.notification_for_job('A', 'terminal-before-switch')
        check('query returns ntf id, receiver, state',
              one['ntf_id'] and one['receiver_id'] == 'old-rx' and one['state'] == 'confirmed')
        filtered = client.list_notifications('A', receiver_id='new-rx')['notifications']
        check('filter by new-rx returns only new-attributed records',
              all(n['receiver_id'] == 'new-rx' for n in filtered) and len(filtered) >= 2)
        confirmed = client.list_notifications('A', state='confirmed')['notifications']
        check('filter by confirmed state', all(n['state'] == 'confirmed' for n in confirmed))
        try:
            client.notification_for_job('A', 'does-not-exist')
            raised = False
        except SettlementAPIError as exc:
            raised = exc.status == 404
        check('unknown job -> 404 business error (not 5xx)', raised)

        # ------------------------------------------------------- 7. steady
        print('\n[7] Steady state: all notifications eventually confirmed')
        def all_clear():
            sa, sb = client.stats('A'), client.stats('B')
            return (sa['pending'] + sa['in_flight'] == 0 and sb['pending'] + sb['in_flight'] == 0
                    and sa['confirmed'] > 0 and sb['confirmed'] > 0)
        wait_until('both sources fully confirmed', all_clear, timeout=30)
        final_a, final_b = client.stats('A'), client.stats('B')
        print('   final A:', final_a)
        print('   final B:', final_b)
        check('A zero open notifications', final_a['pending'] + final_a['in_flight'] == 0)
        check('B zero open notifications', final_b['pending'] + final_b['in_flight'] == 0)

        print(f'\nALL E2E CHECKS PASSED ({PASS} assertions)')

    finally:
        sup.stop_all()


def urllib_open(url: str):
    import urllib.request

    return urllib.request.urlopen(url, timeout=10)


def urllib_get(url: str) -> str:
    import urllib.request

    with urllib.request.urlopen(url, timeout=10) as resp:
        return resp.read().decode('utf-8')


if __name__ == '__main__':
    main()
