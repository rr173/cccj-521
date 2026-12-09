"""Concurrency and control-plane API tests."""

import threading
import unittest

from settle.api import ControlAPI
from settle.client import SettlementClient, SettlementAPIError
from settle.ledger import NotificationState
from settle.manager import SettlementManager

from conftest_helpers import make_redis


class TestConcurrentPumps(unittest.TestCase):
    def setUp(self):
        self.redis = make_redis()
        self.manager = SettlementManager(self.redis, 'A')
        self.manager.initialize('old-rx', 'http://receiver/')

    def test_two_pumps_never_double_deliver(self):
        from settle.pump import DeliveryPump

        for i in range(40):
            self.manager.ledger.record_terminal(
                job_id=f'job-{i}', terminal_status='finished', generation=0,
                receiver_id='old-rx', receiver_url='http://receiver/',
                payload={'i': i}, terminal_at='t', now=1000.0,
            )

        delivered = []
        lock = threading.Lock()

        def transport(url, body, timeout):
            with lock:
                delivered.append(body['ntf_id'])
            return 200, 'ok'

        pumps = [
            DeliveryPump(self.manager.ledger, owner=f'pump-{n}', poll_interval=0.01,
                         lease_seconds=5.0, transport=transport, sleep=lambda _s: None)
            for n in range(3)
        ]
        now = 0.0
        for _ in range(60):
            now += 0.2
            for pump in pumps:
                pump.run_once(now=1000.0 + now)
            stats = self.manager.ledger.stats()
            if stats['pending'] + stats['in_flight'] == 0:
                break

        stats = self.manager.ledger.stats()
        self.assertEqual(stats['confirmed'], 40)
        self.assertEqual(stats['pending'] + stats['in_flight'], 0)
        # every notification delivered exactly once
        self.assertEqual(len(delivered), len(set(delivered)))
        self.assertEqual(len(delivered), 40)

    def test_crashed_pump_lease_is_reclaimed(self):
        from settle.pump import DeliveryPump

        for i in range(5):
            self.manager.ledger.record_terminal(
                job_id=f'j-{i}', terminal_status='finished', generation=0,
                receiver_id='old-rx', receiver_url='http://receiver/',
                payload={}, terminal_at='t', now=1000.0,
            )
        # pump-1 claims all five then "crashes" (leases held, no confirm/fail)
        self.manager.ledger.claim_due('crashed', lease_seconds=10.0, now=1001.0)
        self.assertEqual(self.manager.ledger.stats()['in_flight'], 5)

        delivered = []
        survivor = DeliveryPump(self.manager.ledger, owner='survivor', lease_seconds=10.0,
                                transport=lambda url, body, t: (delivered.append(body['ntf_id']) or (200, '')),
                                sleep=lambda _s: None)
        # cannot claim while the crashed pump's leases are live
        self.assertEqual(survivor.run_once(now=1002.0), 0)
        # after lease expiry the survivor reclaims and confirms all
        survivor.run_once(now=1012.0)
        self.assertEqual(len(delivered), 5)
        self.assertEqual(self.manager.ledger.stats()['confirmed'], 5)


class TestControlAPI(unittest.TestCase):
    def setUp(self):
        self.redis_a, self.redis_b = make_redis(), make_redis()
        managers = {
            'A': SettlementManager(self.redis_a, 'A'),
            'B': SettlementManager(self.redis_b, 'B'),
        }
        managers['A'].initialize('old-rx', 'http://old/')
        managers['B'].initialize('old-rx', 'http://old/')
        self.server = ControlAPI('127.0.0.1', 0, managers)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.client = SettlementClient(f'http://127.0.0.1:{self.port}')

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def test_health_and_sources(self):
        self.assertEqual(set(self.client._request('GET', '/health')['sources']), {'A', 'B'})

    def test_switch_and_query_attribution(self):
        # create a terminal notification on A
        mgr = SettlementManager(self.redis_a, 'A')
        mgr.ledger.record_terminal(job_id='j1', terminal_status='finished', generation=0,
                                   receiver_id='old-rx', receiver_url='http://old/',
                                   payload={}, terminal_at='t')
        rec = self.client.notification_for_job('A', 'j1')
        self.assertEqual(rec['receiver_id'], 'old-rx')
        self.assertEqual(rec['state'], NotificationState.PENDING.value)

        # cutover A
        switched = self.client.switch('A', 'new-rx', 'http://new/')
        self.assertEqual(switched['receiver']['generation'], 1)
        self.assertEqual(self.client.receivers('A')['current']['receiver_id'], 'new-rx')

        # B independent
        self.assertEqual(self.client.receivers('B')['current']['receiver_id'], 'old-rx')

        # filter + unknown
        self.assertEqual(len(self.client.list_notifications('A', receiver_id='old-rx')['notifications']), 1)
        with self.assertRaises(SettlementAPIError) as ctx:
            self.client.notification_for_job('A', 'nope')
        self.assertEqual(ctx.exception.status, 404)
        with self.assertRaises(SettlementAPIError) as ctx:
            self.client.stats('Z')
        self.assertEqual(ctx.exception.status, 404)

    def test_reconcile_endpoint(self):
        result = self.client.reconcile('A')
        self.assertIn('created', result['result'])

    def test_bad_switch_request_is_4xx(self):
        with self.assertRaises(SettlementAPIError) as ctx:
            self.client._request('POST', '/sources/A/switch', {'receiver_id': 'x'})
        self.assertEqual(ctx.exception.status, 400)


if __name__ == '__main__':
    unittest.main()
