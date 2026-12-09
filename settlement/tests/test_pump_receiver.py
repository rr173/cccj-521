import unittest

from settle.ids import notification_id
from settle.ledger import Ledger, NotificationState
from settle.pump import DeliveryPump
from settle.receiver import ReceiverStore

from conftest_helpers import make_redis


class TestReceiverStore(unittest.TestCase):
    def setUp(self):
        self.store = ReceiverStore(':memory:')

    def _ntf(self, ntf_id, source='A', job_id='j', status='finished', gen=0, receiver='old'):
        return {'ntf_id': ntf_id, 'source': source, 'job_id': job_id, 'status': status,
                'generation': gen, 'receiver_id': receiver, 'payload': {}}

    def test_idempotent_ingest_and_reconfirm(self):
        nid = 'ntf-A-1'
        _, created = self.store.ingest(self._ntf(nid))
        self.assertTrue(created)
        row2, created2 = self.store.ingest(self._ntf(nid))
        self.assertFalse(created2)
        self.assertEqual(self.store.count(), 1)
        self.assertEqual(row2['confirm_count'], 2)

    def test_listing_filters(self):
        self.store.ingest(self._ntf('n1', source='A', job_id='x'))
        self.store.ingest(self._ntf('n2', source='B', job_id='x'))
        self.assertEqual(len(self.store.list(source='A')), 1)
        self.assertEqual(len(self.store.list(job_id='x')), 2)


class TestPump(unittest.TestCase):
    T0 = 1000.0  # fixed logical clock origin so injected claim times are consistent

    def setUp(self):
        self.ledger = Ledger(make_redis(), 'A')

    def _seed(self, job_id, *, receiver_id='old', url='http://old/', status='finished', gen=0):
        self.ledger.record_terminal(
            job_id=job_id, terminal_status=status, generation=gen, receiver_id=receiver_id,
            receiver_url=url, payload={'job_id': job_id}, terminal_at='t', now=self.T0,
        )
        return notification_id('A', job_id, status)

    def test_retries_until_confirmed_with_capped_backoff(self):
        flaky_id = self._seed('flaky-job')
        good_id = self._seed('good-job')
        attempts = {'flaky': 0}

        def transport(url, body, timeout):
            if body['ntf_id'] == flaky_id:
                attempts['flaky'] += 1
                if attempts['flaky'] <= 2:
                    return 503, 'temporarily down'
            return 200, 'ok'

        pump = DeliveryPump(self.ledger, owner='pump', poll_interval=0.01,
                            base_backoff=0.02, max_backoff=0.1,
                            transport=transport, sleep=lambda _s: None)
        now = self.T0 + 1.0
        for _ in range(100):
            pump.run_once(now=now)
            now += 0.5
            stats = self.ledger.stats()
            if stats['pending'] + stats['in_flight'] == 0:
                break
        stats = self.ledger.stats()
        self.assertEqual(stats['pending'] + stats['in_flight'], 0)
        self.assertEqual(stats['confirmed'], 2)
        flaky = self.ledger.get(flaky_id)
        good = self.ledger.get(good_id)
        self.assertEqual(flaky.attempts, 2)          # two 503s, then success
        self.assertEqual(good.attempts, 0)           # first-try success
        self.assertEqual(attempts['flaky'], 3)       # two failures + one confirmation

    def test_never_drops_notification_on_network_error(self):
        nid = self._seed('net-job')

        def transport(url, body, timeout):
            raise ConnectionError('connection refused')

        pump = DeliveryPump(self.ledger, owner='p', transport=transport, sleep=lambda _s: None)
        now = self.T0 + 1.0
        for _ in range(5):
            pump.run_once(now=now)
            now += 100.0  # always beyond backoff so it stays retryable
        rec = self.ledger.get(nid)
        self.assertEqual(rec.attempts, 5)
        self.assertIn(rec.state, (NotificationState.PENDING, NotificationState.IN_FLIGHT))
        # recover -> confirms
        pump._transport = lambda url, body, timeout: (200, 'ok')
        pump.run_once(now=now + 100)
        self.assertEqual(self.ledger.get(nid).state, NotificationState.CONFIRMED)

    def test_uses_attributed_receiver_url_even_after_later_cutover(self):
        seen = []

        def transport(url, body, timeout):
            seen.append((url, body['receiver_id'], body['generation']))
            return 200, 'ok'

        pump = DeliveryPump(self.ledger, owner='p', transport=transport, sleep=lambda _s: None)
        # attributed to generation 0 (old) even though a newer generation now exists
        self._seed('old-gen-job', receiver_id='old-rx', url='http://old-host:9000', gen=0)
        pump.run_once(now=self.T0 + 1.0)
        self.assertEqual(seen, [('http://old-host:9000/notifications', 'old-rx', 0)])

    def test_lease_takeover_after_crash(self):
        self._seed('stranded')
        # pump-1 claims but never finishes (simulated crash)
        claimed = self.ledger.claim_due('crashed-pump', lease_seconds=10, now=self.T0 + 1.0)
        self.assertEqual(len(claimed), 1)
        self.assertEqual(self.ledger.claim_due('healthy-pump', now=self.T0 + 2.0), [])
        recovered = self.ledger.claim_due('healthy-pump', lease_seconds=10, now=self.T0 + 12.0)
        self.assertEqual(len(recovered), 1)
        self.assertEqual(recovered[0].lease_owner, 'healthy-pump')


if __name__ == '__main__':
    unittest.main()
