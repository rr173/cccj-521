import unittest

from settle.ids import notification_id
from settle.ledger import Ledger, NotificationState

from conftest_helpers import make_redis


def _terminal(ledger, job_id, status='finished', gen=0, receiver='old', url='http://old/', now=1000.0):
    return ledger.record_terminal(
        job_id=job_id, terminal_status=status, generation=gen, receiver_id=receiver,
        receiver_url=url, payload={'k': job_id}, terminal_at='t', now=now,
    )


class TestLedger(unittest.TestCase):
    def setUp(self):
        self.redis = make_redis()
        self.ledger = Ledger(self.redis, 'A')

    def test_create_is_idempotent_and_attribution_immutable(self):
        r1, created1 = _terminal(self.ledger, 'j1', now=1.0)
        r2, created2 = _terminal(self.ledger, 'j1', gen=5, receiver='new', url='http://new/', now=2.0)
        self.assertTrue(created1)
        self.assertFalse(created2)
        self.assertEqual(r1.ntf_id, r2.ntf_id)
        # attribution captured at first creation never changes
        self.assertEqual(r2.generation, 0)
        self.assertEqual(r2.receiver_id, 'old')
        self.assertEqual(r2.state, NotificationState.PENDING)

    def test_one_record_per_job_terminal_status(self):
        _terminal(self.ledger, 'j', 'finished')
        _terminal(self.ledger, 'j', 'failed')
        self.assertEqual(self.ledger.stats()['total'], 2)
        self.assertIsNotNone(self.ledger.find_by_job('j'))

    def test_lease_blocks_competing_claim_then_expires(self):
        _terminal(self.ledger, 'j1', now=1.0)
        _terminal(self.ledger, 'j2', now=1.0)
        first = self.ledger.claim_due('pump-1', lease_seconds=30, now=2.0)
        self.assertEqual(len(first), 2)
        self.assertTrue(all(r.state is NotificationState.IN_FLIGHT for r in first))
        # a second pump cannot grab live-leased notifications
        self.assertEqual(self.ledger.claim_due('pump-2', now=3.0), [])
        # after the lease expires, the second pump takes over
        taken = self.ledger.claim_due('pump-2', lease_seconds=30, now=33.0)
        self.assertEqual(len(taken), 2)
        self.assertEqual(taken[0].lease_owner, 'pump-2')

    def test_confirm_is_idempotent(self):
        rec, _ = _terminal(self.ledger, 'j1', now=1.0)
        claimed = self.ledger.claim_due('p', now=2.0)
        changed, state = self.ledger.confirm(claimed[0].ntf_id, now=3.0)
        self.assertTrue(changed)
        self.assertEqual(state, 'confirmed')
        changed2, state2 = self.ledger.confirm(claimed[0].ntf_id, now=4.0)
        self.assertFalse(changed2)
        self.assertEqual(state2, 'confirmed')
        # confirmed notifications leave the due index forever
        self.assertEqual(self.ledger.claim_due('p', now=999.0), [])

    def test_fail_reschedules_for_retry_and_then_confirms(self):
        rec, _ = _terminal(self.ledger, 'j1', now=1.0)
        claimed = self.ledger.claim_due('p', now=2.0)
        self.ledger.fail_delivery(claimed[0].ntf_id, error='HTTP 503',
                                  http_status='503', next_due=50.0, now=3.0)
        back = self.ledger.find_by_job('j1')
        self.assertEqual(back.state, NotificationState.PENDING)
        self.assertEqual(back.attempts, 1)
        # not claimable before backoff elapses
        self.assertEqual(self.ledger.claim_due('p', now=40.0), [])
        redelivered = self.ledger.claim_due('p', now=51.0)
        self.assertEqual(len(redelivered), 1)
        changed, _ = self.ledger.confirm(redelivered[0].ntf_id, now=52.0)
        self.assertTrue(changed)

    def test_queries_and_filters(self):
        _terminal(self.ledger, 'j1', 'finished', gen=0, receiver='old', now=1.0)
        _terminal(self.ledger, 'j2', 'failed', gen=1, receiver='new', now=2.0)
        self.assertEqual(len(self.ledger.list_notifications(receiver_id='old')), 1)
        self.assertEqual(len(self.ledger.list_notifications(receiver_id='new')), 1)
        self.assertEqual(len(self.ledger.list_notifications(state=NotificationState.PENDING)), 2)
        by_job = self.ledger.find_by_job('j2')
        self.assertEqual(by_job.status, 'failed')
        self.assertEqual(by_job.ntf_id, notification_id('A', 'j2', 'failed'))

    def test_sources_isolated(self):
        other = Ledger(make_redis(), 'B')
        _terminal(self.ledger, 'shared', now=1.0)
        _terminal(other, 'shared', now=1.0)
        self.assertNotEqual(
            self.ledger.find_by_job('shared').ntf_id,
            other.find_by_job('shared').ntf_id,
        )


if __name__ == '__main__':
    unittest.main()
