"""RQ-integration tests: terminal-only settlement, retries, reconciliation.

These run a real ``SimpleWorker`` (in the unittest main thread, where RQ may
install signal handlers) against fakeredis.
"""

import unittest

from rq import Callback, Queue, Retry, SimpleWorker

from settle import settings, tasks
from settle.manager import SettlementManager, settle_failure, settle_success
from settle.rq_integration import Reconciler, SettlementQueue

from conftest_helpers import make_redis


class RQSettlementTestBase(unittest.TestCase):
    def setUp(self):
        settings.reset_registry()
        self.redis = make_redis()
        self.manager = SettlementManager(self.redis, 'A')
        self.manager.initialize('old-rx', 'http://receiver/')
        settings.register_manager(self.manager, default=True)
        self.queue = SettlementQueue('default', connection=self.redis)

    def _worker(self):
        return SimpleWorker([Queue('default', connection=self.redis)],
                            connection=self.redis)

    def _drain(self):
        worker = self._worker()
        worker.work(with_scheduler=False, burst=True)

    def tearDown(self):
        settings.reset_registry()


class TestTerminalOnlySettlement(RQSettlementTestBase):
    def test_success_produces_one_confirmed_notification(self):
        self.queue.enqueue(tasks.echo, 'x', job_id='ok-1')
        self._drain()
        rec = self.manager.notification_for_job('ok-1')
        self.assertIsNotNone(rec)
        self.assertEqual(rec.status, 'finished')
        self.assertEqual(rec.receiver_id, 'old-rx')

    def test_intermediate_retries_produce_no_notification_until_final_success(self):
        self.queue.enqueue(tasks.flaky, fail_times=3,
                                 retry=Retry(max=4, interval=0), job_id='flaky-1')
        self._drain()
        records = self.manager.list_notifications(job_id='flaky-1')
        self.assertEqual(len(records), 1, 'exactly one notification despite retries')
        self.assertEqual(records[0].status, 'finished')
        # the job actually retried
        self.assertGreaterEqual(self.queue.fetch_job('flaky-1').meta.get('attempt', 0), 4)

    def test_terminal_failure_after_retries_proceeds_to_failed_registry(self):
        self.queue.enqueue(tasks.always_failing, retry=Retry(max=2, interval=0),
                           job_id='fail-1')
        self._drain()
        rec = self.manager.notification_for_job('fail-1')
        self.assertIsNotNone(rec)
        self.assertEqual(rec.status, 'failed')

    def test_plain_queue_callbacks_also_gate_retries(self):
        # Even without SettlementQueue, attaching the callbacks directly must
        # suppress intermediate retry notifications.
        q = Queue('default', connection=self.redis)
        q.enqueue(tasks.flaky, fail_times=2, retry=Retry(max=3, interval=0),
                  on_success=Callback(settle_success),
                  on_failure=Callback(settle_failure), job_id='plain-1')
        self._drain()
        records = self.manager.list_notifications(job_id='plain-1')
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0].status, 'finished')

    def test_payload_carries_return_value_and_exception(self):
        self.queue.enqueue(tasks.echo, 'hello', job_id='payload-ok')
        self.queue.enqueue(tasks.always_failing, retry=Retry(max=1, interval=0),
                           job_id='payload-fail')
        self._drain()
        ok = self.manager.notification_for_job('payload-ok').payload
        self.assertEqual(ok['result']['args'], ['hello'])
        self.assertIsNone(ok['exc_info'])
        fail = self.manager.notification_for_job('payload-fail').payload
        self.assertIn('permanent business failure', fail['exc_info'])
        self.assertIsNone(fail['result'])


class TestReconciliation(RQSettlementTestBase):
    def test_retry_exhausted_terminal_failure_is_backfilled(self):
        # A job that returns Retry until RQ exhausts it ends FAILED with no
        # failure callback; the reconciler must create its notification.
        self.queue.enqueue(tasks.returns_retry_then_fail, job_id='exhaust-1')
        self._drain()
        # immediately after draining, no callback-based notification
        self.assertIsNone(self.manager.notification_for_job('exhaust-1'))
        result = self.manager.reconcile()
        self.assertEqual(result['created'], 1)
        rec = self.manager.notification_for_job('exhaust-1')
        self.assertEqual(rec.status, 'failed')
        # reconciling again is idempotent
        result2 = self.manager.reconcile()
        self.assertEqual(result2['created'], 0)
        self.assertEqual(len(self.manager.list_notifications(job_id='exhaust-1')), 1)

    def test_reconciler_thread_runs_without_duplicates(self):
        self.queue.enqueue(tasks.returns_retry_then_fail, job_id='exhaust-2')
        self._drain()
        rec = Reconciler(self.manager, interval=0.05)
        rec.start()
        import time
        deadline = time.time() + 3
        while time.time() < deadline:
            found = self.manager.notification_for_job('exhaust-2')
            if found:
                break
            time.sleep(0.05)
        rec.stop()
        self.assertIsNotNone(self.manager.notification_for_job('exhaust-2'))
        self.assertEqual(len(self.manager.list_notifications(job_id='exhaust-2')), 1)


class TestCutoverAttribution(RQSettlementTestBase):
    def test_notification_uses_generation_current_at_terminal_time(self):
        # terminal before switch -> old
        self.queue.enqueue(tasks.echo, 'pre', job_id='pre')
        self._drain()
        pre = self.manager.notification_for_job('pre')
        self.assertEqual(pre.generation, 0)

        # switch, then terminal -> new, even though nothing about jobs changed
        self.manager.switch_receiver('new-rx', 'http://new/')
        self.queue.enqueue(tasks.echo, 'post', job_id='post')
        self._drain()
        post = self.manager.notification_for_job('post')
        self.assertEqual(post.generation, 1)
        self.assertEqual(post.receiver_id, 'new-rx')

        # the pre-switch notification keeps its immutable old attribution
        self.assertEqual(self.manager.notification_for_job('pre').generation, 0)
        self.assertEqual(self.manager.notification_for_job('pre').receiver_id, 'old-rx')


if __name__ == '__main__':
    unittest.main()
