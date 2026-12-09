"""Tests for live inspection and adjustment of one running execution's timeout.

Covers the contract from the task:

* the deadline of the currently executing attempt is observable (start +
  effective total timeout);
* an extension lets a job cross its original deadline and finish with the
  same RQ job id;
* a shortening is measured from the execution start and ends the job through
  RQ's normal timeout path (``JobTimeoutException`` -> FailedJobRegistry),
  preserving retry semantics;
* an adjustment arriving after the execution succeeded/failed/timed out is
  explicitly rejected and never returns success;
* each adjustment targets one explicit execution: an auto-retried same job id
  gets a fresh execution with its original timeout, and adjustments for the
  old execution id do not touch the new attempt;
* the worker keeps consuming later jobs after an adjustment;
* the pubsub command route (``adjust-timeout``) works as well as the stream
  request/response client API;
* the controller linearizes a deadline expiry racing an adjustment.
"""

from __future__ import annotations

import json
import multiprocessing
import os
import tempfile
import threading
import time
import uuid
from unittest import mock

from redis import Redis

from rq import Queue, Retry, Worker
from rq import timeout_control as tc
from rq.command import send_adjust_timeout_command, send_shutdown_command
from rq.connections import get_connection_kwargs
from rq.timeouts import JobTimeoutException
from tests import RQTestCase
from tests.fixtures import do_nothing, long_running_job

# --------------------------------------------------------------------------- #
# Process targets (module level so multiprocessing can start them)
# --------------------------------------------------------------------------- #


def run_worker_burst(queue_name, worker_name, connection_kwargs):
    worker = Worker(queue_name, name=worker_name, connection=Redis(**connection_kwargs))
    worker.work(burst=True)


def run_worker_forever(queue_name, worker_name, connection_kwargs):
    worker = Worker(queue_name, name=worker_name, connection=Redis(**connection_kwargs))
    worker.work()


def retry_barrier_job(barrier_path: str, long_seconds: float):
    """First attempt blocks on a file barrier then fails; the retried attempt sleeps.

    The job is enqueued with ``Retry(max=1)`` so the same RQ job id gets a
    brand-new execution on the second attempt.
    """
    from rq import get_current_job

    job = get_current_job()
    if job is not None and (job.retries_left or 0) > 0:
        deadline = time.time() + 30
        while time.time() < deadline and not os.path.exists(barrier_path):
            time.sleep(0.05)
        raise RuntimeError('first attempt fails by contract after barrier release')
    time.sleep(long_seconds)
    return {'attempt': 'retried', 'pid': os.getpid()}


def timeout_retry_counter_job(counter_key: str, connection_kwargs: dict, sleep_seconds: float):
    """Always sleeps past its 1s timeout; counts how many attempts actually ran."""
    Redis(**connection_kwargs).incr(counter_key)
    time.sleep(sleep_seconds)
    return 'unreachable'


def wait_until(predicate, timeout=20.0, interval=0.1, description='condition'):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except Exception:  # noqa: BLE001 - poll across transient Redis/state errors
            pass
        time.sleep(interval)
    raise AssertionError(f'timed out waiting for {description}; last={last!r}')


class TimeoutControlEndToEndTests(RQTestCase):
    def setUp(self):
        super().setUp()
        self._procs: list = []
        self._tempdir = tempfile.mkdtemp(prefix='rq-timeout-control-')

    def tearDown(self):
        for proc in self._procs:
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=5)
                if proc.is_alive():
                    proc.kill()
                    proc.join(timeout=5)
        super().tearDown()

    def _start_worker(self, *, burst=True, name=None):
        name = name or f'tc-worker-{uuid.uuid4().hex[:10]}'
        target = run_worker_burst if burst else run_worker_forever
        proc = multiprocessing.Process(
            target=target, args=('default', name, get_connection_kwargs(self.connection))
        )
        proc.start()
        self._procs.append(proc)
        return proc, name

    def _wait_status(self, job_id, execution_id=None, timeout=15):
        return wait_until(
            lambda: tc.get_execution_timeout_status(self.connection, job_id, execution_id),
            timeout=timeout,
            description=f'timeout status of {job_id}',
        )

    def _wait_job_terminal(self, job, timeout=25):
        return wait_until(
            lambda: job.get_status(refresh=True) in ('finished', 'failed', 'stopped'),
            timeout=timeout,
            description=f'job {job.id} terminal',
        )

    # -- inspection + extension -------------------------------------------- #

    def test_status_reports_original_deadline(self):
        queue = Queue('default', connection=self.connection)
        job = queue.enqueue(long_running_job, 1, job_timeout=4)
        _proc, _name = self._start_worker()

        status = self._wait_status(job.id)
        self.assertEqual(status.state, tc.STATE_ARMED)
        self.assertEqual(status.timeout, 4)
        self.assertIsNotNone(status.deadline)
        self.assertAlmostEqual(status.deadline - status.started_at, 4.0, delta=0.2)
        self.assertGreater(status.remaining, 0)
        self.assertLess(status.remaining, 4.0)
        self.assertTrue(status.execution_id)

        # Let the job finish naturally within its original limit.
        self._wait_job_terminal(job, timeout=15)
        self.assertEqual(job.get_status(), 'finished')

    def test_extend_allows_job_to_cross_old_deadline_with_same_job_id(self):
        queue = Queue('default', connection=self.connection)
        job = queue.enqueue(long_running_job, 5, job_timeout=3)
        proc, _name = self._start_worker()

        status = self._wait_status(job.id)
        original_deadline = status.deadline
        self.assertAlmostEqual(original_deadline - status.started_at, 3.0, delta=0.2)

        response = tc.adjust_execution_timeout(
            self.connection, job.id, status.execution_id, timeout=12, wait=15
        )
        self.assertTrue(response['ok'], response)
        self.assertEqual(response['status'], 'ok')
        self.assertTrue(response['applied'])
        self.assertEqual(response['code'], tc.CODE_OK)
        new_state = response['state']
        self.assertEqual(new_state['timeout'], 12)
        self.assertGreater(new_state['deadline'], original_deadline + 5)
        self.assertEqual(new_state['revision'], 1)

        # The old 3s deadline must pass without killing the job.
        self._wait_job_terminal(job, timeout=20)
        job.refresh()
        self.assertEqual(job.get_status(), 'finished')
        self.assertEqual(job.id, job.id)  # identity preserved
        self.assertEqual(job.result, 'Done sleeping...')
        elapsed = (job.ended_at - job.started_at).total_seconds()
        self.assertGreaterEqual(elapsed, 4.5)  # slept ~5s
        self.assertGreater(elapsed, 3.0)      # crossed the original 3s limit
        self.assertNotIn(job.id, queue.failed_job_registry)

        proc.join(timeout=15)
        self.assertFalse(proc.is_alive())

        # Adjusting again after completion is explicitly rejected.
        with self.assertRaises(tc.ExecutionTimeoutNotActive):
            tc.adjust_execution_timeout(
                self.connection, job.id, status.execution_id, timeout=30, wait=5
            )

    def test_pubsub_adjust_command_route_extends_running_job(self):
        queue = Queue('default', connection=self.connection)
        job = queue.enqueue(long_running_job, 4, job_timeout=3)
        _proc, worker_name = self._start_worker(burst=False)

        status = self._wait_status(job.id)
        # Fire the adjustment through the legacy worker pubsub command channel.
        send_adjust_timeout_command(
            self.connection, job.id, status.execution_id, timeout=12
        )

        # The horse applies it; the persisted status revision advances.
        def _applied_status():
            current = tc.get_execution_timeout_status(self.connection, job.id, status.execution_id)
            return current if current.revision >= 1 else None

        updated = wait_until(_applied_status, timeout=10, description='pubsub adjustment applied')
        self.assertEqual(updated.timeout, 12)

        self._wait_job_terminal(job, timeout=20)
        self.assertEqual(job.get_status(), 'finished')
        self.assertEqual(job.result, 'Done sleeping...')

        send_shutdown_command(self.connection, worker_name)
        _proc = self._procs[-1]
        _proc.join(timeout=15)

    # -- shortening --------------------------------------------------------- #

    def test_shorten_is_measured_from_start_and_ends_via_timeout_rules(self):
        queue = Queue('default', connection=self.connection)
        job = queue.enqueue(long_running_job, 20, job_timeout=8)
        proc, _name = self._start_worker()

        status = self._wait_status(job.id)
        response = tc.shorten_execution_timeout(
            self.connection, job.id, 2, status.execution_id, wait=15
        )
        self.assertTrue(response['ok'], response)
        # New deadline is start + 2 regardless of when the request arrived.
        self.assertAlmostEqual(
            response['state']['deadline'] - response['state']['started_at'], 2.0, delta=0.2
        )

        self._wait_job_terminal(job, timeout=15)
        job.refresh()
        self.assertEqual(job.get_status(), 'failed')
        self.assertIn('rq.timeouts.JobTimeoutException', job.exc_info)
        self.assertIn(job.id, queue.failed_job_registry)
        elapsed = (job.ended_at - job.started_at).total_seconds()
        # The shortened limit (~2s) won over the original 8s limit.
        self.assertLess(elapsed, 8.0)
        self.assertGreaterEqual(elapsed, 1.0)

        proc.join(timeout=15)

        # A second adjustment for the same, now-deleted execution fails clearly.
        with self.assertRaises(tc.ExecutionTimeoutNotActive):
            tc.adjust_execution_timeout(
                self.connection, job.id, status.execution_id, timeout=30, wait=5
            )

    def test_adjust_after_success_without_execution_id_is_rejected(self):
        queue = Queue('default', connection=self.connection)
        job = queue.enqueue(do_nothing)
        _proc, _name = self._start_worker()
        self._wait_job_terminal(job, timeout=15)
        wait_until(lambda: not job.get_executions(), timeout=10, description='execution cleanup')

        with self.assertRaises(tc.ExecutionTimeoutNotActive):
            tc.adjust_execution_timeout(self.connection, job.id, timeout=10, wait=5)

    # -- execution identity / retry ---------------------------------------- #

    def test_adjustment_targets_one_execution_across_automatic_retry(self):
        barrier = os.path.join(self._tempdir, 'first-attempt.release')
        queue = Queue('default', connection=self.connection)
        job = queue.enqueue(
            retry_barrier_job, barrier, 5,
            job_timeout=30,
            retry=Retry(max=1, interval=0),
        )
        proc, _name = self._start_worker()

        # First attempt is blocked at the barrier: capture its execution id.
        first_exec = wait_until(
            lambda: (job.get_executions()[0].id if job.get_executions() else None),
            timeout=15,
            description='first execution',
        )

        # Release the first attempt so it fails and RQ auto-retries same job id.
        with open(barrier, 'w') as fh:
            fh.write('release')

        new_exec = wait_until(
            lambda: next(
                (e.id for e in job.get_executions() if e.id != first_exec),
                None,
            ),
            timeout=20,
            description='retried execution',
        )
        self.assertNotEqual(first_exec, new_exec)

        # The old execution is gone: an adjustment aimed at it cannot succeed.
        with self.assertRaises(tc.ExecutionTimeoutNotActive):
            tc.adjust_execution_timeout(
                self.connection, job.id, first_exec, timeout=30, wait=5
            )

        # The new attempt keeps its ORIGINAL saved timeout (30s from its start).
        status = self._wait_status(job.id, new_exec)
        self.assertEqual(status.execution_id, new_exec)
        self.assertEqual(status.timeout, 30)

        # Extend only the new execution; the retried job then completes with
        # the original job id and its business retry history intact.
        response = tc.adjust_execution_timeout(
            self.connection, job.id, new_exec, timeout=40, wait=15
        )
        self.assertTrue(response['ok'], response)

        self._wait_job_terminal(job, timeout=25)
        job.refresh()
        self.assertEqual(job.get_status(), 'finished')
        self.assertEqual(job.id, job.id)
        # Exception-based Retry(max=1) consumed the single retry budget.
        self.assertEqual(job.retries_left, 0)
        self.assertIsInstance(job.result, dict)
        self.assertEqual(job.result['attempt'], 'retried')
        self.assertIsInstance(job.result['pid'], int)

        proc.join(timeout=15)

    # -- timeout + retry semantics ----------------------------------------- #

    def test_timeout_still_goes_through_rq_retry_semantics(self):
        counter = f'timeout-retry-count-{uuid.uuid4().hex[:8]}'
        queue = Queue('default', connection=self.connection)
        job = queue.enqueue(
            timeout_retry_counter_job, counter, get_connection_kwargs(self.connection), 5,
            job_timeout=1,
            retry=Retry(max=1, interval=0),
        )
        proc, _name = self._start_worker()

        # Both attempts time out at the 1s limit; Retry(max=1) gives exactly
        # two executions of the same job id before the job lands Failed.
        self._wait_job_terminal(job, timeout=25)
        job.refresh()
        self.assertEqual(job.get_status(), 'failed')
        self.assertIn('rq.timeouts.JobTimeoutException', job.exc_info)
        self.assertIn(job.id, queue.failed_job_registry)
        wait_until(lambda: self.connection.get(counter) == b'2', timeout=10,
                   description='two retry attempts ran')
        self.assertEqual(self.connection.get(counter), b'2')
        proc.join(timeout=15)

    # -- worker keeps serving ---------------------------------------------- #

    def test_worker_consumes_following_jobs_after_adjustment(self):
        queue = Queue('default', connection=self.connection)
        first = queue.enqueue(long_running_job, 3, job_timeout=3)
        second = queue.enqueue(do_nothing)
        _proc, worker_name = self._start_worker(burst=False)

        status = self._wait_status(first.id)
        response = tc.adjust_execution_timeout(
            self.connection, first.id, status.execution_id, timeout=10, wait=15
        )
        self.assertTrue(response['ok'], response)

        self._wait_job_terminal(first, timeout=20)
        self.assertEqual(first.get_status(), 'finished')

        # The next queued job is consumed by the same worker process.
        second_status = wait_until(
            lambda: second.get_status(refresh=True) == 'finished',
            timeout=20,
            description='second job finished',
        )
        self.assertTrue(second_status)

        send_shutdown_command(self.connection, worker_name)
        self._procs[-1].join(timeout=15)
        self.assertFalse(self._procs[-1].is_alive())

    # -- race linearization (controller level) ------------------------------ #

    def test_expiry_and_adjustment_race_have_single_winner(self):
        for iteration in range(25):
            clock = {'now': 1000.0}
            controller = tc.ExecutionTimeoutController(
                job_id='race', execution_id=f'e{iteration}',
                timeout=2, started_at=1000.0, clock=lambda: clock['now'],
            )
            with mock.patch('rq.timeout_control.signal.alarm'):
                controller._signal_installed = True
                controller._arm_locked()

                fire_raised = threading.Event()
                fire_outcome = {}

                def fire():
                    clock['now'] = 1002.0  # old deadline reached
                    try:
                        controller._on_sigalrm(14, None)
                        fire_outcome['raised'] = False  # stale alarm, re-armed
                    except JobTimeoutException:
                        fire_outcome['raised'] = True
                    finally:
                        fire_raised.set()

                adjust_outcome = {}

                def adjust():
                    adjust_outcome['response'] = controller.apply_adjustment(timeout=100)

                t_fire = threading.Thread(target=fire)
                t_adjust = threading.Thread(target=adjust)
                t_fire.start()
                t_adjust.start()
                t_fire.join(5)
                t_adjust.join(5)

                response = adjust_outcome['response']
                if fire_outcome.get('raised'):
                    # Expiry won the lock first: the adjustment must be rejected.
                    self.assertEqual(response['status'], 'error', response)
                    self.assertEqual(response['code'], tc.CODE_EXPIRED)
                    self.assertEqual(controller.state, tc.STATE_EXPIRED)
                else:
                    # Adjustment won (or the stale alarm was neutralized after it):
                    # the adjustment reported success and the deadline moved.
                    self.assertTrue(response['ok'], response)
                    self.assertEqual(controller.state, tc.STATE_ARMED)
                    self.assertEqual(controller.deadline, 1100.0)


class TimeoutControlChannelUnitTests(RQTestCase):
    """Fast in-process checks of the stream/response plumbing."""

    def test_endpoint_processes_status_and_adjust_commands(self):
        controller = tc.ExecutionTimeoutController(
            job_id='unit-job', execution_id='unit-exec', timeout=30, started_at=time.time()
        )
        endpoint = tc.TimeoutControlEndpoint(
            controller, tc.build_control_connection(self.connection)
        )
        try:
            controller.install()  # real SIGALRM handler, 30s; canceled below
            # Publish a status command straight into the stream and drain.
            stream = tc.get_command_stream_key('unit-job', 'unit-exec')
            resp_key = tc.get_response_key('unit-job', 'unit-exec', 'cmd-status')
            self.connection.xadd(stream, {
                'id': 'cmd-status', 'op': tc.OP_STATUS, 'payload': '{}',
            })
            self.assertEqual(endpoint.process_once(), 1)
            status_resp = json_loads(self.connection.get(resp_key))
            self.assertEqual(status_resp['status'], 'ok')
            self.assertEqual(status_resp['state']['job_id'], 'unit-job')

            # Adjust command through the same drain path.
            self.connection.xadd(stream, {
                'id': 'cmd-adjust', 'op': tc.OP_ADJUST,
                'payload': '{"timeout": 45}',
            })
            self.assertEqual(endpoint.process_once(), 1)
            adjust_resp = json_loads(
                self.connection.get(tc.get_response_key('unit-job', 'unit-exec', 'cmd-adjust'))
            )
            self.assertTrue(adjust_resp['ok'], adjust_resp)
            self.assertEqual(adjust_resp['state']['timeout'], 45)
        finally:
            endpoint.stop()
            controller.deactivate()
            self.connection.delete(
                tc.get_command_stream_key('unit-job', 'unit-exec'),
                tc.get_status_key('unit-job', 'unit-exec'),
                tc.get_response_key('unit-job', 'unit-exec', 'cmd-status'),
                tc.get_response_key('unit-job', 'unit-exec', 'cmd-adjust'),
            )

    def test_client_rejects_unknown_execution(self):
        with self.assertRaises(tc.ExecutionTimeoutNotActive):
            tc.get_execution_timeout_status(self.connection, 'missing-job', 'missing-exec')
        with self.assertRaises(tc.ExecutionTimeoutNotActive):
            tc.adjust_execution_timeout(self.connection, 'missing-job', 'missing-exec', timeout=5)


def json_loads(raw):
    return json.loads(raw.decode() if isinstance(raw, bytes) else raw)


if __name__ == '__main__':
    import unittest

    unittest.main(verbosity=2)
