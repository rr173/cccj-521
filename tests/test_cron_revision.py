"""Tests for live revision and catch-up of fixed-interval cron plans.

Covers the behavior required for fixing a misconfigured plan inside a running
CronScheduler without a restart:

* interval plans follow a fixed grid anchored at the first delivery, and
  revising parameters never moves that grid;
* deliveries are recorded per scheduled time, so normal scheduling and
  catch-up requests can never deliver the same point twice;
* already-delivered points keep their original RQ job ID even when the job
  failed or its result expired;
* other plans keep delivering while a revision is applied, and revisions can
  be sent to a live scheduler process through the command channel.
"""

import json
import time
from datetime import datetime, timedelta, timezone
from multiprocessing import Process
from unittest.mock import patch

from redis import Redis

from rq import Queue, cron_command
from rq.cron import (
    CronJob,
    CronScheduler,
    RevisionResult,
    get_plan_runs,
    revise_running_job,
)
from rq.cron_scheduler_registry import get_keys
from rq.exceptions import SchedulerNotFound
from tests import RQTestCase
from tests.fixtures import do_nothing, say_hello


def run_scheduler_with_revisable_job(redis_connection_kwargs, scheduler_name):
    """Target for a live scheduler process: one 5-second interval plan."""
    scheduler = CronScheduler(connection=Redis(**redis_connection_kwargs), name=scheduler_name)
    scheduler.register(say_hello, 'default', args=('warehouse-A',), interval=5, name='inventory_pull')
    scheduler.start()


class TestIntervalGrid(RQTestCase):
    """Fixed grid anchored at the first delivery"""

    def setUp(self):
        super().setUp()
        self.t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    def _job(self, interval=60, name='plan'):
        return CronJob(func=say_hello, queue_name='default', interval=interval, name=name)

    def test_grid_points_are_anchored_at_first_delivery(self):
        job = self._job()
        # No anchor yet: no grid can be computed
        self.assertEqual(job.scheduled_points(self.t0, self.t0 + timedelta(minutes=5)), [])

        job.set_enqueue_time(self.t0)
        points = job.scheduled_points(self.t0, self.t0 + timedelta(minutes=5))
        self.assertEqual(
            points,
            [self.t0 + timedelta(seconds=60 * n) for n in range(6)],
        )

    def test_grid_window_is_inclusive_and_clamped_to_anchor(self):
        job = self._job(interval=100)
        job.set_enqueue_time(self.t0)

        # A window starting before the anchor does not invent pre-anchor points
        points = job.scheduled_points(self.t0 - timedelta(seconds=1000), self.t0 + timedelta(seconds=250))
        self.assertEqual(points, [self.t0, self.t0 + timedelta(seconds=100), self.t0 + timedelta(seconds=200)])

        # Both endpoints are inclusive
        points = job.scheduled_points(self.t0 + timedelta(seconds=100), self.t0 + timedelta(seconds=200))
        self.assertEqual(points, [self.t0 + timedelta(seconds=100), self.t0 + timedelta(seconds=200)])

        # Reversed window yields nothing
        self.assertEqual(
            job.scheduled_points(self.t0 + timedelta(seconds=200), self.t0 + timedelta(seconds=100)), []
        )

    def test_revision_does_not_move_the_grid(self):
        job = self._job(interval=60)
        job.set_enqueue_time(self.t0)
        original_points = job.scheduled_points(self.t0, self.t0 + timedelta(minutes=3))

        # Revise every delivery parameter; the grid stays identical
        job.revise_parameters(args=('warehouse-B',), queue_name='priority', job_timeout=99)
        self.assertEqual(job.scheduled_points(self.t0, self.t0 + timedelta(minutes=3)), original_points)
        self.assertEqual(job.first_enqueue_time, self.t0)
        self.assertEqual(job.args, ('warehouse-B',))
        self.assertEqual(job.queue_name, 'priority')
        self.assertEqual(job.job_options['job_timeout'], 99)

    def test_next_scheduled_point_follows_grid_not_wall_clock(self):
        job = self._job(interval=60)
        job.set_enqueue_time(self.t0)

        # Wall-clock drift (late delivery) doesn't shift the next grid point
        self.assertEqual(
            job.next_scheduled_point(self.t0 + timedelta(seconds=61)), self.t0 + timedelta(seconds=120)
        )
        self.assertEqual(job.next_scheduled_point(self.t0), self.t0 + timedelta(seconds=60))

    def test_cron_string_plans_have_no_grid(self):
        job = CronJob(func=say_hello, queue_name='default', cron='* * * * *', name='cronish')
        self.assertEqual(job.scheduled_points(self.t0, self.t0 + timedelta(minutes=5)), [])
        self.assertIsNone(job.next_scheduled_point(self.t0))


class TestRunLedger(RQTestCase):
    """Per-scheduled-time delivery records and reconciliation"""

    def test_delivery_records_scheduled_point_and_job_id(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        with patch('rq.cron.now', return_value=t0):
            scheduler = CronScheduler(connection=self.connection)
            job = scheduler.register(say_hello, 'default', args=('A',), interval=60, name='pull')
            scheduler.enqueue_jobs()

        runs = get_plan_runs('pull', self.connection)
        self.assertEqual(len(runs), 1)
        run = runs[0]
        self.assertEqual(run['scheduled_time'], t0)
        self.assertEqual(run['origin'], 'scheduled')
        self.assertTrue(run['job_id'])

        # The same point resolves to the recorded job ID directly
        self.assertEqual(job.get_job_id_for_point(self.connection, t0), run['job_id'])
        # An undelivered point resolves to None
        self.assertIsNone(job.get_job_id_for_point(self.connection, t0 + timedelta(seconds=60)))

    def test_normal_scheduling_delivers_earliest_missed_point_first(self):
        """Sleeping through several points fills the grid gap-free, one pass at a time"""
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        with patch('rq.cron.now', return_value=t0):
            scheduler = CronScheduler(connection=self.connection)
            job = scheduler.register(say_hello, 'default', interval=60, name='pull')
            scheduler.enqueue_jobs()
            self.assertEqual(job.first_enqueue_time, t0)

        # Wake up 200 seconds later: t0+60, t0+120, t0+180 are all due
        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=200)):
            delivered = scheduler.enqueue_jobs()
        self.assertEqual(len(delivered), 1)
        runs = get_plan_runs('pull', self.connection)
        self.assertEqual([r['scheduled_time'] for r in runs], [t0, t0 + timedelta(seconds=60)])

        # Next passes pick up the remaining points in order
        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=201)):
            scheduler.enqueue_jobs()
        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=202)):
            scheduler.enqueue_jobs()
        runs = get_plan_runs('pull', self.connection)
        self.assertEqual(
            [r['scheduled_time'] for r in runs],
            [t0, t0 + timedelta(seconds=60), t0 + timedelta(seconds=120), t0 + timedelta(seconds=180)],
        )

    def test_point_is_never_delivered_twice(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        with patch('rq.cron.now', return_value=t0):
            scheduler = CronScheduler(connection=self.connection)
            job = scheduler.register(say_hello, 'default', interval=60, name='pull')
            scheduler.enqueue_jobs()

        # Repeated delivery attempts for the same point return None, no new job
        self.assertIsNone(job.deliver_for_point(self.connection, t0))
        self.assertIsNone(job.deliver_for_point(self.connection, t0))
        self.assertEqual(len(get_plan_runs('pull', self.connection)), 1)


class TestReviseParameters(RQTestCase):
    """Applying new parameters to a plan in place"""

    def _scheduler_with_plan(self, t0, **kwargs):
        with patch('rq.cron.now', return_value=t0):
            scheduler = CronScheduler(connection=self.connection)
            job = scheduler.register(say_hello, 'default', interval=60, name='pull', **kwargs)
            scheduler.enqueue_jobs()
        return scheduler, job

    def test_revise_changes_only_supplied_parameters(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, job = self._scheduler_with_plan(t0, args=('A',), kwargs={'k': 1}, job_timeout=30)

        scheduler.revise_job('pull', args=('B',))
        self.assertEqual(job.args, ('B',))
        # Unsupplied parameters are preserved
        self.assertEqual(job.kwargs, {'k': 1})
        self.assertEqual(job.job_options['job_timeout'], 30)

    def test_revise_kwargs_and_job_options(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, job = self._scheduler_with_plan(t0, kwargs={'wh': 1}, job_timeout=30, meta={'a': 1})

        scheduler.revise_job('pull', kwargs={'wh': 2}, meta={'a': 2}, ttl=120)
        self.assertEqual(job.kwargs, {'wh': 2})
        self.assertEqual(job.job_options['meta'], {'a': 2})
        self.assertEqual(job.job_options['ttl'], 120)
        self.assertEqual(job.job_options['job_timeout'], 30)

        # Passing None removes an optional job option
        scheduler.revise_job('pull', ttl=None)
        self.assertNotIn('ttl', job.job_options)

    def test_revise_rejects_unknown_and_identity_changes(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, _ = self._scheduler_with_plan(t0)

        with self.assertRaises(ValueError):
            scheduler.revise_job('pull', interval=10)
        with self.assertRaises(ValueError):
            scheduler.revise_job('pull', bogus_option=1)
        with self.assertRaises(ValueError):
            scheduler.revise_job('pull', queue_name='')

    def test_revise_unknown_plan(self):
        scheduler = CronScheduler(connection=self.connection)
        with self.assertRaises(KeyError):
            scheduler.revise_job('missing', args=('x',))

    def test_revise_cron_string_plan_rejected(self):
        scheduler = CronScheduler(connection=self.connection)
        scheduler.register(say_hello, 'default', cron='* * * * *', name='cronish')
        with self.assertRaises(ValueError):
            scheduler.revise_job('cronish', args=('x',))

    def test_ambiguous_plan_name_rejected(self):
        scheduler = CronScheduler(connection=self.connection)
        scheduler.register(say_hello, 'default', interval=60)  # default name = func name
        scheduler.register(say_hello, 'default', interval=120)
        with self.assertRaises(ValueError):
            scheduler.revise_job('tests.fixtures.say_hello', args=('x',))

    def test_post_revision_deliveries_use_new_parameters(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, job = self._scheduler_with_plan(t0, args=('warehouse-A',))

        # First delivery used the old parameters
        first_run = get_plan_runs('pull', self.connection)[0]
        first_job = Queue('default', connection=self.connection).fetch_job(first_run['job_id'])
        self.assertEqual(first_job.args, ('warehouse-A',))

        scheduler.revise_job('pull', args=('warehouse-B',))

        # The next scheduled delivery uses the new parameters
        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=61)):
            scheduler.enqueue_jobs()
        runs = get_plan_runs('pull', self.connection)
        second_job = Queue('default', connection=self.connection).fetch_job(runs[-1]['job_id'])
        self.assertEqual(second_job.args, ('warehouse-B',))

    def test_revision_persists_to_redis(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, _ = self._scheduler_with_plan(t0, args=('A',))
        scheduler.revise_job('pull', args=('B',))

        fetched = CronScheduler.fetch(scheduler.name, self.connection)
        fetched_job = fetched.get_jobs()[0]
        self.assertEqual(fetched_job.args, ('B',))
        # The anchor survives the round trip
        self.assertEqual(fetched_job.first_enqueue_time, t0)


class TestCatchUp(RQTestCase):
    """Backfilling overdue, undelivered grid points with revised parameters"""

    def _plan_with_history(self, t0, interval=60, args=('A',)):
        scheduler = CronScheduler(connection=self.connection, name='sched')
        with patch('rq.cron.now', return_value=t0):
            job = scheduler.register(say_hello, 'default', args=args, interval=interval, name='pull')
            scheduler.enqueue_jobs()
        return scheduler, job

    def test_catch_up_delivers_only_undelivered_points_in_window(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, job = self._plan_with_history(t0)

        # Simulate the plan missing t0+60 and t0+120; request them at t0+180
        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=180)):
            result = scheduler.revise_job(
                'pull',
                args=('B',),
                start=t0 + timedelta(seconds=60),
                end=t0 + timedelta(seconds=120),
            )

        self.assertIsInstance(result, RevisionResult)
        backfilled = [t0 + timedelta(seconds=60), t0 + timedelta(seconds=120)]
        self.assertEqual(result.backfilled, backfilled)
        self.assertEqual(sorted(result.deliveries), backfilled)
        self.assertEqual(result.skipped, [])

        # Backfilled jobs carry the new parameters
        queue = Queue('default', connection=self.connection)
        for point in backfilled:
            job_id = job.get_job_id_for_point(self.connection, point)
            self.assertEqual(queue.fetch_job(job_id).args, ('B',))
            detail = job._read_run_detail(self.connection, point)
            self.assertEqual(detail['origin'], 'catch_up')

    def test_already_delivered_points_keep_original_job_id(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, job = self._plan_with_history(t0)
        original_t0_job_id = job.get_job_id_for_point(self.connection, t0)

        # Window includes the already-delivered anchor point
        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=120)):
            result = scheduler.revise_job(
                'pull',
                args=('B',),
                start=t0,
                end=t0 + timedelta(seconds=120),
            )

        # The anchor was skipped and its original job ID preserved
        self.assertIn(t0, result.skipped)
        self.assertEqual(result.deliveries[t0], original_t0_job_id)
        self.assertEqual(job.get_job_id_for_point(self.connection, t0), original_t0_job_id)
        self.assertEqual(len(get_plan_runs('pull', self.connection)), 3)  # t0, t0+60, t0+120

    def test_failed_and_expired_jobs_are_still_skipped(self):
        """A previous delivery counts even if the job failed or its result expired"""
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, job = self._plan_with_history(t0)
        original_job_id = job.get_job_id_for_point(self.connection, t0)

        # Drop the RQ job key entirely (result/TTL expiry), but keep the ledger
        self.connection.delete(f'rq:job:{original_job_id}')
        self.assertIsNone(Queue('default', connection=self.connection).fetch_job(original_job_id))

        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=60)):
            result = scheduler.revise_job('pull', args=('B',), start=t0, end=t0 + timedelta(seconds=60))

        self.assertEqual(result.deliveries[t0], original_job_id)
        self.assertIn(t0, result.skipped)
        # The missing job was not re-created
        self.assertIsNone(Queue('default', connection=self.connection).fetch_job(original_job_id))

    def test_repeated_catch_up_is_idempotent(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, _ = self._plan_with_history(t0)
        window_start = t0 + timedelta(seconds=60)
        window_end = t0 + timedelta(seconds=120)

        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=180)):
            first = scheduler.revise_job('pull', args=('B',), start=window_start, end=window_end)
        first_ids = dict(first.deliveries)

        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=181)):
            second = scheduler.revise_job('pull', args=('C',), start=window_start, end=window_end)

        # No new deliveries: every point is skipped, job IDs unchanged
        self.assertEqual(second.backfilled, [])
        self.assertEqual(set(second.skipped), set(first.deliveries))
        self.assertEqual(second.deliveries, first_ids)
        self.assertEqual(len(get_plan_runs('pull', self.connection)), 3)

    def test_catch_up_overlapping_normal_scheduling_delivers_once(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, job = self._plan_with_history(t0)
        point = t0 + timedelta(seconds=60)

        # Normal scheduling delivers the due point first
        with patch('rq.cron.now', return_value=point):
            scheduler.enqueue_jobs()
        normal_job_id = job.get_job_id_for_point(self.connection, point)
        self.assertTrue(normal_job_id)

        # A catch-up request covering the same point must not deliver it again
        with patch('rq.cron.now', return_value=point):
            result = scheduler.revise_job('pull', args=('B',), start=point, end=point)

        self.assertEqual(result.backfilled, [])
        self.assertEqual(result.deliveries[point], normal_job_id)
        self.assertEqual(job.get_job_id_for_point(self.connection, point), normal_job_id)

    def test_points_outside_window_are_not_backfilled(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, job = self._plan_with_history(t0)

        # Only request t0+60; t0+120 and t0+180 are also missed but out of range
        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=200)):
            result = scheduler.revise_job(
                'pull',
                args=('B',),
                start=t0 + timedelta(seconds=60),
                end=t0 + timedelta(seconds=60),
            )
        self.assertEqual(result.backfilled, [t0 + timedelta(seconds=60)])
        delivered = {run['scheduled_time'] for run in get_plan_runs('pull', self.connection)}
        self.assertNotIn(t0 + timedelta(seconds=120), delivered)
        self.assertNotIn(t0 + timedelta(seconds=180), delivered)

    def test_future_window_end_is_clamped_to_now(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, _ = self._plan_with_history(t0)

        # End 10 minutes in the future; only currently-due points are delivered
        now = t0 + timedelta(seconds=120)
        with patch('rq.cron.now', return_value=now):
            result = scheduler.revise_job(
                'pull',
                args=('B',),
                start=t0 + timedelta(seconds=60),
                end=t0 + timedelta(seconds=600),
            )
        self.assertEqual(
            sorted(result.backfilled),
            [t0 + timedelta(seconds=60), t0 + timedelta(seconds=120)],
        )

    def test_future_window_start_rejected(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, _ = self._plan_with_history(t0)
        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=60)):
            with self.assertRaises(ValueError):
                scheduler.revise_job(
                    'pull',
                    args=('B',),
                    start=t0 + timedelta(seconds=300),
                    end=t0 + timedelta(seconds=600),
                )

    def test_catch_up_before_first_delivery_rejected(self):
        scheduler = CronScheduler(connection=self.connection)
        scheduler.register(say_hello, 'default', interval=60, name='fresh')
        with self.assertRaises(ValueError):
            scheduler.revise_job(
                'fresh',
                args=('B',),
                start=datetime(2026, 1, 1, tzinfo=timezone.utc),
                end=datetime(2026, 1, 1, 12, 1, tzinfo=timezone.utc),
            )


class TestOtherPlansUnaffected(RQTestCase):
    """Revising one plan must not stop the others"""

    def test_other_plans_keep_delivering_during_revision(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        with patch('rq.cron.now', return_value=t0):
            scheduler = CronScheduler(connection=self.connection)
            target = scheduler.register(say_hello, 'default', args=('A',), interval=60, name='target')
            other = scheduler.register(do_nothing, 'default', interval=30, name='other')
            scheduler.enqueue_jobs()

        # Revise the target with a catch-up window
        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=90)):
            scheduler.revise_job(
                'target',
                args=('B',),
                start=t0 + timedelta(seconds=60),
                end=t0 + timedelta(seconds=60),
            )
            # The unrelated plan still gets delivered in the same scheduler passes.
            # Each pass delivers one plan's earliest outstanding point, so run a
            # couple of passes to drain the other plan's missed grid points.
            scheduler.enqueue_jobs()
            scheduler.enqueue_jobs()
            scheduler.enqueue_jobs()

        other_points = {run['scheduled_time'] for run in get_plan_runs('other', self.connection)}
        self.assertIn(t0, other_points)
        self.assertIn(t0 + timedelta(seconds=30), other_points)
        self.assertIn(t0 + timedelta(seconds=60), other_points)

        # The other plan's parameters are untouched
        self.assertEqual(other.args, ())
        self.assertEqual(target.args, ('B',))


class TestCommandChannel(RQTestCase):
    """Cross-process revision through the Redis command channel"""

    def _live_scheduler(self, t0):
        with patch('rq.cron.now', return_value=t0):
            scheduler = CronScheduler(connection=self.connection, name='sched')
            job = scheduler.register(say_hello, 'default', args=('A',), interval=60, name='pull')
            scheduler.enqueue_jobs()
            scheduler.register_birth()
        return scheduler, job

    def test_publish_requires_live_scheduler(self):
        with self.assertRaises(SchedulerNotFound):
            revise_running_job(
                self.connection,
                'ghost-scheduler',
                'pull',
                parameters={'args': ('B',)},
            )

    def test_command_applied_by_process_commands(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, job = self._live_scheduler(t0)
        stream_key = cron_command.get_command_stream_key('sched')

        # An external process writes a revision command to the stream
        self.connection.xadd(
            stream_key,
            {
                'id': 'cmd-1',
                'type': 'revise_job',
                'payload': json.dumps(
                    {
                        'name': 'pull',
                        'parameters': {'args': ('B',)},
                        'window': {
                            'start': (t0 + timedelta(seconds=60)).strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                            'end': (t0 + timedelta(seconds=120)).strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                        },
                    }
                ),
                'published_at': t0.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
            },
        )

        # The scheduler's main loop polls and applies it
        with patch('rq.cron.now', return_value=t0 + timedelta(seconds=120)):
            scheduler.process_commands()

        response = json.loads(self.connection.get(cron_command.get_command_response_key('sched', 'cmd-1')))
        self.assertEqual(response['status'], 'ok')
        self.assertEqual(job.args, ('B',))
        # The catch-up window produced two additional per-point deliveries
        runs = get_plan_runs('pull', self.connection)
        self.assertEqual(len(runs), 3)
        expected_keys = {
            (t0 + timedelta(seconds=60)).strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
            (t0 + timedelta(seconds=120)).strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
        }
        self.assertEqual(set(response['result']['deliveries']), expected_keys)

        # A second poll finds no new commands (stream position advanced)
        scheduler.process_commands()

    def test_republish_with_same_command_id_is_idempotent(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, job = self._live_scheduler(t0)
        stream_key = cron_command.get_command_stream_key('sched')
        entry = {
            'id': 'fixed-id',
            'type': 'revise_job',
            'payload': json.dumps({'name': 'pull', 'parameters': {'args': ('B',)}, 'window': {}}),
            'published_at': t0.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
        }

        # First command is processed and acknowledged
        self.connection.xadd(stream_key, entry)
        scheduler.process_commands()
        self.assertEqual(job.args, ('B',))
        response_key = cron_command.get_command_response_key('sched', 'fixed-id')
        first = json.loads(self.connection.get(response_key))
        self.assertEqual(first['status'], 'ok')
        entries_after_first = self.connection.xlen(stream_key)

        # The blocking helper called with the same command id finds the existing
        # acknowledgement immediately and does not enqueue another stream entry
        repeated = cron_command.publish_command(
            self.connection,
            'sched',
            'revise_job',
            {'name': 'pull', 'parameters': {'args': ('B',)}, 'window': {}},
            command_id='fixed-id',
            timeout=5,
            check_scheduler=False,
        )
        self.assertEqual(repeated['status'], 'ok')
        self.assertEqual(self.connection.xlen(stream_key), entries_after_first)

    def test_unknown_command_type_is_acknowledged_as_error(self):
        t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        scheduler, _ = self._live_scheduler(t0)
        stream_key = cron_command.get_command_stream_key('sched')
        self.connection.xadd(
            stream_key,
            {
                'id': 'bad-cmd',
                'type': 'explode',
                'payload': json.dumps({}),
                'published_at': t0.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
            },
        )
        scheduler.process_commands()

        response_key = cron_command.get_command_response_key('sched', 'bad-cmd')
        response = json.loads(self.connection.get(response_key))
        self.assertEqual(response['status'], 'error')
        self.assertIn('Unknown command type', response['error'])

    def test_live_scheduler_process_applies_revision(self):
        """End-to-end: a real scheduler process picks up a published revision"""
        from rq.connections import get_connection_kwargs

        t0 = datetime.now(timezone.utc)
        scheduler_name = f'e2e-scheduler-{t0.strftime("%H%M%S%f")}'
        conn_kwargs = get_connection_kwargs(self.connection)
        process = Process(
            target=run_scheduler_with_revisable_job,
            args=(conn_kwargs, scheduler_name),
        )
        process.start()

        try:
            # Wait for the scheduler to register and deliver its first run
            deadline = t0 + timedelta(seconds=10)
            while datetime.now(timezone.utc) < deadline:
                if scheduler_name in get_keys(self.connection) and get_plan_runs(
                    'inventory_pull', self.connection
                ):
                    break
                time.sleep(0.1)
            self.assertTrue(get_plan_runs('inventory_pull', self.connection))

            first_job_id = get_plan_runs('inventory_pull', self.connection)[0]['job_id']
            first_job = Queue('default', connection=self.connection).fetch_job(first_job_id)
            self.assertEqual(first_job.args, ('warehouse-A',))

            # Revise the warehouse argument on the running process
            response = revise_running_job(
                self.connection,
                scheduler_name,
                'inventory_pull',
                parameters={'args': ('warehouse-B',)},
                timeout=10,
            )
            self.assertEqual(response['status'], 'ok')

            # The live scheduler's persisted state now carries the new argument
            fetched = CronScheduler.fetch(scheduler_name, self.connection)
            self.assertEqual(fetched.get_jobs()[0].args, ('warehouse-B',))
        finally:
            process.terminate()
            process.join(timeout=5)
            self.connection.delete(cron_command.get_command_stream_key(scheduler_name))
