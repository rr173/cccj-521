"""CLI tests for inspecting and revising live cron schedulers."""

import json
import threading
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from click.testing import CliRunner

from rq import Queue
from rq.cli.cli import main
from rq.cron import CronScheduler, get_plan_runs
from tests import RQTestCase
from tests.fixtures import say_hello


class CommandPollingThread(threading.Thread):
    """Drives a scheduler's command channel the way its main loop would."""

    def __init__(self, scheduler):
        super().__init__(daemon=True)
        self.scheduler = scheduler
        self._stop_event = threading.Event()

    def run(self):
        while not self._stop_event.is_set():
            self.scheduler.process_commands()
            self._stop_event.wait(0.05)

    def stop(self):
        self._stop_event.set()
        self.join(timeout=5)


class TestCronCli(RQTestCase):
    def setUp(self):
        super().setUp()
        self.runner = CliRunner()
        self.t0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    def _connection_args(self):
        kwargs = self.connection.connection_pool.connection_kwargs
        host = kwargs.get('host', 'localhost')
        port = kwargs.get('port', 6379)
        db = kwargs.get('db', 0)
        return ['--url', f'redis://{host}:{port}/{db}']

    def _scheduler(self, poll_commands=False):
        with patch('rq.cron.now', return_value=self.t0):
            scheduler = CronScheduler(connection=self.connection, name='cli-sched')
            scheduler.config_file = 'cron_config.py'
            scheduler.register(
                say_hello, 'default', args=('warehouse-A',), interval=60, name='inventory_pull'
            )
            scheduler.enqueue_jobs()
            scheduler.register_birth()
        thread = None
        if poll_commands:
            thread = CommandPollingThread(scheduler)
            thread.start()
        return scheduler, thread

    def test_show_lists_plans(self):
        self._scheduler()
        result = self.runner.invoke(main, ['cron', 'show'] + self._connection_args() + ['cli-sched'])
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn('inventory_pull', result.output)
        self.assertIn('every 60s', result.output)
        self.assertIn('cron_config.py', result.output)

    def test_show_plan_details_and_runs(self):
        self._scheduler()
        result = self.runner.invoke(
            main, ['cron', 'show'] + self._connection_args() + ['cli-sched', 'inventory_pull']
        )
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn("args:       ('warehouse-A',)", result.output)
        self.assertIn('interval:   60', result.output)
        self.assertIn('[scheduled]', result.output)

    def test_show_unknown_scheduler_errors(self):
        result = self.runner.invoke(main, ['cron', 'show'] + self._connection_args() + ['ghost'])
        self.assertNotEqual(result.exit_code, 0)
        self.assertIn('No live cron scheduler', result.output)

    def test_revise_applies_new_args_and_catches_up(self):
        # A scheduler whose command channel is polled by a background thread,
        # mirroring the real main loop, so the blocking CLI call gets an ack.
        scheduler, polling_thread = self._scheduler(poll_commands=True)
        anchor = scheduler.get_jobs()[0].first_enqueue_time
        window_start = anchor + timedelta(seconds=60)
        window_end = anchor + timedelta(seconds=120)

        try:
            result = self.runner.invoke(
                main,
                ['cron', 'revise']
                + self._connection_args()
                + [
                    'cli-sched',
                    'inventory_pull',
                    '--args',
                    json.dumps(['warehouse-B']),
                    '--since',
                    window_start.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                    '--until',
                    window_end.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                ],
            )
        finally:
            polling_thread.stop()
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertIn('backfilled: 2 point(s)', result.output)

        # New parameters and per-point catch-up jobs are visible through the ledger
        scheduler = CronScheduler.fetch('cli-sched', self.connection)
        self.assertEqual(scheduler.get_jobs()[0].args, ('warehouse-B',))
        runs = get_plan_runs('inventory_pull', self.connection)
        catch_up = [run for run in runs if run['origin'] == 'catch_up']
        self.assertEqual(len(catch_up), 2)
        queue = Queue('default', connection=self.connection)
        for run in catch_up:
            self.assertEqual(queue.fetch_job(run['job_id']).args, ('warehouse-B',))

    def test_legacy_cron_invocation_routes_to_run(self):
        # The group rewrites a bare config path to the `run` subcommand;
        # here we only assert command resolution reaches run's option parsing
        result = self.runner.invoke(main, ['cron', '/nonexistent/cron_config.py', '--help'])
        # --help short-circuits before touching Redis; proves routing to run
        self.assertEqual(result.exit_code, 0)
        self.assertIn('config_path', result.output.lower())
