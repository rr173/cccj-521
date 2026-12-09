import json
import logging
import logging.config
import sys

import click

from rq.cli.cli import main
from rq.cli.helpers import (
    pass_cli_config,
    read_config_file,
    # setup_loghandlers_from_args is not used when only --logging-level is present
)
from rq.cron import CronScheduler, get_plan_runs, revise_running_job
from rq.exceptions import SchedulerNotFound
from rq.utils import utcparse


class CronGroup(click.Group):
    """Group allowing the legacy `rq cron CONFIG_PATH` form.

    The scheduler is started via `rq cron run CONFIG_PATH`, but when the first
    non-option argument is a path/module rather than a registered subcommand
    (show/revise), `run` is inserted before it for backwards compatibility.
    Options may precede the config path, e.g. `rq cron --logging-level DEBUG CONFIG`.
    The rewrite happens in parse_args, before Click tries to match group options.
    """

    # Options that consume the following token as their value
    _VALUE_OPTIONS = {'--logging-level', '-l'}

    def parse_args(self, ctx, args):
        rewritten = list(args)
        index = 0
        while index < len(rewritten):
            token = rewritten[index]
            if not token.startswith('-'):
                if token not in self.commands:
                    # Prepend the implicit subcommand so any leading options
                    # belong to `run` rather than to the (optionless) group.
                    rewritten = ['run', *rewritten]
                break
            # Skip the option's value token when it takes one (= forms carry the value inline)
            index += 2 if token in self._VALUE_OPTIONS else 1
        return super().parse_args(ctx, rewritten)


@main.group(cls=CronGroup)
def cron(**options):
    """Run and manage RQ cron schedulers."""


@cron.command(name='run')
@click.option(
    '--logging-level',
    '-l',
    type=click.Choice(['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'], case_sensitive=False),
    default='INFO',
    show_default=True,  # Explicitly show the default in help text
    help='Set logging level.',
)
@click.argument('config_path')
@pass_cli_config
def cron_run(
    cli_config,
    logging_level,
    # verbose and quiet parameters are removed
    config_path,
    **options,
):
    """Starts the RQ cron scheduler.

    Requires a configuration file or module path defining the cron jobs.
    Logging level is controlled by the --logging-level option.
    """
    settings = read_config_file(cli_config.config) if cli_config.config else {}
    dict_config = settings.get('DICT_CONFIG')

    # Apply custom logging configuration if provided
    if dict_config:
        logging.config.dictConfig(dict_config)
        logging.getLogger('rq.cron').info('Logging configured via DICT_CONFIG setting.')

    try:
        scheduler = CronScheduler(connection=cli_config.connection, logging_level=logging_level)
        scheduler.load_config_from_file(config_path)
        scheduler.start()
    except KeyboardInterrupt:
        click.echo('\nShutting down cron scheduler...')
        sys.exit(0)


@cron.command(name='show')
@click.argument('scheduler_name')
@click.argument('job_name', required=False)
@click.option('--since', type=click.STRING, default=None, help='Only show runs scheduled at/after this UTC timestamp.')
@click.option('--until', type=click.STRING, default=None, help='Only show runs scheduled at/before this UTC timestamp.')
@pass_cli_config
def cron_show(cli_config, scheduler_name, job_name, since, until, **options):
    """Show a running scheduler's plans, their live parameters and delivered runs.

    SCHEDULER_NAME identifies the live scheduler (see `rq cron schedulers` or
    CronScheduler.all()). When JOB_NAME is omitted every plan is listed; with a
    JOB_NAME the plan's parameters and its per-scheduled-time job IDs are shown.
    """
    try:
        scheduler = CronScheduler.fetch(scheduler_name, cli_config.connection)
    except SchedulerNotFound:
        raise click.ClickException(f"No live cron scheduler named '{scheduler_name}'")

    start = utcparse(since) if since else None
    end = utcparse(until) if until else None

    jobs = scheduler.get_jobs()
    if job_name is None:
        click.echo(f"Scheduler '{scheduler_name}' (config: {scheduler.config_file or 'n/a'})")
        for job in jobs:
            schedule = f"every {job.interval}s" if job.interval else f"cron '{job.cron}'"
            click.echo(
                f"  {job.name}: {job.func_name} on '{job.queue_name}' {schedule}; "
                f"next={job.next_enqueue_time}; last={job.latest_enqueue_time}"
            )
        return

    matches = [job for job in jobs if job.name == job_name]
    if not matches:
        raise click.ClickException(f"Scheduler '{scheduler_name}' has no plan named '{job_name}'")
    if len(matches) > 1:
        raise click.ClickException(
            f"Plan name '{job_name}' is used by {len(matches)} plans; give them distinct names"
        )
    job = matches[0]
    click.echo(f"Plan '{job_name}' on scheduler '{scheduler_name}'")
    click.echo(f"  function:   {job.func_name}")
    click.echo(f"  queue:      {job.queue_name}")
    click.echo(f"  args:       {job.args}")
    click.echo(f"  kwargs:     {job.kwargs}")
    click.echo(f"  interval:   {job.interval}")
    click.echo(f"  first run:  {job.first_enqueue_time}")
    click.echo(f"  last run:   {job.latest_enqueue_time}")
    click.echo(f"  next run:   {job.next_enqueue_time}")
    click.echo('  deliveries (scheduled time -> RQ job ID):')
    runs = get_plan_runs(job_name, cli_config.connection, start=start, end=end)
    if not runs:
        click.echo('    (none)')
    for run in runs:
        click.echo(
            f"    {run['scheduled_time']}  {run['job_id']}  [{run['origin']}]"
        )


@cron.command(name='revise')
@click.argument('scheduler_name')
@click.argument('job_name')
@click.option('--args', 'args_json', type=click.STRING, default=None, help='New positional args as a JSON array.')
@click.option('--kwargs', 'kwargs_json', type=click.STRING, default=None, help='New keyword args as a JSON object.')
@click.option('--queue', 'queue_name', type=click.STRING, default=None, help='New target queue name.')
@click.option('--job-timeout', type=int, default=None, help='New job timeout in seconds.')
@click.option('--result-ttl', type=int, default=None, help='New result TTL in seconds.')
@click.option('--ttl', 'job_ttl', type=int, default=None, help='New job TTL in seconds.')
@click.option('--failure-ttl', type=int, default=None, help='New failure TTL in seconds.')
@click.option('--since', type=click.STRING, default=None, help='Catch-up window start (UTC, inclusive).')
@click.option('--until', type=click.STRING, default=None, help='Catch-up window end (UTC, inclusive).')
@click.option('--timeout', type=float, default=30, show_default=True, help='Seconds to wait for acknowledgement.')
@click.option('--command-id', type=click.STRING, default=None, help='Idempotency key; retries reuse the same one.')
@pass_cli_config
def cron_revise(
    cli_config,
    scheduler_name,
    job_name,
    args_json,
    kwargs_json,
    queue_name,
    job_timeout,
    result_ttl,
    job_ttl,
    failure_ttl,
    since,
    until,
    timeout,
    command_id,
    **options,
):
    """Revise a running interval plan, optionally catching up missed runs.

    The scheduled-time grid never changes. Already-delivered points keep their
    original RQ job IDs; undelivered due points inside --since/--until are
    delivered with the new parameters. Repeating the request with the same
    --command-id (or repeating the window without one) never double-delivers.
    """
    parameters: dict = {}
    if args_json is not None:
        try:
            parameters['args'] = tuple(json.loads(args_json))
        except json.JSONDecodeError as exc:
            raise click.ClickException(f'--args must be a JSON array: {exc}')
    if kwargs_json is not None:
        try:
            parameters['kwargs'] = json.loads(kwargs_json)
        except json.JSONDecodeError as exc:
            raise click.ClickException(f'--kwargs must be a JSON object: {exc}')
    if queue_name is not None:
        parameters['queue_name'] = queue_name
    for option_name, value in (
        ('job_timeout', job_timeout),
        ('result_ttl', result_ttl),
        ('ttl', job_ttl),
        ('failure_ttl', failure_ttl),
    ):
        if value is not None:
            parameters[option_name] = value

    window_start = utcparse(since) if since else None
    window_end = utcparse(until) if until else None

    try:
        response = revise_running_job(
            cli_config.connection,
            scheduler_name,
            job_name,
            parameters=parameters,
            window_start=window_start,
            window_end=window_end,
            timeout=timeout,
            command_id=command_id,
        )
    except SchedulerNotFound:
        raise click.ClickException(f"No live cron scheduler named '{scheduler_name}'")
    except TimeoutError as exc:
        raise click.ClickException(str(exc))

    if response.get('status') != 'ok':
        raise click.ClickException(response.get('error', 'Revision failed'))

    result = response['result']
    click.echo(f"Revised plan '{job_name}' on scheduler '{scheduler_name}'")
    click.echo(f"  backfilled: {len(result['backfilled'])} point(s)")
    click.echo(f"  skipped (already delivered): {len(result['skipped'])} point(s)")
    for scheduled_at, delivered_job_id in sorted(result['deliveries'].items()):
        click.echo(f"    {scheduled_at}  {delivered_job_id}")
