---
title: "RQ: Cron Scheduler"
layout: docs
---

RQ's `CronScheduler` allows you to enqueue functions/jobs at regular intervals.

_New in version 2.4.0._

<div class="warning">
    <img style="float: right; margin-right: -60px; margin-top: -38px" src="/img/warning.png" />
    <strong>Note:</strong>
    <p>`CronScheduler` is still in beta, use at your own risk!</p>
</div>

## Overview

`CronScheduler` provides a lightweight way to enqueue recurring jobs without the complexity of traditional cron systems. It's perfect for:

- Health Checks and Monitoring
- Data Pipeline and ETL Tasks
- Running Maintenance Tasks

Advantages over traditional cron:

1. **Sub-Minute Precision**: enqueue jobs every few seconds (e.g. every 5 seconds), traditional cron is limited to one minute intervals
2. **RQ Integration**: plugs into your existing RQ infrastructure
3. **Fault Tolerance**: jobs benefit from RQ's retry mechanisms and failure handling (soon)
4. **Scalability**: route functions to run in different queues, allowing for better resource management and scaling
5. **Dynamic Configuration**: easily configure functions and intervals without modifying system cron
6. **Job Control**: jobs can have timeouts, TTLs and custom failure/success handling

## Quick Start

### 1. Create a Cron Configuration

Create a cron configuration file (`cron_config.py`):

```python
from rq import cron
from myapp import cleanup_temp_files, send_newsletter

# Clean up temporary files every 30 minutes (interval-based)
cron.register(
    cleanup_temp_files,
    queue_name='maintenance',
    interval=1800  # 30 minutes in seconds
)

# Send newsletter every Tuesday at 10:30 AM (cron string)
cron.register(
    send_newsletter,
    queue_name='email',
    args=('weekly_digest',),
    kwargs={'template': 'newsletter.html'},
    cron='30 10 * * 2'
)
```

### 2. Start the Scheduler

```sh
rq cron cron_config.py
```

That's it! Your jobs will now be automatically enqueued at the specified intervals.

## Understanding RQ Cron

### How It Works

Key concepts:
- **Interval based**: jobs run every X seconds (e.g. every 5 seconds).
- **Cron based**: jobs run based on standard cron syntax (e.g. 0 9 * * * for daily at 9 AM) in the scheduler's local timezone
- **Separation of concerns**: `CronScheduler` only enqueues jobs; RQ workers handle execution

`CronScheduler` is not a job executor - it's a scheduler to periodically enqueue functions. When you run `rq cron`:

1. **Registration**: functions are registered along with their schedules (interval or cron string) and target queues
2. **First run**: interval based functions are immediately enqueued when `CronScheduler` starts
3. **Worker execution**: RQ workers pick up and execute the jobs from their queues (workers need to be run separately)
4. **Sleep**: `CronScheduler` sleeps until the next job is due

## Scheduling Options

`CronScheduler` supports two scheduling methods.

### Interval Based

Use the interval parameter to specify execution frequency in seconds.

```python
cron.register(my_function, queue_name='default', interval=300)  # Every 5 minutes
cron.register(hourly_task, queue_name='hourly', interval=3600)  # Every hour
```

### Cron Based

__New in version 2.5__

Use the cron parameter with standard [cron syntax](https://en.wikipedia.org/wiki/Cron).

```python
# Every day at 2:30 AM
cron.register(daily_backup, queue_name='maintenance', cron='30 2 * * *')

# Every 15 minutes
cron.register(frequent_task, queue_name='default', cron='*/15 * * * *')

# Weekly on Sundays at 6:00 PM
cron.register(weekly_report, queue_name='reports', cron='0 18 * * 0')
```

Like system cron, cron strings use the local timezone of the scheduler process, which you can set with the `TZ` environment variable (e.g. `TZ=Asia/Jakarta rq cron cron_config.py`). On daylight saving time changes:

- **Clocks go back**: ambiguous scheduled times use their first occurrence; the repeated occurrence doesn't create another run. Overdue jobs may still be enqueued during the repeated interval.
- **Clocks go forward**: a selected occurrence inside the skipped gap shifts forward by the size of the clock change (e.g. with a one hour change, 2:30 AM runs at 3:30 AM). Scheduling resumes from the actual enqueue time, so intervening scheduled occurrences may be skipped.

## Webhooks

__New in version 2.10__

Webhooks are a convenient way to monitor scheduled jobs over HTTP — for example, pinging a
monitoring or dead-man's-switch endpoint when a run finishes or fails:

```python
from rq import Webhook

cron.register(
    backup_database,
    queue_name='maintenance',
    cron='0 2 * * *',
    webhooks=[
        Webhook('https://example.com/finished', 'finished'),
        Webhook('https://example.com/failed', 'failed'),
    ],
)
```

See [Webhooks](/docs/#webhooks) for the full options, payload schema and firing semantics.

## Configuration Files

### Basic Configuration

Configuration files use the global `register` function to define scheduled jobs:

```python
# my_cron_config.py
from rq.cron import register
from myapp.tasks import cleanup_database, generate_reports, backup_files

# Simple job - runs every 60 seconds
register(cleanup_database, queue_name='maintenance', interval=60)

# Job with arguments
register(
    generate_reports,
    queue_name='reports',
    args=('daily',),
    kwargs={'format': 'pdf', 'email': True},
    interval=3600
)

# Job with custom timeout and TTL settings
register(
    backup_files,
    queue_name='backup',
    cron='0 2 * * *',  # Daily at 2 AM
    job_timeout=1800,    # 30 minutes max execution time
    result_ttl=3600, # Keep results for 1 hour
    failure_ttl=86400 # Keep failed jobs for 1 day
)
```

Since configuration files are standard Python modules, you can include conditional logic. For example:

```python
import os
from rq.cron import register
from myapp.tasks import cleanup

if os.getenv("ENABLE_CLEANUP") == "true":
    register(cleanup, queue_name="maintenance", interval=600)
```

## Command Line Usage

```console
$ rq cron my_cron_config.py
```

You can specify a dotted module path instead of a file path:

```console
$ rq cron myapp.cron_config
```

The `rq cron` CLI command accepts the following options:

- `--url`, `-u`: Redis connection URL (env: RQ_REDIS_URL)
- `--config`, `-c`: Python module with RQ settings (env: RQ_CONFIG)
- `--path`, `-P`: Additional Python import paths (can be specified multiple times)
- `--logging-level`, `-l`: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL; default: INFO)
- `--worker-class`, `-w`: Dotted path to RQ Worker class
- `--job-class`, `-j`: Dotted path to RQ Job class
- `--queue-class`: Dotted path to RQ Queue class
- `--connection-class`: Dotted path to Redis client class
- `--serializer`, `-S`: Dotted path to serializer class

Positional argument:

- `config_path`: File path or module path to your cron configuration

Example:

```console
$ rq cron myapp.cron_config --url redis://localhost:6379/1 --path src
```

## Programmatic API

### Basic Usage

```python
from redis import Redis
from rq.cron import CronScheduler
from myapp.tasks import cleanup_database, send_reports

# Create a cron scheduler
redis_conn = Redis(host='localhost', port=6379, db=0)
cron = CronScheduler(connection=redis_conn, logging_level='INFO')

# Register jobs
cron.register(
    cleanup_database,
    queue_name='maintenance',
    interval=3600
)

cron.register(
    send_reports,
    queue_name='reports',
    args=('daily',),
    cron='0 9 * * *'  # Daily at 9 AM
)

# Start the scheduler (this will block until interrupted)
try:
    cron.start()
except KeyboardInterrupt:
    print("Shutting down cron scheduler...")
```

## Monitoring Schedulers

_New in version 2.6._

RQ provides tools to monitor and manage active cron schedulers across your infrastructure.

### Listing Active Schedulers

Use `CronScheduler.all()` to get all active scheduler instances:

```python
from redis import Redis
from rq.cron import CronScheduler

connection = Redis()
active_schedulers = CronScheduler.all(connection)

for scheduler in active_schedulers:
    print(f"{scheduler.name} (PID: {scheduler.pid})")
```

### Fetching a Specific Scheduler

Retrieve a scheduler by its unique name:

```python
scheduler = CronScheduler.fetch('my-scheduler-name', connection)
print(scheduler.name)
print(scheduler.hostname)
```

Each scheduler has these attributes:

- `name`: unique identifier (hostname:pid:uuid format)
- `hostname`: server hostname
- `pid`: process ID
- `created_at`: `datetime` at which scheduler is created
- `config_file`: configuration file path (if loaded from file)
- `last_heartbeat`: `datetime` of last recorded heartbeat

## Revising a Running Plan

Editing the configuration file does not change a scheduler that is already
running: its live plans are held in memory and only a restart would reload
them. Fixed-interval plans can instead be revised inside the running
scheduler process, with no restart and no effect on the other plans or on
workers pulling jobs.

### Fixed scheduled-time grid

An interval plan's scheduled times form a fixed grid anchored at its first
delivery: `first_enqueue_time + n * interval`. Revising the plan's
parameters never moves this grid — the first delivery time and the interval
keep determining every scheduled time, before and after the revision. Only
delivery parameters may change:

- `args`, `kwargs` and `queue_name`
- job options: `job_timeout`, `result_ttl`, `ttl`, `failure_ttl`, `meta`, `webhooks`

The function, plan name, interval and cron expressions define the plan's
identity and timing, so changing them requires registering a new plan
rather than revising an existing one. Cron-string plans cannot be revised.

Deliveries confirmed after the revision use the new parameters. Jobs that
were already enqueued, and their history, are left untouched.

### Catch-up of missed runs

A revision can name an overdue, inclusive time window. Every grid point in
the window that has not been delivered yet is enqueued immediately using the
new parameters ("catch-up"). Points in the window that were already
delivered keep their original RQ job ID, whether that job succeeded, failed
or its result has expired. Points outside the requested window are never
backfilled.

Each scheduled time maps to exactly one delivery. Normal scheduling and
catch-up requests are reconciled through a per-plan delivery ledger, so:

- normal scheduling keeps working while a catch-up runs;
- if normal scheduling and a catch-up meet the same scheduled time, or the
  same window is requested twice, that time is still delivered only once;
- `get_plan_runs()` (and `rq cron show`) let operators reconcile the
  existing and backfilled RQ job IDs per plan and scheduled time.

### Programmatic API

Revisions are published to the running scheduler over a Redis command
channel; the scheduler applies them on its main loop and acknowledges the
result:

```python
from datetime import datetime, timezone
from redis import Redis
from rq.cron import CronScheduler, revise_running_job, get_plan_runs

connection = Redis()
# Discover the live scheduler name, e.g. with CronScheduler.all(connection)
scheduler_name = CronScheduler.all(connection)[0].name

# Fix the warehouse argument and backfill two missed, already-due runs
response = revise_running_job(
    connection,
    scheduler_name,
    job_name='inventory_pull',
    parameters={'args': ('warehouse-B',), 'queue_name': 'default'},
    window_start=datetime(2026, 12, 9, 9, 0, tzinfo=timezone.utc),
    window_end=datetime(2026, 12, 9, 9, 5, tzinfo=timezone.utc),
)
# response['result'] maps each scheduled time in the window to its RQ job id,
# split into 'backfilled' and 'skipped' (already delivered) points.

# Reconcile original and backfilled job IDs per scheduled time
for run in get_plan_runs('inventory_pull', connection):
    print(run['scheduled_time'], run['job_id'], run['origin'])  # scheduled | catch_up
```

Passing a stable `command_id` makes retries idempotent. If no scheduler is
registered under the name the call raises `SchedulerNotFound`; if the
scheduler does not acknowledge in time it raises `TimeoutError` without
having applied anything twice.

### Command Line

```console
# Inspect the live parameters, next scheduled time and delivered runs
$ rq cron show <scheduler-name> inventory_pull -u redis://localhost:6379

# Revise parameters and catch up an overdue window
$ rq cron revise <scheduler-name> inventory_pull \
    --args '["warehouse-B"]' \
    --since 2026-12-09T09:00:00.000000Z \
    --until 2026-12-09T09:05:00.000000Z
```

The original `rq cron <config_path>` form still starts a scheduler (now an
alias for `rq cron run <config_path>`).
