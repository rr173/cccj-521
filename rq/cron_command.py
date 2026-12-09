"""Redis-backed command channel for live CronScheduler control.

A cron scheduler runs as its own long-lived process and holds the live
``CronJob`` objects in memory. Operators that need to fix a misconfigured
plan (for example a wrong warehouse number in the job's arguments) cannot
touch those objects directly, so revisions are published as commands in a
per-scheduler Redis stream. The running scheduler polls this channel from
its main loop and applies the commands to its in-memory state, without a
restart and without disturbing its other plans.

Each command carries a client-chosen ``command_id``. The scheduler writes
the result of applying it to ``rq:cron_scheduler:<name>:commands:<id>``
with a TTL, which lets the publishing process wait for an acknowledgement
and makes repeated requests for the same revision idempotent.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from typing import Any

from redis import Redis

from .defaults import RQ_KEY_PREFIX
from .exceptions import SchedulerNotFound
from .utils import now, utcformat

logger = logging.getLogger(__name__)

# Commands are kept around for a while so a scheduler that was briefly
# offline still picks them up, and so retries find their acknowledgement.
DEFAULT_COMMAND_TTL: int = 24 * 60 * 60
# How long a published caller waits for the scheduler to acknowledge a command.
DEFAULT_COMMAND_TIMEOUT: int = 30
# Polling interval used while waiting for an acknowledgement.
COMMAND_POLL_INTERVAL: float = 0.1


def get_command_stream_key(scheduler_name: str) -> str:
    """Redis key of the stream holding pending commands for a scheduler"""
    return f'{RQ_KEY_PREFIX}:cron_scheduler:{scheduler_name}:commands'


def get_command_response_key(scheduler_name: str, command_id: str) -> str:
    """Redis key holding the result of applying a single command"""
    return f'{RQ_KEY_PREFIX}:cron_scheduler:{scheduler_name}:commands:{command_id}'


def publish_command(
    connection: Redis,
    scheduler_name: str,
    command_type: str,
    payload: dict[str, Any],
    command_id: str | None = None,
    timeout: float = DEFAULT_COMMAND_TIMEOUT,
    check_scheduler: bool = True,
) -> dict[str, Any]:
    """Publish a command to a running scheduler and wait for its result.

    Re-publishing an existing ``command_id`` does not enqueue the command a
    second time; the previous acknowledgement (or the same pending command)
    is returned instead.

    Args:
        connection: Redis connection
        scheduler_name: Name of the target CronScheduler
        command_type: Command verb understood by the scheduler (e.g. ``revise_job``)
        payload: Command-specific arguments
        command_id: Optional caller-chosen idempotency key; generated when omitted
        timeout: Seconds to wait for the scheduler to acknowledge
        check_scheduler: When True, fail fast if no live scheduler is registered
            under ``scheduler_name``. Set False to publish regardless (e.g. when
            driving a scheduler object directly in tests).

    Raises:
        SchedulerNotFound: No live scheduler is registered under this name
        TimeoutError: The scheduler did not acknowledge the command in time
    """
    if check_scheduler:
        from . import cron_scheduler_registry

        if scheduler_name not in cron_scheduler_registry.get_keys(connection):
            raise SchedulerNotFound(f"CronScheduler with name '{scheduler_name}' not found")

    command_id = command_id or uuid.uuid4().hex
    stream_key = get_command_stream_key(scheduler_name)
    response_key = get_command_response_key(scheduler_name, command_id)

    # Idempotent publish: if the response (or an earlier, still-unacked stream
    # entry with the same id) already exists, don't enqueue another command.
    existing = connection.get(response_key)
    if existing is not None:
        return json.loads(existing)

    entry = {
        'id': command_id,
        'type': command_type,
        'payload': json.dumps(payload),
        'published_at': utcformat(now()),
    }
    connection.xadd(stream_key, entry)  # type: ignore[arg-type]
    connection.expire(stream_key, DEFAULT_COMMAND_TTL)

    deadline = now().timestamp() + timeout
    while now().timestamp() < deadline:
        raw = connection.get(response_key)
        if raw is not None:
            return json.loads(raw)
        time.sleep(COMMAND_POLL_INTERVAL)

    raise TimeoutError(
        f"CronScheduler '{scheduler_name}' did not acknowledge command '{command_id}' within {timeout} seconds"
    )


def read_pending_commands(
    connection: Redis, scheduler_name: str, last_id: str = '$'
) -> tuple[str, list[dict[str, Any]]]:
    """Read commands published to a scheduler's stream since ``last_id``.

    Returns the new stream position and the decoded commands, oldest first.
    Use ``last_id='0'`` to read the whole backlog (e.g. when a scheduler
    starts up and needs to drain commands published while it was down). The
    stored position is always a real stream id (``<ms>-<seq>``), so entries
    strictly greater than it are read.
    """
    stream_key = get_command_stream_key(scheduler_name)
    # '0' means "read the whole backlog"; any other stored position is a real
    # stream id (<ms>-<seq>) and entries strictly greater than it are read.
    minimum = '-' if last_id in ('0', '$', '-') else '(' + last_id
    entries: list[tuple[Any, Any]] = connection.xrange(stream_key, min=minimum, max='+')  # type: ignore[assignment]
    commands: list[dict[str, Any]] = []
    new_last_id = last_id
    for entry_id, raw_entry in entries:
        entry_id = entry_id if isinstance(entry_id, str) else entry_id.decode('utf-8')
        command = _decode_entry(raw_entry)
        command['stream_id'] = entry_id
        commands.append(command)
        new_last_id = entry_id
    return new_last_id, commands


def _decode_entry(raw_entry: Any) -> dict[str, Any]:
    # Normalize bytes keys/values (the default redis-py decode_responses=False form)
    decoded: dict[str, str] = {}
    for key, value in dict(raw_entry).items():
        if isinstance(key, bytes):
            key = key.decode('utf-8')
        if isinstance(value, bytes):
            value = value.decode('utf-8')
        decoded[key] = value

    return {
        'id': decoded['id'],
        'type': decoded['type'],
        'payload': json.loads(decoded['payload']),
        'published_at': decoded['published_at'],
    }


def write_response(connection: Redis, scheduler_name: str, command_id: str, response: dict[str, Any]) -> None:
    """Store the result of applying a command for the publisher to read"""
    response_key = get_command_response_key(scheduler_name, command_id)
    connection.set(response_key, json.dumps(response), ex=DEFAULT_COMMAND_TTL)
