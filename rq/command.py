import json
import os
import signal
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from redis import Redis

    from .worker import BaseWorker

from rq.defaults import RQ_KEY_PREFIX
from rq.exceptions import InvalidJobOperation
from rq.executions import Execution
from rq.job import Job
from rq.timeout_control import (
    UNSET,
    adjust_execution_timeout,
    adjust_job_timeout,
    adjust_timeout,
    extend_execution_timeout,
    extend_job_timeout,
    get_execution_timeout_status,
    get_job_timeout_status,
    get_timeout_status,
    query_execution_timeout,
    shorten_execution_timeout,
    shorten_job_timeout,
)

# The request/response timeout-control client API is also available from the
# command module, next to send_stop_execution_command().
__all__ = [
    'PUBSUB_CHANNEL_TEMPLATE',
    'send_command',
    'parse_payload',
    'send_shutdown_command',
    'send_kill_horse_command',
    'send_stop_execution_command',
    'send_stop_job_command',
    'send_adjust_timeout_command',
    'send_timeout_status_command',
    'handle_command',
    'adjust_execution_timeout',
    'adjust_job_timeout',
    'adjust_timeout',
    'extend_execution_timeout',
    'extend_job_timeout',
    'shorten_execution_timeout',
    'shorten_job_timeout',
    'get_execution_timeout_status',
    'get_job_timeout_status',
    'get_timeout_status',
    'query_execution_timeout',
]

PUBSUB_CHANNEL_TEMPLATE = RQ_KEY_PREFIX + ':pubsub:%s'


def send_command(connection: 'Redis', worker_name: str, command: str, **kwargs):
    """
    Sends a command to a worker.
    A command is just a string, available commands are:
        - `shutdown`: Shuts down a worker
        - `kill-horse`: Command for the worker to kill the current working horse
        - `stop-execution`: A command for the worker to stop one execution of a job
        - `stop-job`: A command for the worker to stop the currently running job

    The command string will be parsed into a dictionary and send to a PubSub Topic.
    Workers listen to the PubSub, and `handle` the specific command.

    Args:
        connection (Redis): A Redis Connection
        worker_name (str): The Job ID
    """
    payload = {'command': command}
    if kwargs:
        payload.update(kwargs)
    connection.publish(PUBSUB_CHANNEL_TEMPLATE % worker_name, json.dumps(payload))


def parse_payload(payload: dict[Any, Any]) -> dict[Any, Any]:
    """
    Returns a dict of command data

    Args:
        payload (dict): Parses the payload dict.
    """
    return json.loads(payload['data'].decode())


def send_shutdown_command(connection: 'Redis', worker_name: str):
    """
    Sends a command to shutdown a worker.

    Args:
        connection (Redis): A Redis Connection
        worker_name (str): The Job ID
    """
    send_command(connection, worker_name, 'shutdown')


def send_kill_horse_command(connection: 'Redis', worker_name: str):
    """
    Tell worker to kill it's horse

    Args:
        connection (Redis): A Redis Connection
        worker_name (str): The Job ID
    """
    send_command(connection, worker_name, 'kill-horse')


def send_stop_execution_command(connection: 'Redis', job_id: str, execution_id: str):
    """
    Instruct a worker to stop one execution of a job.

    Args:
        connection (Redis): A Redis Connection
        job_id (str): The Job ID
        execution_id (str): The Execution ID
    """
    try:
        execution = Execution.fetch(id=execution_id, job_id=job_id, connection=connection)
    except ValueError:
        raise InvalidJobOperation('Execution is not running')
    send_command(connection, execution.worker_name, 'stop-execution', job_id=job_id, execution_id=execution_id)


def send_stop_job_command(connection: 'Redis', job_id: str, serializer=None):
    """
    Instruct a worker to stop a job

    Args:
        connection (Redis): A Redis Connection
        job_id (str): The Job ID
        serializer (): The serializer
    """
    job = Job.fetch(job_id, connection=connection, serializer=serializer)
    if not job.worker_name:
        raise InvalidJobOperation('Job is not currently executing')
    send_command(connection, job.worker_name, 'stop-job', job_id=job_id)


def send_adjust_timeout_command(
    connection: 'Redis',
    job_id: str,
    execution_id: str | None = None,
    *,
    timeout: Any = UNSET,
    extend_by: Any = UNSET,
    deadline: Any = UNSET,
    command_id: str | None = None,
):
    """Publish a live timeout-adjustment command to the worker running a job.

    This is the pubsub transport counterpart of
    :func:`rq.timeout_control.adjust_execution_timeout`; the worker forwards
    the request to the execution process, which re-arms its alarm. For a
    request/response result use ``rq.timeout_control.adjust_execution_timeout``
    directly (it waits for the acknowledgement).

    Args:
        connection (Redis): A Redis Connection
        job_id (str): The Job ID
        execution_id (str | None): The explicit execution to adjust; resolves
            the job's current execution when omitted.
        timeout: New total limit in seconds measured from the execution start.
        extend_by: Seconds to add to (or subtract from) the current total.
        deadline: Absolute new deadline (epoch seconds or datetime).
        command_id (str | None): Optional correlation id.
    """
    if execution_id is None:
        from rq.timeout_control import _resolve_execution

        execution_id, worker_name = _resolve_execution(connection, job_id, None)
    else:
        try:
            execution = Execution.fetch(id=execution_id, job_id=job_id, connection=connection)
        except ValueError:
            raise InvalidJobOperation('Execution is not running')
        worker_name = execution.worker_name

    kwargs: dict[str, Any] = {'job_id': job_id, 'execution_id': execution_id}
    if timeout is not UNSET:
        kwargs['timeout'] = timeout
    if extend_by is not UNSET:
        kwargs['extend_by'] = extend_by
    if deadline is not UNSET:
        kwargs['deadline'] = deadline
    if command_id is not None:
        kwargs['command_id'] = command_id
    send_command(connection, worker_name, 'adjust-timeout', **kwargs)
    return command_id


def send_timeout_status_command(connection: 'Redis', job_id: str, execution_id: str | None = None):
    """Publish a status query for one execution's current timeout deadline."""
    if execution_id is None:
        from rq.timeout_control import _resolve_execution

        execution_id, worker_name = _resolve_execution(connection, job_id, None)
    else:
        try:
            execution = Execution.fetch(id=execution_id, job_id=job_id, connection=connection)
        except ValueError:
            raise InvalidJobOperation('Execution is not running')
        worker_name = execution.worker_name
    send_command(
        connection, worker_name, 'timeout-status', job_id=job_id, execution_id=execution_id
    )


def handle_command(worker: 'BaseWorker', payload: dict[Any, Any]):
    """Parses payload and routes commands to the worker.

    Args:
        worker (Worker): The worker to use
        payload (Dict[Any, Any]): The Payload
    """
    if payload['command'] == 'stop-execution':
        handle_stop_execution_command(worker, payload)
    elif payload['command'] == 'stop-job':
        handle_stop_job_command(worker, payload)
    elif payload['command'] == 'shutdown':
        handle_shutdown_command(worker)
    elif payload['command'] == 'kill-horse':
        handle_kill_worker_command(worker, payload)
    elif payload['command'] == 'adjust-timeout':
        handle_adjust_timeout_command(worker, payload)
    elif payload['command'] == 'timeout-status':
        handle_timeout_status_command(worker, payload)


def handle_shutdown_command(worker: 'BaseWorker'):
    """Perform shutdown command.

    Args:
        worker (Worker): The worker to use.
    """
    worker.log.info('Received shutdown command, sending SIGINT signal.')
    pid = os.getpid()
    os.kill(pid, signal.SIGINT)


def handle_kill_worker_command(worker: 'BaseWorker', payload: dict[Any, Any]):
    """
    Stops work horse

    Args:
        worker (Worker): The worker to stop
        payload (Dict[Any, Any]): The payload.
    """

    worker.log.info('Received kill horse command.')
    if worker.horse_pid:
        worker.log.info('Killing horse...')
        worker.kill_horse()
    else:
        worker.log.info('Worker is not working, kill horse command ignored')


def handle_stop_execution_command(worker: 'BaseWorker', payload: dict[Any, Any]):
    """Handles stop execution command.

    Args:
        worker (Worker): The worker to use
        payload (Dict[Any, Any]): The payload.
    """
    job_id = payload.get('job_id', '')
    execution_id = payload.get('execution_id', '')
    worker.log.debug('Received command to stop execution %s of job %s', execution_id, job_id)
    worker.request_stop_execution(execution_id)


def handle_stop_job_command(worker: 'BaseWorker', payload: dict[Any, Any]):
    """Handles stop job command.

    Args:
        worker (Worker): The worker to use
        payload (Dict[Any, Any]): The payload.
    """
    job_id = payload.get('job_id')
    worker.log.debug('Received command to stop job %s', job_id)
    if job_id and worker.get_current_job_id() == job_id:
        # Sets the '_stopped_job_id' so that the job failure handler knows it
        # was intentional.
        worker._stopped_job_id = job_id
        worker.kill_horse()
    else:
        worker.log.warning('Not working on job %s, command ignored.', job_id)


def handle_adjust_timeout_command(worker: 'BaseWorker', payload: dict[Any, Any]):
    """Handles a live timeout adjustment for one explicit execution.

    The worker parent validates the execution is still local and forwards the
    request through the per-execution control stream; the work horse re-arms
    its alarm and writes the acknowledgement that the client polls.
    """
    job_id = payload.get('job_id', '')
    execution_id = payload.get('execution_id', '')
    worker.log.debug('Received timeout adjustment for execution %s of job %s', execution_id, job_id)
    kwargs: dict[str, Any] = {}
    # Accept the canonical field names plus common aliases used by callers.
    if 'timeout' in payload:
        kwargs['timeout'] = payload['timeout']
    elif 'new_timeout' in payload or 'total_timeout' in payload or 'seconds' in payload:
        kwargs['timeout'] = payload.get('new_timeout', payload.get('total_timeout', payload.get('seconds')))
    if 'extend_by' in payload:
        kwargs['extend_by'] = payload['extend_by']
    elif 'extend' in payload or 'extension' in payload or 'delta' in payload:
        kwargs['extend_by'] = payload.get('extend', payload.get('extension', payload.get('delta')))
    if 'deadline' in payload:
        kwargs['deadline'] = payload['deadline']
    try:
        response = worker.adjust_execution_timeout(
            execution_id or None, command_id=payload.get('command_id'), **kwargs
        )
        worker.log.info(
            'Timeout adjustment for job %s execution %s: %s (%s)',
            job_id,
            execution_id,
            response.get('status'),
            response.get('code'),
        )
    except Exception:  # noqa: BLE001 - pubsub handler must keep the channel alive
        worker.log.warning(
            'Timeout adjustment for job %s execution %s could not be applied',
            job_id,
            execution_id,
            exc_info=True,
        )


def handle_timeout_status_command(worker: 'BaseWorker', payload: dict[Any, Any]):
    """Handles a timeout status query for one execution."""
    job_id = payload.get('job_id', '')
    execution_id = payload.get('execution_id', '')
    worker.log.debug('Received timeout status query for execution %s of job %s', execution_id, job_id)
    try:
        status = worker.get_execution_timeout_status(execution_id or None)
        worker.log.info(
            'Timeout status for job %s execution %s: state=%s deadline=%s remaining=%s',
            job_id,
            execution_id,
            status.get('state'),
            status.get('deadline'),
            status.get('remaining'),
        )
    except Exception:  # noqa: BLE001 - pubsub handler must keep the channel alive
        worker.log.warning(
            'Timeout status query for job %s execution %s failed',
            job_id,
            execution_id,
            exc_info=True,
        )
