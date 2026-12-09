"""Live inspection and adjustment of one running job execution's timeout.

RQ arms a job's timeout exactly once, inside the work-horse process, as a
one-shot ``SIGALRM`` derived from the timeout stored on the ``Job`` at
dequeue time. Updating ``job.timeout`` in Redis while the job is running has
no effect on the alarm that is already armed, and the existing stop command
terminates the execution instead of giving it more time.

This module adds a control plane for *one explicit execution*:

* :class:`ExecutionTimeoutController` lives in the process that owns the
  alarm (the forked work horse, or the worker itself for in-process
  workers). It keeps the effective deadline measured from the execution's
  start and linearizes deadline expiry against adjustment requests with a
  lock + state machine, so a request racing the old deadline can only win
  when it is actually applied.
* :class:`TimeoutControlEndpoint` is a small daemon thread in that process
  that consumes commands from a per-execution Redis stream and writes an
  acknowledgement per ``command_id``. The stream/response convention mirrors
  :mod:`rq.cron_command` and makes every adjustment a request/response with a
  definitive answer.
* The client helpers (:func:`adjust_execution_timeout`,
  :func:`get_execution_timeout_status`, ...) resolve the concrete execution
  (job id + execution id, or the job's current execution), publish a command
  and wait for the acknowledgement.

The new limit is always expressed as a total number of seconds measured
from the execution's start (``started_at``), so shortening a running job
recomputes its deadline as ``started_at + new_timeout``. Extension is the
same operation with a larger total; ``extend_by`` moves the current deadline
by a delta and ``deadline`` accepts an absolute instant.

Scope: Linux workers that execute jobs in a child process (the default
:class:`rq.Worker` with :class:`rq.timeouts.UnixSignalDeathPenalty`). The
same wiring also works for in-process workers using the signal penalty.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import os
import signal
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from redis import Redis

from .defaults import RQ_KEY_PREFIX
from .timeouts import JobTimeoutException

logger = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Redis key layout
# --------------------------------------------------------------------------- #

COMMAND_STREAM_TEMPLATE = (
    f"{RQ_KEY_PREFIX}:timeout-control:{{job_id}}:{{execution_id}}:commands"
)
RESPONSE_KEY_TEMPLATE = (
    f"{RQ_KEY_PREFIX}:timeout-control:{{job_id}}:{{execution_id}}:"
    "responses:{{command_id}}"
)
STATUS_KEY_TEMPLATE = (
    f"{RQ_KEY_PREFIX}:timeout-control:{{job_id}}:{{execution_id}}:status"
)

#: How long command responses / streams / status are retained after an event.
DEFAULT_COMMAND_TTL = 3600
#: How long a client waits for the execution process to acknowledge a command.
DEFAULT_ACK_TIMEOUT = 15.0
#: Client polling interval while waiting for an acknowledgement.
COMMAND_POLL_INTERVAL = 0.05
#: Horse-side stream blocking read timeout (milliseconds). Kept short so
#: commands are applied promptly and shutdown never lingers on the read.
ENDPOINT_BLOCK_MS = 50
#: Refresh the status key (and its TTL) at least this often.
STATUS_REFRESH_INTERVAL = 5.0

# Command verbs carried in stream entries.
OP_ADJUST = "adjust-timeout"
OP_STATUS = "timeout-status"

# Controller lifecycle states.
STATE_ARMED = "armed"
STATE_EXPIRED = "expired"
STATE_FINISHED = "finished"

# Acknowledgement / rejection codes.
CODE_OK = "ok"
CODE_INVALID = "invalid_timeout"
CODE_NOT_ACTIVE = "execution_not_active"
CODE_TERMINAL = "execution_terminal"
CODE_EXPIRED = "timeout_expired"
CODE_UNSUPPORTED = "unsupported"
CODE_UNKNOWN_COMMAND = "unknown_command"
CODE_ACK_TIMEOUT = "ack_timeout"

# Sentinel for "argument not supplied" (distinct from an explicit None).
UNSET: Any = object()


# --------------------------------------------------------------------------- #
# Exceptions
# --------------------------------------------------------------------------- #


class TimeoutControlError(Exception):
    """Base class for live timeout-control failures."""

    code = "timeout_control_error"


class ExecutionTimeoutNotActive(TimeoutControlError):
    """The targeted execution does not exist or is no longer running."""

    code = CODE_NOT_ACTIVE


class TimeoutAdjustmentRejected(TimeoutControlError):
    """An adjustment reached the execution but could not take effect."""

    def __init__(self, message: str, code: str = CODE_TERMINAL, response: dict | None = None):
        super().__init__(message)
        self.code = code
        self.response = response or {}


class TimeoutControlAckTimeout(TimeoutControlError):
    """The execution process did not acknowledge a command in time."""

    code = CODE_ACK_TIMEOUT


# --------------------------------------------------------------------------- #
# Key helpers
# --------------------------------------------------------------------------- #


def get_command_stream_key(job_id: str, execution_id: str) -> str:
    return COMMAND_STREAM_TEMPLATE.format(job_id=job_id, execution_id=execution_id)


def get_response_key(job_id: str, execution_id: str, command_id: str) -> str:
    return RESPONSE_KEY_TEMPLATE.format(
        job_id=job_id, execution_id=execution_id, command_id=command_id
    )


def get_status_key(job_id: str, execution_id: str) -> str:
    return STATUS_KEY_TEMPLATE.format(job_id=job_id, execution_id=execution_id)


# --------------------------------------------------------------------------- #
# Status snapshot
# --------------------------------------------------------------------------- #


@dataclass
class TimeoutStatus:
    """Immutable-ish view of one execution's effective timeout."""

    job_id: str
    execution_id: str | None
    state: str
    started_at: float
    timeout: float | int | None
    deadline: float | None
    remaining: float | None
    revision: int
    updated_at: float
    pid: int | None = None
    expired_at: float | None = None
    finished_at: float | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "execution_id": self.execution_id,
            "state": self.state,
            "started_at": self.started_at,
            "timeout": self.timeout,
            "deadline": self.deadline,
            "remaining": self.remaining,
            "revision": self.revision,
            "updated_at": self.updated_at,
            "pid": self.pid,
            "expired_at": self.expired_at,
            "finished_at": self.finished_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TimeoutStatus:
        known = {f for f in cls.__dataclass_fields__}  # type: ignore[attr-defined]
        return cls(**{k: v for k, v in data.items() if k in known})


# --------------------------------------------------------------------------- #
# The controller living in the execution process
# --------------------------------------------------------------------------- #


def _coerce_epoch(value: Any) -> float:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.timestamp()
    return float(value)


def _normalize_total_timeout(timeout: Any) -> float | int | None:
    """Normalize a total-limit value measured from the execution start.

    Positive numbers are kept as-is (ints stay ints so the original RQ
    timeout message is unchanged). ``None`` and negative values (RQ uses
    ``-1`` for "never time out") mean an unlimited execution.
    """
    if timeout is None:
        return None
    value = float(timeout)
    if value <= 0:
        return None
    if isinstance(timeout, int) or (isinstance(timeout, str) and str(timeout).isdigit()):
        return int(timeout)
    if float(int(value)) == value:
        return int(value)
    return value


class ExecutionTimeoutController:
    """Owns the effective deadline and the reschedulable SIGALRM state machine.

    The SIGALRM handler (main thread) and the control endpoint thread mutate
    the deadline under ``_lock``. The state transition ``armed -> expired``
    is the linearization point: whichever action acquires the lock first
    decides whether the old deadline expiry or the adjustment wins.
    """

    def __init__(
        self,
        *,
        job_id: str,
        execution_id: str | None = None,
        timeout: Any = None,
        started_at: float | None = None,
        exception: type[BaseException] | None = None,
        clock: Callable[[], float] = time.time,
    ):
        self.job_id = job_id
        self.execution_id = execution_id
        self._clock = clock
        self._exception = exception or JobTimeoutException
        self.started_at = float(started_at if started_at is not None else clock())
        self._lock = threading.RLock()
        self._signal_installed = False
        self.revision = 0
        now = clock()
        self.created_at = now
        self.updated_at = now
        self.expired_at: float | None = None
        self.finished_at: float | None = None
        self.timeout = _normalize_total_timeout(timeout)
        self.deadline: float | None = (
            self.started_at + self.timeout if self.timeout is not None else None
        )
        self.state = STATE_ARMED
        self._alarm_seconds: int | None = None

    # -- snapshot ---------------------------------------------------------- #

    def status_dict(self, now: float | None = None) -> dict[str, Any]:
        with self._lock:
            current = self._clock() if now is None else now
            remaining: float | None = None
            if self.deadline is not None:
                remaining = round(self.deadline - current, 3)
                if self.state == STATE_ARMED and remaining < 0:
                    remaining = 0.0
            return {
                "job_id": self.job_id,
                "execution_id": self.execution_id,
                "state": self.state,
                "started_at": round(self.started_at, 6),
                "timeout": self.timeout,
                "deadline": round(self.deadline, 6) if self.deadline is not None else None,
                "remaining": remaining,
                "revision": self.revision,
                "updated_at": round(self.updated_at, 6),
                "pid": os.getpid(),
                "expired_at": self.expired_at,
                "finished_at": self.finished_at,
            }

    # -- alarm wiring ------------------------------------------------------- #

    def install(self) -> None:
        """Install the coordinating SIGALRM handler and arm the first deadline.

        Called by the death-penalty object in place of its own one-shot setup.
        """
        with self._lock:
            signal.signal(signal.SIGALRM, self._on_sigalrm)
            self._signal_installed = True
            self._arm_locked()

    def deactivate(self) -> None:
        """Cancel the alarm after the job body returned (normal or failure)."""
        with self._lock:
            if self.state == STATE_ARMED:
                self.state = STATE_FINISHED
                self.finished_at = self._clock()
            try:
                signal.alarm(0)
            except (ValueError, OSError):
                pass
            try:
                signal.signal(signal.SIGALRM, signal.SIG_DFL)
            except (ValueError, OSError):
                # Not the main thread / no SIGALRM support: nothing to restore.
                pass
            self._signal_installed = False
            self._alarm_seconds = None

    def _arm_locked(self) -> None:
        """(Re)arm the process-wide alarm for the current deadline. Caller holds lock."""
        if self.deadline is None:
            signal.alarm(0)
            self._alarm_seconds = None
            return
        remaining = self.deadline - self._clock()
        # signal.alarm accepts integer seconds only; round UP so a new deadline
        # is never enforced before the instant the operator asked for.
        seconds = max(1, int(math.ceil(remaining)))
        signal.alarm(seconds)
        self._alarm_seconds = seconds

    def _on_sigalrm(self, signum: int, frame: Any) -> None:
        """SIGALRM handler: fire the timeout only if the current deadline passed."""
        with self._lock:
            if self.state != STATE_ARMED:
                return
            now = self._clock()
            if self.deadline is not None and now < self.deadline - 1e-6:
                # This is the tail of an alarm armed against the previous deadline
                # while an adjustment was landing. Re-arm against the new deadline
                # and let the job continue.
                self._arm_locked()
                return
            self.state = STATE_EXPIRED
            self.expired_at = now
            timeout_label = self.timeout if self.timeout is not None else "?"
            message = f"Task exceeded maximum timeout value ({timeout_label} seconds)"
            exc = self._exception(message)
        raise exc

    # -- adjustment -------------------------------------------------------- #

    def apply_adjustment(
        self,
        *,
        timeout: Any = UNSET,
        extend_by: Any = UNSET,
        deadline: Any = UNSET,
    ) -> dict[str, Any]:
        """Apply one adjustment and return an acknowledgement dict.

        Never raises for a rejected adjustment; the returned ``status``/``code``
        tells the caller whether the new limit is actually in force.
        """
        with self._lock:
            now = self._clock()
            if self.state == STATE_EXPIRED:
                return self._ack(False, CODE_EXPIRED, "this execution already timed out", now)
            if self.state == STATE_FINISHED:
                return self._ack(False, CODE_TERMINAL, "this execution has already finished", now)
            if not self._signal_installed:
                return self._ack(
                    False,
                    CODE_UNSUPPORTED,
                    "the active death penalty does not support live timeout adjustment",
                    now,
                )
            try:
                new_total = self._resolve_new_total(timeout, extend_by, deadline, now)
            except (ValueError, TypeError) as exc:
                return self._ack(False, CODE_INVALID, str(exc), now)

            self.timeout = new_total
            self.deadline = self.started_at + new_total
            self.revision += 1
            self.updated_at = now
            self._arm_locked()
            return self._ack(True, CODE_OK, None, now, applied=True)

    def _resolve_new_total(
        self, timeout: Any, extend_by: Any, deadline: Any, now: float
    ) -> float | int:
        supplied = [
            name
            for name, value in (("timeout", timeout), ("extend_by", extend_by), ("deadline", deadline))
            if value is not UNSET
        ]
        if not supplied:
            raise ValueError("one of timeout, extend_by or deadline is required")
        if len(supplied) > 1:
            raise ValueError("specify exactly one of timeout, extend_by or deadline")

        if timeout is not UNSET:
            total = _normalize_total_timeout(timeout)
            if total is None:
                raise ValueError("timeout must be a positive number of seconds from the execution start")
            return total

        if deadline is not UNSET:
            deadline_epoch = _coerce_epoch(deadline)
            total = deadline_epoch - self.started_at
            if not math.isfinite(total) or total <= 0:
                raise ValueError("deadline must be after this execution's start time")
            return total

        # extend_by: delta applied to the current effective total. A negative
        # delta shortens the limit (still measured from the original start).
        delta = float(extend_by)
        if not math.isfinite(delta):
            raise ValueError("extend_by must be a finite number of seconds")
        if self.timeout is None:
            if delta <= 0:
                raise ValueError("cannot shorten an execution that has no time limit; set timeout explicitly")
            return delta
        new_total = float(self.timeout) + delta
        if new_total <= 0:
            raise ValueError("shortening would make the time limit non-positive")
        return new_total

    def _ack(
        self,
        ok: bool,
        code: str,
        error: str | None,
        now: float,
        *,
        applied: bool = False,
    ) -> dict[str, Any]:
        response: dict[str, Any] = {
            "status": CODE_OK if ok else "error",
            "ok": ok,
            "applied": applied,
            "code": code,
            "error": error,
            "state": self.status_dict(now=now),
        }
        return response


# --------------------------------------------------------------------------- #
# Horse-side command endpoint
# --------------------------------------------------------------------------- #


def build_control_connection(worker_connection: Redis) -> Redis:
    """Build a fresh Redis client for the control thread.

    The work horse is a forked copy of the worker and inherits its connection
    socket; the control endpoint must use its own connection (and never share
    the inherited socket with the parent or the job's finalization).
    """
    from .connections import get_connection_kwargs

    kwargs = get_connection_kwargs(worker_connection)
    if "path" in kwargs:
        kwargs["unix_socket_path"] = kwargs.pop("path")
    kwargs["decode_responses"] = True
    return Redis(**kwargs)


class TimeoutControlEndpoint:
    """Consumes per-execution timeout commands in the execution process."""

    def __init__(
        self,
        controller: ExecutionTimeoutController,
        connection: Redis,
        *,
        poll_block_ms: int = ENDPOINT_BLOCK_MS,
        command_ttl: int = DEFAULT_COMMAND_TTL,
    ):
        self.controller = controller
        self.connection = connection
        self.poll_block_ms = poll_block_ms
        self.command_ttl = command_ttl
        self.stream_key = get_command_stream_key(controller.job_id, controller.execution_id or "")
        self.status_key = get_status_key(controller.job_id, controller.execution_id or "")
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_id = "0"
        self._last_status_write = 0.0
        self._closed = False

    # -- lifecycle --------------------------------------------------------- #

    def start(self) -> TimeoutControlEndpoint:
        self._thread = threading.Thread(
            target=self._run, name=f"timeout-control-{self.controller.execution_id or 'job'}", daemon=True
        )
        self._thread.start()
        return self

    def stop(self, join_timeout: float = 0.2) -> None:
        self._stop_event.set()
        # Closing the dedicated control connection unblocks a thread that is
        # parked in XREAD immediately, so job finalization/process exit is not
        # delayed by the polling block.
        if not self._closed:
            self._closed = True
            with contextlib.suppress(Exception):
                self.connection.close()
        thread = self._thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(timeout=join_timeout)

    # -- loop -------------------------------------------------------------- #

    def _run(self) -> None:
        try:
            self._write_status()
            while not self._stop_event.is_set():
                try:
                    entries = self.connection.xread(
                        {self.stream_key: self._last_id},
                        block=self.poll_block_ms,
                        count=32,
                    )
                except Exception:  # noqa: BLE001 - control loop must survive Redis blips
                    logger.exception("timeout control endpoint: xread failed")
                    self._stop_event.wait(0.5)
                    continue
                if not entries:
                    self._refresh_status_if_due()
                    continue
                for _stream, messages in entries:
                    for entry_id, fields in messages:
                        self._last_id = _text(entry_id)
                        self._handle_entry(fields)
                self._write_status()
        except Exception:  # noqa: BLE001 - endpoint thread must not kill the horse
            logger.exception("timeout control endpoint exited with an error")
        finally:
            with contextlib.suppress(Exception):
                self._write_status()

    def process_once(self) -> int:
        """Drain all currently available commands once (used by tests/direct driving)."""
        processed = 0
        min_id = f"({self._last_id}" if self._last_id != "0" else "-"
        entries = self.connection.xrange(self.stream_key, min=min_id, max="+")
        for entry_id, fields in entries:
            self._last_id = _text(entry_id)
            self._handle_entry(fields)
            processed += 1
        if processed:
            self._write_status()
        return processed

    def _refresh_status_if_due(self) -> None:
        if time.time() - self._last_status_write >= STATUS_REFRESH_INTERVAL:
            self._write_status()

    # -- command handling -------------------------------------------------- #

    def _handle_entry(self, raw_fields: dict[Any, Any]) -> None:
        fields = {_text(k): _text(v) for k, v in raw_fields.items()}
        command_id = fields.get("id", "")
        op = fields.get("op", "")
        try:
            payload = json.loads(fields.get("payload") or "{}")
            if not isinstance(payload, dict):
                payload = {}
        except (json.JSONDecodeError, TypeError):
            payload = {}

        if op == OP_STATUS:
            response: dict[str, Any] = {
                "command_id": command_id,
                "status": CODE_OK,
                "ok": True,
                "code": CODE_OK,
                "state": self.controller.status_dict(),
            }
        elif op == OP_ADJUST:
            outcome = self.controller.apply_adjustment(
                timeout=payload.get("timeout", UNSET),
                extend_by=payload.get("extend_by", UNSET),
                deadline=payload.get("deadline", UNSET),
            )
            response = {"command_id": command_id, **outcome}
        else:
            response = {
                "command_id": command_id,
                "status": "error",
                "ok": False,
                "code": CODE_UNKNOWN_COMMAND,
                "error": f"unknown timeout-control command {op!r}",
            }
        self._write_response(command_id, response)
        self._write_status()
        logger.info(
            "timeout control: %s for execution %s/%s -> %s (%s)",
            op,
            self.controller.job_id,
            self.controller.execution_id,
            response.get("status"),
            response.get("code"),
        )

    # -- Redis writes ------------------------------------------------------ #

    def _write_response(self, command_id: str, response: dict[str, Any]) -> None:
        if not command_id:
            return
        key = get_response_key(self.controller.job_id, self.controller.execution_id or "", command_id)
        self.connection.set(key, json.dumps(response, default=str), ex=self.command_ttl)

    def _write_status(self) -> None:
        self._last_status_write = time.time()
        self.connection.set(
            self.status_key,
            json.dumps(self.controller.status_dict(), default=str),
            ex=self.command_ttl,
        )
        with contextlib.suppress(Exception):
            self.connection.expire(self.stream_key, self.command_ttl)


def _text(value: Any) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else str(value)


# --------------------------------------------------------------------------- #
# Client API (operator / caller side)
# --------------------------------------------------------------------------- #


def _resolve_execution(
    connection: Redis, job_id: str, execution_id: str | None
) -> tuple[str, str]:
    """Return ``(execution_id, worker_name)`` for the targeted execution."""
    from .exceptions import NoSuchJobError
    from .executions import Execution
    from .job import Job

    if execution_id:
        try:
            execution = Execution.fetch(id=execution_id, job_id=job_id, connection=connection)
        except ValueError as exc:
            raise ExecutionTimeoutNotActive(
                f"execution {execution_id!r} of job {job_id!r} is not running"
            ) from exc
        return execution.id, execution.worker_name

    try:
        job = Job.fetch(job_id, connection=connection)
    except NoSuchJobError as exc:
        raise ExecutionTimeoutNotActive(f"job {job_id!r} does not exist") from exc
    executions = job.get_executions()
    if not executions:
        raise ExecutionTimeoutNotActive(f"job {job_id!r} has no running execution")
    executions.sort(key=lambda e: e.created_at, reverse=True)
    current = executions[0]
    return current.id, current.worker_name


def get_execution_timeout_status(
    connection: Redis,
    job_id: str,
    execution_id: str | None = None,
    *,
    wait_for_status: float = 2.0,
) -> TimeoutStatus:
    """Inspect when one execution will time out.

    Reads the status snapshot written by the execution process. If the
    snapshot is not yet visible (the horse is still starting), briefly wait
    for it; as a last resort reconstruct the original deadline from the Job
    record.
    """
    exec_id, _worker = _resolve_execution(connection, job_id, execution_id)
    key = get_status_key(job_id, exec_id)
    deadline = time.time() + wait_for_status
    raw = connection.get(key)
    while raw is None and time.time() < deadline:
        time.sleep(COMMAND_POLL_INTERVAL)
        raw = connection.get(key)
    if raw is not None:
        return TimeoutStatus.from_dict(json.loads(_text(raw)))

    # Fallback for a worker that does not run the control endpoint: the Job's
    # recorded start + saved timeout describe the original armed deadline.
    from .job import Job

    job = Job.fetch(job_id, connection=connection)
    started = job.started_at.timestamp() if job.started_at else time.time()
    timeout = job.timeout or 180
    total = _normalize_total_timeout(timeout)
    status = TimeoutStatus(
        job_id=job_id,
        execution_id=exec_id,
        state=STATE_ARMED,
        started_at=started,
        timeout=total,
        deadline=started + total if total is not None else None,
        remaining=round((started + total - time.time()), 3) if total is not None else None,
        revision=0,
        updated_at=time.time(),
    )
    return status


# Job-centric alias: resolves the job's current (latest) execution.
get_job_timeout_status = get_execution_timeout_status


def get_effective_deadline(
    connection: Redis, job_id: str, execution_id: str | None
) -> tuple[float, float | int | None] | None:
    """Read the execution process's current effective deadline.

    Returns ``(deadline_epoch_seconds, total_timeout_from_start)`` from the
    live status snapshot, or ``None`` when no control snapshot exists (e.g. a
    worker without the control endpoint). The worker parent uses this so its
    own safety watchdog and heartbeat TTL follow an adjusted deadline rather
    than the job's originally saved timeout.
    """
    if not execution_id:
        return None
    raw = connection.get(get_status_key(job_id, execution_id))
    if raw is None:
        return None
    try:
        data = json.loads(_text(raw))
    except (json.JSONDecodeError, TypeError):
        return None
    deadline = data.get('deadline')
    if deadline is None:
        return None
    try:
        return float(deadline), data.get('timeout')
    except (TypeError, ValueError):
        return None


def _publish_and_wait(
    connection: Redis,
    job_id: str,
    execution_id: str,
    op: str,
    payload: dict[str, Any],
    *,
    command_id: str | None,
    wait: float,
) -> dict[str, Any]:
    command_id = command_id or uuid.uuid4().hex
    stream_key = get_command_stream_key(job_id, execution_id)
    response_key = get_response_key(job_id, execution_id, command_id)

    existing = connection.get(response_key)
    if existing is not None:
        return json.loads(_text(existing))

    entry = {
        "id": command_id,
        "op": op,
        "payload": json.dumps(payload, default=str),
        "published_at": datetime.now(timezone.utc).isoformat(),
    }
    connection.xadd(stream_key, entry)
    connection.expire(stream_key, DEFAULT_COMMAND_TTL)

    deadline = time.time() + wait
    while time.time() < deadline:
        raw = connection.get(response_key)
        if raw is not None:
            return json.loads(_text(raw))
        time.sleep(COMMAND_POLL_INTERVAL)

    # The horse did not answer. Classify the target so callers get an explicit
    # "cannot take effect" instead of a silent timeout when the execution ended.
    try:
        _resolve_execution(connection, job_id, execution_id)
        still_running = True
    except ExecutionTimeoutNotActive:
        still_running = False
    if not still_running:
        raise ExecutionTimeoutNotActive(
            f"execution {execution_id!r} of job {job_id!r} is no longer running; "
            "the adjustment could not be applied"
        )
    raise TimeoutControlAckTimeout(
        f"the worker running execution {execution_id!r} of job {job_id!r} did not "
        f"acknowledge the timeout command within {wait:.1f}s"
    )


def adjust_execution_timeout(
    connection: Redis,
    job_id: str,
    execution_id: str | None = None,
    timeout: Any = UNSET,
    *,
    extend_by: Any = UNSET,
    deadline: Any = UNSET,
    command_id: str | None = None,
    wait: float = DEFAULT_ACK_TIMEOUT,
    raise_on_error: bool = False,
) -> dict[str, Any]:
    """Adjust the effective time limit of one explicit execution.

    The new limit is ``timeout`` total seconds measured from the execution's
    start (the shortening basis required by the contract). Alternatively
    pass ``extend_by`` (seconds added to the current total; negative shortens)
    or an absolute ``deadline`` (epoch seconds or timezone-aware datetime).

    Returns the execution process's acknowledgement::

        {"status": "ok", "ok": true, "applied": true, "code": "ok",
         "state": {"state": "armed", "deadline": ..., "remaining": ..., ...}}

    When the execution has already succeeded/failed/timed out, the
    acknowledgement is ``{"status": "error", "code": "execution_terminal" /
    "timeout_expired" / "execution_not_active", ...}``. With
    ``raise_on_error=True`` (or via :func:`adjust_execution_timeout_strict`)
    a :class:`TimeoutAdjustmentRejected` /
    :class:`ExecutionTimeoutNotActive` is raised instead.
    """
    # Allow the job-centric positional form adjust(conn, job_id, total_timeout)
    # as well as the explicit-execution form adjust(conn, job_id, execution_id, timeout=...).
    if isinstance(execution_id, (int, float)) and timeout is UNSET:
        timeout = execution_id
        execution_id = None

    exec_id, _worker = _resolve_execution(connection, job_id, execution_id)

    payload: dict[str, Any] = {}
    if timeout is not UNSET:
        payload["timeout"] = timeout
    if extend_by is not UNSET:
        payload["extend_by"] = extend_by
    if deadline is not UNSET:
        payload["deadline"] = _deadline_value(deadline)

    response = _publish_and_wait(
        connection, job_id, exec_id, OP_ADJUST, payload,
        command_id=command_id, wait=wait,
    )
    if raise_on_error and not response.get("ok"):
        code = response.get("code", CODE_TERMINAL)
        exc_cls = ExecutionTimeoutNotActive if code == CODE_NOT_ACTIVE else TimeoutAdjustmentRejected
        raise exc_cls(response.get("error") or "timeout adjustment did not take effect", code=code, response=response)
    return response


def adjust_execution_timeout_strict(
    connection: Redis,
    job_id: str,
    execution_id: str | None = None,
    timeout: Any = UNSET,
    *,
    extend_by: Any = UNSET,
    deadline: Any = UNSET,
    command_id: str | None = None,
    wait: float = DEFAULT_ACK_TIMEOUT,
) -> dict[str, Any]:
    """Like :func:`adjust_execution_timeout` but raises if the change did not apply."""
    return adjust_execution_timeout(
        connection,
        job_id,
        execution_id,
        timeout,
        extend_by=extend_by,
        deadline=deadline,
        command_id=command_id,
        wait=wait,
        raise_on_error=True,
    )


def extend_execution_timeout(
    connection: Redis,
    job_id: str,
    seconds: float,
    execution_id: str | None = None,
    *,
    command_id: str | None = None,
    wait: float = DEFAULT_ACK_TIMEOUT,
    raise_on_error: bool = False,
) -> dict[str, Any]:
    """Extend one execution's current total limit by ``seconds``."""
    return adjust_execution_timeout(
        connection,
        job_id,
        execution_id,
        extend_by=seconds,
        command_id=command_id,
        wait=wait,
        raise_on_error=raise_on_error,
    )


def shorten_execution_timeout(
    connection: Redis,
    job_id: str,
    total_timeout: float,
    execution_id: str | None = None,
    *,
    command_id: str | None = None,
    wait: float = DEFAULT_ACK_TIMEOUT,
    raise_on_error: bool = False,
) -> dict[str, Any]:
    """Shorten one execution to ``total_timeout`` seconds from its start."""
    return adjust_execution_timeout(
        connection,
        job_id,
        execution_id,
        timeout=total_timeout,
        command_id=command_id,
        wait=wait,
        raise_on_error=raise_on_error,
    )


# Job-centric aliases (resolve the job's current execution automatically).
adjust_job_timeout = adjust_execution_timeout
extend_job_timeout = extend_execution_timeout
shorten_job_timeout = shorten_execution_timeout

# Additional naming aliases used across the control surface.
adjust_timeout = adjust_execution_timeout
set_execution_timeout = adjust_execution_timeout
update_execution_timeout = adjust_execution_timeout
set_job_timeout = adjust_job_timeout
get_timeout_status = get_execution_timeout_status
inspect_execution_timeout = get_execution_timeout_status
extend_timeout = extend_execution_timeout
shorten_timeout = shorten_execution_timeout


def adjust_running_job_timeout(
    connection: Redis,
    job_id: str,
    timeout: Any = UNSET,
    execution_id: str | None = None,
    *,
    extend_by: Any = UNSET,
    deadline: Any = UNSET,
    command_id: str | None = None,
    wait: float = DEFAULT_ACK_TIMEOUT,
    raise_on_error: bool = False,
) -> dict[str, Any]:
    """Job-first convenience alias for :func:`adjust_execution_timeout`.

    Accepts ``(connection, job_id, new_total_timeout)`` and resolves the
    job's current execution automatically.
    """
    return adjust_execution_timeout(
        connection,
        job_id,
        execution_id,
        timeout,
        extend_by=extend_by,
        deadline=deadline,
        command_id=command_id,
        wait=wait,
        raise_on_error=raise_on_error,
    )


def query_execution_timeout(
    connection: Redis,
    job_id: str,
    execution_id: str | None = None,
    *,
    wait: float = DEFAULT_ACK_TIMEOUT,
) -> dict[str, Any]:
    """Ask the execution process for its authoritative live timeout status."""
    exec_id, _worker = _resolve_execution(connection, job_id, execution_id)
    command_id = uuid.uuid4().hex
    return _publish_and_wait(
        connection, job_id, exec_id, OP_STATUS, {}, command_id=command_id, wait=wait
    )


def _deadline_value(deadline: Any) -> Any:
    if isinstance(deadline, datetime):
        return deadline.timestamp()
    return deadline
