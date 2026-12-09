"""Demo business tasks used by producers/workers and the end-to-end drills.

These are ordinary one-shot RQ jobs. Behaviour can be steered through keyword
arguments (serialized on the job) so a drill can force failures/retries without
side channels.
"""

from __future__ import annotations

import os
import time

from rq import Retry, get_current_job


def echo(*args, **kwargs):
    """Trivial successful job."""
    job = get_current_job()
    return {'job_id': job.id, 'args': list(args), 'kwargs': kwargs}


def slow_echo(delay: float = 0.2, **kwargs):
    """A job that takes some wall-clock time, used to overlap a cutover."""
    time.sleep(max(0.0, float(delay)))
    job = get_current_job()
    return {'job_id': job.id, 'slept': delay}


def flaky(fail_times: int = 1, **kwargs):
    """Fails the first ``fail_times`` executions, then succeeds.

    Relies on RQ ``Retry`` (configured at enqueue). Intermediate failures must
    not produce settlement notifications; only the final success does.
    """
    job = get_current_job()
    attempt = int(job.meta.get('attempt', 0)) + 1
    job.meta['attempt'] = attempt
    job.save_meta()
    if attempt <= int(fail_times):
        raise RuntimeError(f'flaky transient failure on attempt {attempt}')
    return {'job_id': job.id, 'attempts': attempt, 'ok': True}


def always_failing(**kwargs):
    """Fails on every attempt; with retries it eventually reaches terminal FAILED."""
    raise RuntimeError('permanent business failure')


def returns_retry_then_fail(**kwargs):
    """Returns Retry until RQ exhausts it; ends FAILED via the no-callback path.

    Used to prove the reconciler backfills the settlement notification for the
    retry-exhausted terminal failure that never fires a failure callback.
    """
    return Retry(max=int(os.environ.get('DEMO_RETRY_MAX', '2')), interval=0)
