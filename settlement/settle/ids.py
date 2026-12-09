"""Deterministic, source-scoped identifiers."""

from __future__ import annotations

import hashlib


def normalize_source(source: str) -> str:
    """Sources are short opaque labels (e.g. ``A``, ``B``)."""
    if not isinstance(source, str) or not source:
        raise ValueError('source must be a non-empty string')
    s = source.strip()
    if not s or any(c in s for c in ' \t\r\n/:'):
        raise ValueError(f'invalid source label: {source!r}')
    return s


def notification_id(source: str, job_id: str, terminal_status: str) -> str:
    """Stable id of the single settlement notification for one job's terminal state.

    The same job id in two different sources yields different notification ids,
    so jobs sharing an id across the two Redis deployments are settled separately.
    Deterministic on purpose: a re-created terminal event resolves to the same
    notification and can never produce a second record.
    """
    source = normalize_source(source)
    if not isinstance(job_id, str) or not job_id:
        raise ValueError('job_id must be a non-empty string')
    if terminal_status not in ('finished', 'failed'):
        raise ValueError(f'terminal_status must be finished|failed, got {terminal_status!r}')
    digest = hashlib.sha1(f'{source}\x1f{job_id}\x1f{terminal_status}'.encode('utf-8')).hexdigest()
    return f'ntf-{source}-{digest}'
