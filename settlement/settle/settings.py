"""Process-wide settlement configuration.

Worker processes are long-lived and each serves exactly one source. They
register a :class:`~settle.manager.SettlementManager` for the connection they
use; the RQ terminal callbacks then resolve the right manager from the job's
connection. Registration is keyed by the connection's connection pool, which is
stable for a given Redis client.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from redis import Redis

    from .manager import SettlementManager

_REGISTRY: dict[object, 'SettlementManager'] = {}
# Fallback when a connection has no explicit registration (single-source process).
_DEFAULT: 'SettlementManager | None' = None


def register_manager(manager: 'SettlementManager', *, default: bool | None = None) -> 'SettlementManager':
    global _DEFAULT
    key = manager.connection.connection_pool
    _REGISTRY[key] = manager
    if default or (_DEFAULT is None and len(_REGISTRY) == 1):
        _DEFAULT = manager
    return manager


def get_manager_for_connection(connection: 'Redis', queue_name: str | None = None) -> 'SettlementManager':
    key = connection.connection_pool
    manager = _REGISTRY.get(key)
    if manager is not None:
        return manager
    if _DEFAULT is not None:
        return _DEFAULT
    raise RuntimeError(
        'no SettlementManager registered for this connection; '
        'call settle.settings.register_manager(manager) in the worker bootstrap'
    )


def reset_registry() -> None:
    """Test helper."""
    _REGISTRY.clear()
    global _DEFAULT
    _DEFAULT = None


def env_sources() -> dict[str, str]:
    """Map source labels to Redis URLs from SETTLE_REDIS_URLS (``A=url,B=url``)."""
    raw = os.environ.get('SETTLE_REDIS_URLS', '')
    out: dict[str, str] = {}
    for item in raw.split(','):
        item = item.strip()
        if not item or '=' not in item:
            continue
        source, url = item.split('=', 1)
        out[source.strip()] = url.strip()
    return out
