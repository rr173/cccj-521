"""Shared pytest/unittest fixtures built on fakeredis (Lua enabled via lupa)."""

from __future__ import annotations

import fakeredis


def make_redis():
    """A fresh, isolated in-memory Redis with full scripting support."""
    server = fakeredis.FakeServer()
    return fakeredis.FakeStrictRedis(server=server)


def make_two_redis():
    """Two independent Redis servers, mimicking the two-source deployment."""
    return make_redis(), make_redis()
