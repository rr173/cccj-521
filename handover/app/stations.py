"""工位目录: 每个工位对应一台独立 Redis 服务与一组 RQ 工作进程。"""
from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Station:
    name: str
    redis_url: str
    queue_name: str

    @property
    def display(self) -> str:
        return f"{self.name}({self.redis_url})"


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


# 两台相互独立的 Redis 服务 (不同端口/进程, 数据不共享)。
STATION_A = Station(
    name="A",
    redis_url=_env("STATION_A_REDIS_URL", "redis://127.0.0.1:6379/0"),
    queue_name="rq:station-a",
)
STATION_B = Station(
    name="B",
    redis_url=_env("STATION_B_REDIS_URL", "redis://127.0.0.1:6380/0"),
    queue_name="rq:station-b",
)


class StationCatalog:
    def __init__(self) -> None:
        self._stations: dict[str, Station] = {s.name: s for s in (STATION_A, STATION_B)}

    def get(self, name: str) -> Station:
        try:
            return self._stations[name]
        except KeyError:
            raise KeyError(f"unknown station {name!r}, known: {sorted(self._stations)}")

    def all(self) -> list[Station]:
        return [STATION_A, STATION_B]

    def other(self, name: str) -> Station:
        return STATION_B if name == STATION_A.name else STATION_A


STATIONS = StationCatalog()
