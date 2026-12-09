"""工位生产者进程。

每个工位一个生产者, 对外提供该工位的接收能力; 即使另一工位正在执行接续,
本工位仍可持续接收新工单 (写入本工位自己的 Redis)。
生产者直接通过 Orchestrator 落库, 不经 HTTP, 与 API 进程互为独立容器。

环境变量: STATION=A|B
"""
from __future__ import annotations

import logging
import os

from .orchestrator import Orchestrator
from .stations import STATIONS
from .store import ContractViolation, FamilyStore

log = logging.getLogger("handover.producer")


class Producer:
    def __init__(self) -> None:
        self.station = STATIONS.get(os.environ.get("STATION", "A"))
        self.store = FamilyStore(Orchestrator._connect(self.station), self.station.name)
        self.orch = Orchestrator(self.store)
        other = STATIONS.other(self.station.name)
        self.other_store = FamilyStore(Orchestrator._connect(other), other.name)

    def accept(self, family_id: str, work_order: str, jobs: list[dict]) -> dict:
        # 接收窗口内的新工单: 归本工位, 目录双写另一库保证全局可查
        def _dual_write(fid: str, entry: dict) -> None:
            self.other_store.directory_put(fid, entry)

        entry = self.orch.create_family(family_id, work_order, jobs, directory_writer=_dual_write)
        log.info("accepted family %s (%d jobs) on station %s",
                 family_id, len(jobs), self.station.name)
        return entry


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    p = Producer()
    log.info("producer for station %s ready (redis=%s)", p.station.name, p.station.redis_url)
    # 生产者是常驻服务对象, 真实部署中由 API/消息驱动; 这里保活并暴露健康探针
    import threading

    threading.Event().wait()
