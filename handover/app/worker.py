"""工作进程容器入口。

每个容器:
  - 绑定一台工位 Redis 上的 RQ 队列 (SimpleWorker, 同进程执行, 行为确定);
  - 调度线程: 把 ScheduledJobRegistry 中到期的预约任务移入队列 —— 未到期绝不提前;
  - 对账线程: 租约回收、丢失投递补投、接续期间跨库终态补拉、迁移收口。

环境变量:
  STATION=A|B           绑定工位
  WORKER_NAME=...       容器内唯一名 (默认自动生成)
"""
from __future__ import annotations

import logging
import os
import signal
import threading
import time

from rq import Queue
from rq.registry import ScheduledJobRegistry
from rq.worker import SimpleWorker

from .orchestrator import RECONCILE_INTERVAL_SECS, Orchestrator
from .stations import STATIONS
from .store import FamilyStore

log = logging.getLogger("handover.worker")
SCHEDULER_INTERVAL_SECS = 0.5


class StationWorker:
    def __init__(self) -> None:
        station_name = os.environ.get("STATION", "A")
        self.station = STATIONS.get(station_name)
        self.name = os.environ.get("WORKER_NAME") or f"worker-{station_name}-{os.getpid()}-{id(self):x}"
        self.conn = Orchestrator._connect(self.station)
        self.queue = Queue(self.station.queue_name, connection=self.conn)
        self.registry = ScheduledJobRegistry(queue=self.queue)
        self.store = FamilyStore(self.conn, self.station.name)
        self.orch = Orchestrator(self.store)
        self._stop = threading.Event()
        self.worker = SimpleWorker([self.queue], connection=self.conn, name=self.name)

    # -- 调度线程: 仅搬运 *已到期* 的预约任务, 未到期绝不提前 --------------- #
    def _scheduler_loop(self) -> None:
        from rq.job import Job

        while not self._stop.wait(SCHEDULER_INTERVAL_SECS):
            try:
                due_ids = self.registry.get_jobs_to_schedule()
                if not due_ids:
                    continue
                jobs = Job.fetch_many(due_ids, connection=self.conn)
                with self.conn.pipeline() as pipe:
                    for job_id, job in zip(due_ids, jobs):
                        if job is None:
                            pipe.zrem(self.registry.key, job_id)  # 僵尸条目清理
                            continue
                        pipe.zrem(self.registry.key, job_id)
                        self.queue._enqueue_job(job, pipeline=pipe)
                    pipe.execute()
                # 同步逻辑状态机: SCHEDULED -> QUEUED (仅到期任务会走到这里)
                for job in jobs:
                    if job is None or len(job.args) < 2:
                        continue
                    fid, key = job.args[0], job.args[1]
                    try:
                        rec = self.store.get_job(fid, key)
                    except Exception:  # noqa: BLE001
                        continue
                    if rec.state == "SCHEDULED":
                        rec.state = "QUEUED"
                        rec.rq_id = job.id
                        self.store.update_job(fid, rec)
                log.info("[%s] scheduler enqueued due jobs: %s", self.name, due_ids)
            except Exception:  # noqa: BLE001
                log.exception("scheduler loop error")

    # -- 对账线程: 兜底收敛, 保证不永久等待/不重复领取 ---------------------- #
    def _reconcile_loop(self) -> None:
        while not self._stop.wait(RECONCILE_INTERVAL_SECS):
            try:
                summary = self.orch.reconcile_once()
                if any(summary.values()):
                    log.info("[%s] reconcile: %s", self.name, summary)
            except Exception:  # noqa: BLE001
                log.exception("reconcile loop error")

    def run(self) -> None:
        sched = threading.Thread(target=self._scheduler_loop, name="scheduler", daemon=True)
        recon = threading.Thread(target=self._reconcile_loop, name="reconcile", daemon=True)
        sched.start()
        recon.start()

        def _graceful(signum, _frame) -> None:
            log.info("[%s] signal %s received, shutting down", self.name, signum)
            self._stop.set()
            self.worker.request_stop()

        signal.signal(signal.SIGTERM, _graceful)
        signal.signal(signal.SIGINT, _graceful)
        log.info("[%s] starting on station %s queue=%s", self.name, self.station.name, self.queue.name)
        self.worker.work(with_scheduler=False)
        self._stop.set()
        log.info("[%s] exited", self.name)


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    StationWorker().run()
