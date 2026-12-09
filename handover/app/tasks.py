"""业务任务实现与 RQ 执行包装器。

包装器职责 (按顺序):
  1. 预约门槛: 未到 scheduled_at 的任务重新挂回 ScheduledJobRegistry, 绝不提前执行;
  2. 领取栅栏: FamilyStore.claim_start 原子领取, 终结态/他人持有时绝不重复执行;
  3. 执行 + 心跳: 长任务续租, 工作进程死亡后租约可被同工位其他进程接管;
  4. 终结写回: 仅持有有效 token 的执行能写入最终结果;
  5. 依赖传播: 按原依赖合同决定下游 WAITING->QUEUED / FAILED / CANCELED。
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Any, Callable

from rq import get_current_job

from .stations import STATIONS, Station
from .store import FamilyStore, JobRecord

log = logging.getLogger("handover.tasks")
LEASE_SECS = 45.0
REQUEUE_DELAY_SECS = 2.0


# --------------------------------------------------------------------------- #
# 三类真实业务任务
# --------------------------------------------------------------------------- #
def _step(kind: str, record: JobRecord) -> dict[str, Any]:
    payload = record.payload or {}
    # 测试屏障: 命名的 threading.Event, 场景脚本可在接续完成后再放行
    barrier = payload.get("barrier")
    if barrier:
        import os

        import redis as _redis

        _r = _redis.Redis.from_url(os.environ.get(f"BARRIER_REDIS_{record.station}", "")) \
            if os.environ.get(f"BARRIER_REDIS_{record.station}") else None
        if _r is not None:
            # 基于 Redis 的跨进程屏障: 轮询 key, 由测试 SET 放行
            deadline = time.time() + 120
            while time.time() < deadline and not _r.get(f"barrier:{barrier}"):
                time.sleep(0.1)
    duration = float(payload.get("duration", 0.0))
    if duration > 0:
        time.sleep(duration)
    if payload.get("fail"):
        raise RuntimeError(f"{kind} task {record.key} of family {record.family_id} failed by contract")
    return {
        "kind": kind,
        "family_id": record.family_id,
        "job_key": record.key,
        "output": payload.get("output", f"{kind}-done"),
        "station": record.station,
        "finished_at": time.time(),
    }


def prep_task(record: JobRecord) -> dict[str, Any]:
    return _step("prep", record)


def review_task(record: JobRecord) -> dict[str, Any]:
    result = _step("review", record)
    result["depends_on"] = list(record.depends_on)
    result["allow_dependency_failure"] = record.allow_dependency_failure
    return result


def pack_task(record: JobRecord) -> dict[str, Any]:
    return _step("pack", record)


TASK_REGISTRY: dict[str, Callable[[JobRecord], dict[str, Any]]] = {
    "prep": prep_task,
    "review": review_task,
    "pack": pack_task,
}


def _station_of_connection(conn) -> Station:
    if conn is not None:
        url = conn.connection_pool.connection_kwargs
        host = url.get("host", "127.0.0.1")
        port = int(url.get("port", 6379))
        for st in STATIONS.all():
            if f"{host}:{port}" in st.redis_url:
                return st
    return STATIONS.all()[0]


# --------------------------------------------------------------------------- #
# RQ 包装器
# --------------------------------------------------------------------------- #
def _reschedule(orchestrator, record: JobRecord, delay: float) -> None:
    """重新投递: 预约未到期 -> 定时; 其他暂不可执行 -> 短延迟后回到队列。"""
    rq_job = get_current_job()
    orchestrator.dispatch_rq(record, delay=delay, reuse_rq_id=(rq_job.id if rq_job else None))


def run_job(family_id: str, job_key: str, _producer_tag: str = "") -> dict[str, Any]:
    """RQ 工作进程入口。所有业务任务都经此包装, RQ 只做投递/调度载体。"""
    from .orchestrator import Orchestrator  # 延迟导入避免循环依赖

    rq_job = get_current_job()
    conn = rq_job.connection if rq_job is not None else None
    station = _station_of_connection(conn)
    store = FamilyStore(conn, station.name)
    orch = Orchestrator(store)
    worker_id = rq_job.worker_name if rq_job is not None else f"adhoc@{station.name}"

    record = store.get_job(family_id, job_key)

    # 1) 预约门槛: 未到期绝不执行, 重新挂回定时注册表 ------------------------ #
    now = time.time()
    if record.scheduled_at is not None and record.scheduled_at > now:
        log.info("job %s/%s not due until %.3f (now %.3f), re-scheduling",
                 family_id, job_key, record.scheduled_at, now)
        _reschedule(orch, record, delay=record.scheduled_at - now)
        return {"outcome": "rescheduled", "until": record.scheduled_at}

    # 2) 原子领取栅栏 ------------------------------------------------------- #
    rc, holder = store.claim_start(family_id, job_key, worker_id, lease_secs=LEASE_SECS)
    if rc == 1:
        pass
    elif rc == 0:
        log.warning("job %s/%s already held by %s, skipping this delivery",
                    family_id, job_key, holder)
        return {"outcome": "already_claimed", "holder": holder}
    elif rc == -1:
        log.info("job %s/%s already terminal, skipping duplicate delivery", family_id, job_key)
        return {"outcome": "terminal"}
    else:
        # WAITING/SCHEDULED 被过早投递: 按真实门槛计算延迟, 交还给协调器重新排队,
        # 既不永久等待也不提前执行
        log.warning("job %s/%s not dispatchable yet (rc=%s), re-queuing", family_id, job_key, rc)
        if record.scheduled_at is not None and record.scheduled_at > time.time():
            delay = record.scheduled_at - time.time()
        else:
            delay = REQUEUE_DELAY_SECS
        _reschedule(orch, record, delay=delay)
        return {"outcome": "redelivered_later"}

    record = store.get_job(family_id, job_key)
    token = record.claim_token
    assert token is not None

    # 3) 心跳线程 ----------------------------------------------------------- #
    stop = threading.Event()

    def _beat() -> None:
        while not stop.wait(LEASE_SECS / 3):
            rc_hb = store.heartbeat(family_id, job_key, token, lease_secs=LEASE_SECS)
            if rc_hb != 1:
                log.warning("heartbeat lost for %s/%s (rc=%s); abandoning execution",
                            family_id, job_key, rc_hb)
                stop.set()
                return

    hb = threading.Thread(target=_beat, name=f"hb-{job_key}", daemon=True)
    hb.start()
    terminal = "SUCCEEDED"
    result: Any = None
    error: str | None = None
    try:
        if stop.is_set():
            raise RuntimeError("lease lost before task started")
        result = TASK_REGISTRY[record.kind](record)
    except Exception as exc:  # noqa: BLE001 - 业务失败必须落盘并继续合同流转
        terminal = "FAILED"
        error = f"{type(exc).__name__}: {exc}"
        log.warning("task %s/%s failed: %s", family_id, job_key, error)
    finally:
        stop.set()
        hb.join(timeout=5)

    # 4) 终结写回 (栅栏会拒绝已被接管的旧持有者) ----------------------------- #
    rc_fin = store.claim_finish(family_id, job_key, token, terminal, result, error)
    if rc_fin != 1:
        log.warning("finish rejected for %s/%s (rc=%s): lease was reclaimed, "
                    "discarding this execution's outcome", family_id, job_key, rc_fin)
        return {"outcome": "finish_rejected"}

    record = store.get_job(family_id, job_key)

    # 5) 依赖合同传播 + 跨库转发 (接续期间旧工位完成的任务) ------------------ #
    propagated = orch.after_job_finished(record)
    return {
        "outcome": terminal.lower(),
        "result": result,
        "error": error,
        "propagated": propagated,
    }
