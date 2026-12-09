"""编排层: 依赖合同、RQ 投递、在线接续与对账收敛。

接续 (handover) 语义:
  - 以 (family_id) 为单位整体迁移逻辑状态机, 裸 RQ job id 不作为身份依据;
  - 已 STARTED 的任务留给旧工位跑完, 其终结结果跨库转发给新工位并继续传播;
  - QUEUED/WAITING/SCHEDULED 任务在新工位重新投递/预约, 未到期者仍不提前;
  - 迁移锁保证同一族同一时间只有一个接续动作, 重复请求幂等返回;
  - 新工位 reconcile 循环兜底: 租约回收、丢失投递补投、跨库终态补同步,
    因此任何消息丢失/进程死亡都不会让满足依赖的任务永久等待。
"""
from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import redis as redis_lib
from rq import Queue
from rq import timeout_control as tc
from rq.registry import ScheduledJobRegistry

from .stations import STATIONS, Station
from .store import (
    ACTIVE_STATES,
    DEFAULT_LEASE_SECS,
    ContractViolation,
    FamilyStore,
    JobRecord,
    TERMINAL_STATES,
    UnknownFamily,
    UnknownJob,
)
from .tasks import run_job

log = logging.getLogger("handover.orchestrator")

RQ_JOB_PREFIX = "rqjob"
RECONCILE_INTERVAL_SECS = 1.0
REAP_GRACE_SECS = 5.0


def rq_job_id(fid: str, key: str) -> str:
    # 族命名空间: 不同库里的相同裸任务 id 永远不会被当成同一逻辑任务。
    # RQ 3 仅允许字母/数字/下划线/短横, 故清洗后再附哈希防止清洗碰撞。
    import hashlib
    import re

    safe = re.sub(r"[^A-Za-z0-9_-]", "_", f"{fid}__{key}")[:180]
    digest = hashlib.sha1(f"{fid}:{key}".encode()).hexdigest()[:10]
    return f"{RQ_JOB_PREFIX}-{digest}-{safe}"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class HandoverResult:
    family_id: str
    source: str
    target: str
    generation: int
    migrated_jobs: dict[str, str]
    started_left_on_source: list[str] = field(default_factory=list)
    already_owner: bool = False

    def as_dict(self) -> dict[str, Any]:
        return self.__dict__.copy()


class Orchestrator:
    def __init__(self, store: FamilyStore) -> None:
        self.store = store
        self.station = STATIONS.get(store.station_name)

    # -- 连接/队列 --------------------------------------------------------- #
    @staticmethod
    def _connect(station: Station) -> redis_lib.Redis:
        return redis_lib.Redis.from_url(station.redis_url)

    def _queue(self) -> Queue:
        return Queue(self.station.queue_name, connection=self.store.r)

    # -- 族与任务创建 ------------------------------------------------------ #
    def create_family(
        self,
        family_id: str,
        work_order: str,
        jobs: list[dict[str, Any]],
        *,
        directory_writer=None,
    ) -> dict[str, Any]:
        if self.store.directory_get(family_id) is not None:
            raise ContractViolation(
                f"family {family_id!r} already exists", code="family_exists"
            )
        now = time.time()
        self.store.create_family(family_id, work_order, owner=self.station.name, generation=1)
        keys: set[str] = set()
        records: list[JobRecord] = []
        for spec in jobs:
            key = str(spec["key"])
            kind = str(spec["kind"])
            if key in keys:
                raise ContractViolation(f"duplicate job key {key!r}", code="duplicate_job")
            keys.add(key)
            if kind not in ("prep", "review", "pack"):
                raise ContractViolation(f"invalid kind {kind!r}")
            deps = tuple(str(d) for d in (spec.get("depends_on") or ()))
            record = JobRecord(
                family_id=family_id,
                key=key,
                kind=kind,
                state="WAITING",
                depends_on=deps,
                allow_dependency_failure=bool(spec.get("allow_dependency_failure", False)),
                scheduled_at=(float(spec["scheduled_at"]) if spec.get("scheduled_at") is not None else None),
                payload=dict(spec.get("payload") or {}),
                created_at=now,
                updated_at=now,
                station=self.station.name,
            )
            records.append(record)
        # 依赖引用必须闭合
        for rec in records:
            for dep in rec.depends_on:
                if dep not in keys:
                    raise ContractViolation(
                        f"job {rec.key!r} depends on unknown job {dep!r}",
                        code="dangling_dependency",
                    )
        for rec in records:
            self.store.add_job(family_id, rec)

        entry = {
            "family_id": family_id,
            "work_order": work_order,
            "owner": self.station.name,
            "generation": 1,
            "migrating": False,
            "migration_from": "",
            "migration_to": "",
            "updated_at": now,
        }
        self.store.directory_put(family_id, entry)
        if directory_writer is not None:
            # 双写另一台库的目录, 使任一工位都能回答工单归属
            directory_writer(family_id, entry)

        # 首轮投递: 无依赖/无预约的任务进入 RQ
        dispatched = self.dispatch_ready(family_id)
        entry["dispatched"] = dispatched
        return entry

    # -- 依赖合同 ---------------------------------------------------------- #
    def _deps_satisfied(self, rec: JobRecord, by_key: dict[str, JobRecord]) -> tuple[bool, str | None]:
        for dep_key in rec.depends_on:
            dep = by_key.get(dep_key)
            if dep is None:
                return False, f"missing dependency {dep_key}"
            if dep.state == "SUCCEEDED":
                continue
            if dep.state in ("FAILED", "CANCELED"):
                if rec.allow_dependency_failure:
                    continue  # 声明允许依赖失败: 依赖终结即可继续
                return False, dep_key  # 硬依赖失败: 本任务按合同取消
            return False, dep_key  # 依赖仍在流转
        return True, None

    def _family_status(self, records: list[JobRecord]) -> str:
        states = {r.state for r in records}
        if states <= TERMINAL_STATES:
            if "FAILED" in states or "CANCELED" in states:
                return "COMPLETED_WITH_FAILURES"
            return "COMPLETED"
        if "STARTED" in states:
            return "RUNNING"
        if "QUEUED" in states or "SCHEDULED" in states:
            return "IN_FLIGHT"
        return "WAITING"

    def dispatch_ready(self, family_id: str) -> list[str]:
        """把满足合同的 WAITING 任务投递出去 (幂等: 已投递/已终结者跳过)。"""
        records = self.store.list_jobs(family_id)
        by_key = {r.key: r for r in records}
        out: list[str] = []
        for rec in records:
            if rec.state != "WAITING":
                continue
            ok, _blocker = self._deps_satisfied(rec, by_key)
            if not ok:
                continue
            if rec.scheduled_at is not None and rec.scheduled_at > time.time():
                # 未到期: 按剩余预约时长挂定时注册表, 绝不提前
                self.dispatch_rq(rec, delay=rec.scheduled_at - time.time())
            else:
                self.dispatch_rq(rec)
            out.append(rec.key)
        return out

    def dispatch_rq(self, rec: JobRecord, *, delay: float | None = None,
                    reuse_rq_id: str | None = None) -> str:
        """向本工位 RQ 投递/预约一个逻辑任务。dispatching 标记保证幂等。"""
        q = self._queue()
        job_id = reuse_rq_id or rq_job_id(rec.family_id, rec.key)
        delay = max(0.0, delay or 0.0)
        producer_tag = f"producer@{self.station.name}"
        if delay > 0:
            scheduled_dt = utcnow() + timedelta(seconds=delay)
            rq_job = q.enqueue_at(
                scheduled_dt,
                run_job,
                rec.family_id,
                rec.key,
                producer_tag,
                job_id=job_id,
                result_ttl=3600,
                failure_ttl=3600,
            )
            target_state = "SCHEDULED"
        else:
            rq_job = q.enqueue(
                run_job,
                rec.family_id,
                rec.key,
                producer_tag,
                job_id=job_id,
                result_ttl=3600,
                failure_ttl=3600,
            )
            target_state = "QUEUED"
        rec.rq_id = rq_job.id
        rec.station = self.station.name
        if rec.state in ("WAITING", "SCHEDULED", "QUEUED"):
            rec.state = target_state
        self.store.update_job(rec.family_id, rec)
        log.info("dispatched %s/%s -> rq:%s state=%s delay=%.2f",
                 rec.family_id, rec.key, rq_job.id, rec.state, delay)
        return rq_job.id

    # -- 终结后的依赖传播 -------------------------------------------------- #
    def after_job_finished(self, rec: JobRecord) -> dict[str, list[str]]:
        """任务终结后按原依赖合同推进下游, 并在接续期间跨库转发终态。"""
        propagated: dict[str, list[str]] = {"queued": [], "canceled": [], "forwarded": []}
        meta = self.store.get_meta(rec.family_id)

        # 接续期间: 旧工位把终态转发给目标工位并触发那边的传播
        if meta.get("migration_to"):
            target = STATIONS.get(meta["migration_to"])
            tstore = FamilyStore(self._connect(target), target.name)
            if self._forward_terminal(tstore, rec):
                propagated["forwarded"].append(target.name)
            self._propagate_locally(rec.family_id, propagated)
            if self._family_all_terminal(rec.family_id):
                self._finalize_migration(rec.family_id, meta)
            return propagated

        self._propagate_locally(rec.family_id, propagated)
        return propagated

    def _propagate_locally(self, family_id: str, out: dict[str, list[str]]) -> None:
        records = self.store.list_jobs(family_id)
        by_key = {r.key: r for r in records}
        for rec in records:
            if rec.state != "WAITING":
                continue
            hard_failed = any(
                by_key[d].state in ("FAILED", "CANCELED")
                for d in rec.depends_on
                if d in by_key and not rec.allow_dependency_failure
            )
            if hard_failed:
                rec.state = "CANCELED"
                rec.error = "canceled by dependency contract"
                rec.finished_at = time.time()
                self.store.update_job(family_id, rec)
                out["canceled"].append(rec.key)
                continue
            ok, _ = self._deps_satisfied(rec, by_key)
            if ok:
                if rec.scheduled_at is not None and rec.scheduled_at > time.time():
                    self.dispatch_rq(rec, delay=rec.scheduled_at - time.time())
                else:
                    self.dispatch_rq(rec)
                out["queued"].append(rec.key)

    def _family_all_terminal(self, family_id: str) -> bool:
        return all(j.state in TERMINAL_STATES for j in self.store.list_jobs(family_id))

    def _forward_terminal(self, target_store: FamilyStore, rec: JobRecord) -> bool:
        """幂等跨库转发终态; 返回目标库是否发生了状态变更。"""
        try:
            existing = target_store.get_job(rec.family_id, rec.key)
        except UnknownJob:
            return False
        if existing.state in TERMINAL_STATES:
            return False
        # 目标侧可能还持有自己的 STARTED 栅栏 (理论上不会: STARTED 不重投); 清理之
        target_store.r.hdel(target_store._k_claim(rec.family_id), rec.key)
        target_store.update_job(rec.family_id, rec)
        # 目标侧传播
        out: dict[str, list[str]] = {"queued": [], "canceled": [], "forwarded": []}
        self._propagate_locally_on(target_store, rec.family_id, out)
        log.info("forwarded terminal %s/%s(%s) -> station %s, propagated=%s",
                 rec.family_id, rec.key, rec.state, target_store.station_name, out)
        return True

    def _propagate_locally_on(self, store: FamilyStore, family_id: str,
                              out: dict[str, list[str]]) -> None:
        records = store.list_jobs(family_id)
        by_key = {r.key: r for r in records}
        station = STATIONS.get(store.station_name)
        for rec in records:
            if rec.state != "WAITING":
                continue
            hard_failed = any(
                by_key[d].state in ("FAILED", "CANCELED")
                for d in rec.depends_on
                if d in by_key and not rec.allow_dependency_failure
            )
            if hard_failed:
                rec.state = "CANCELED"
                rec.error = "canceled by dependency contract"
                rec.finished_at = time.time()
                store.update_job(family_id, rec)
                out["canceled"].append(rec.key)
                continue
            ok, _ = self._deps_satisfied(rec, by_key)
            if ok:
                if rec.scheduled_at is not None and rec.scheduled_at > time.time():
                    Orchestrator(store).dispatch_rq(rec, delay=rec.scheduled_at - time.time())
                else:
                    Orchestrator(store).dispatch_rq(rec)
                out["queued"].append(rec.key)

    # -- 取消 -------------------------------------------------------------- #
    def cancel_job(self, family_id: str, key: str) -> JobRecord:
        rec = self.store.get_job(family_id, key)
        if rec.state in TERMINAL_STATES:
            raise ContractViolation(
                f"job {key!r} already {rec.state}", code="already_terminal"
            )
        if rec.state == "STARTED":
            raise ContractViolation(
                f"job {key!r} is running and cannot be canceled", code="job_running"
            )
        if rec.state == "QUEUED" and rec.rq_id:
            q = self._queue()
            rq_job = q.fetch_job(rec.rq_id)
            if rq_job is not None:
                rq_job.cancel()
        rec.state = "CANCELED"
        rec.error = "canceled by user"
        rec.finished_at = time.time()
        self.store.update_job(family_id, rec)
        out: dict[str, list[str]] = {"queued": [], "canceled": [], "forwarded": []}
        self._propagate_locally(family_id, out)
        return rec

    # -- 运行中执行的时限查看 / 在线调整 (仅针对明确的一次 RQ execution) ------ #
    def _rq_id_for_timeout(self, family_id: str, key: str) -> str:
        rec = self.store.get_job(family_id, key)
        if not rec.rq_id:
            raise ContractViolation(
                f"job {key!r} has no RQ delivery yet", code="not_dispatched"
            )
        return rec.rq_id

    def timeout_status(self, family_id: str, key: str, execution_id: str | None = None) -> dict[str, Any]:
        """Return when the currently executing attempt will time out."""
        rq_id = self._rq_id_for_timeout(family_id, key)
        try:
            status = tc.get_execution_timeout_status(
                self.store.r, rq_id, execution_id, wait_for_status=3.0
            )
        except tc.ExecutionTimeoutNotActive as exc:
            raise ContractViolation(str(exc), code="adjustment_ineffective") from exc
        return status.as_dict()

    def adjust_timeout(
        self,
        family_id: str,
        key: str,
        *,
        timeout: float | None = None,
        extend_by: float | None = None,
        deadline: float | str | None = None,
        execution_id: str | None = None,
    ) -> dict[str, Any]:
        """Extend/shorten this one execution's limit; the new total is measured
        from the execution start when ``timeout`` is given."""
        rq_id = self._rq_id_for_timeout(family_id, key)
        kwargs: dict[str, Any] = {}
        if timeout is not None:
            kwargs["timeout"] = timeout
        if extend_by is not None:
            kwargs["extend_by"] = extend_by
        if deadline is not None:
            if isinstance(deadline, str):
                from datetime import datetime, timezone

                parsed = datetime.fromisoformat(deadline.replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                kwargs["deadline"] = parsed.timestamp()
            else:
                kwargs["deadline"] = deadline
        if not kwargs:
            raise ContractViolation(
                "one of timeout, extend_by or deadline is required", code="bad_request"
            )
        try:
            response = tc.adjust_execution_timeout(
                self.store.r, rq_id, execution_id, wait=15.0, **kwargs
            )
        except tc.ExecutionTimeoutNotActive as exc:
            # The attempt already succeeded/failed/timed out (or the explicit
            # execution id belongs to a previous retry generation).
            raise ContractViolation(str(exc), code="adjustment_ineffective") from exc
        if not response.get("ok"):
            code = f"timeout_{response.get('code', 'rejected')}"
            raise ContractViolation(
                response.get("error") or "timeout adjustment did not take effect", code=code
            )
        return response

    # -- 查询 -------------------------------------------------------------- #
    def query(self, family_id: str) -> dict[str, Any]:
        entry = self.store.directory_get(family_id)
        if entry is None:
            raise UnknownFamily(f"family {family_id!r} not known to station {self.station.name}")
        try:
            meta = self.store.get_meta(family_id)
            records = self.store.list_jobs(family_id)
        except UnknownFamily:
            # 目录里有但本库没有族数据: 指向归属库
            return {
                "family_id": family_id,
                "known_to": self.station.name,
                "owner": entry.get("owner"),
                "resident_on": entry.get("owner"),
                "migrating": bool(entry.get("migrating")),
                "jobs": [],
                "family_status": "ELSEWHERE",
                "generation": entry.get("generation"),
                "work_order": entry.get("work_order"),
            }
        status = self._family_status(records)
        return {
            "family_id": family_id,
            "work_order": meta.get("work_order"),
            "known_to": self.station.name,
            "owner": meta.get("owner"),
            "resident_on": meta.get("migration_to") or meta.get("owner"),
            "migrating": bool(meta.get("migration_to")),
            "migration_from": meta.get("migration_from") or "",
            "migration_to": meta.get("migration_to") or "",
            "generation": int(meta.get("generation", 1)),
            "family_status": status,
            "jobs": [j.public_dict() for j in records],
        }

    # -- 在线接续 ---------------------------------------------------------- #
    def handover(self, family_id: str, target_name: str) -> HandoverResult:
        target = STATIONS.get(target_name)
        if target.name == self.station.name:
            raise ContractViolation("target station must differ from current owner",
                                    code="same_station")
        lock_token = uuid.uuid4().hex
        if not self.store.acquire_migration_lock(family_id, lock_token):
            raise ContractViolation(
                f"family {family_id!r} has an in-progress handover", code="handover_in_progress"
            )
        try:
            entry = self.store.require_directory(family_id)
            meta = self.store.get_meta(family_id)
            # 幂等: 目录显示族已归属目标且无进行中的迁移 (无论请求打到哪个库),
            # 直接返回当前视图, 不产生新代际
            if entry.get("owner") == target.name and not entry.get("migrating"):
                return HandoverResult(
                    family_id=family_id, source=self.station.name, target=target.name,
                    generation=entry.get("generation", 1), migrated_jobs={}, already_owner=True,
                )
            # 已在目标库终结的族再次请求接续: 同样幂等收口, 不产生新代际
            # 已在目标库终结的族再次请求接续: 幂等收口, 不产生新代际
            tconn = self._connect(target)
            tstore = FamilyStore(tconn, target.name)
            tstore.ping()
            try:
                t_jobs = tstore.list_jobs(family_id)
                t_meta = tstore.get_meta(family_id)
            except UnknownFamily:
                t_jobs, t_meta = [], None
            if (t_jobs and all(j.state in TERMINAL_STATES for j in t_jobs)
                    and t_meta and not t_meta.get("migration_to")):
                return HandoverResult(
                    family_id=family_id, source=self.station.name, target=target.name,
                    generation=int(t_meta.get("generation", entry.get("generation", 1))),
                    migrated_jobs={j.key: j.state for j in t_jobs},
                    already_owner=True,
                )

            # 1) 标记迁移中 (源 + 目标双写目录)
            generation = int(meta.get("generation", 1)) + 1
            self.store.set_meta(
                family_id, migration_to=target.name, generation=generation,
            )
            dir_entry = dict(entry)
            dir_entry.update({
                "migrating": True,
                "migration_from": self.station.name,
                "migration_to": target.name,
                "generation": generation,
                "updated_at": time.time(),
            })
            self.store.directory_put(family_id, dir_entry)
            tstore.directory_put(family_id, dir_entry)
            try:
                tstore.get_meta(family_id)
            except UnknownFamily:
                # 目标库全新族: 建元数据
                tstore.create_family(
                    family_id, meta.get("work_order", family_id),
                    owner=self.station.name, generation=generation,
                )
            tstore.set_meta(family_id, migration_from=self.station.name,
                            migration_to=target.name, generation=generation)

            # 2) 逐任务复制逻辑状态并在目标侧重建投递
            migrated: dict[str, str] = {}
            started_left: list[str] = []
            for rec in self.store.list_jobs(family_id):
                raw = rec.to_json()
                tstore.put_job_raw(family_id, rec.key, raw)
                trec = tstore.get_job(family_id, rec.key)
                if trec.state in TERMINAL_STATES:
                    migrated[rec.key] = trec.state
                    continue
                if trec.state == "STARTED":
                    # 已启动的旧工作继续在源工位执行, 终结后跨库转发
                    started_left.append(rec.key)
                    migrated[rec.key] = "STARTED_ON_SOURCE"
                    continue
                if trec.state == "SCHEDULED" or (
                    trec.scheduled_at is not None and trec.scheduled_at > time.time()
                ):
                    # 未到期预约: 按原预约时刻重建, 绝不提前
                    delay = max(0.0, trec.scheduled_at - time.time())
                    Orchestrator(tstore).dispatch_rq(trec, delay=delay)
                    migrated[rec.key] = "RESCHEDULED"
                    continue
                if trec.state == "QUEUED":
                    # 旧投递作废: 源侧 RQ 里残留的消息即便被领到也会被栅栏/状态机拒绝
                    Orchestrator(tstore).dispatch_rq(trec)
                    migrated[rec.key] = "REENQUEUED"
                    continue
                # WAITING: 复制状态即可, 依赖满足时由传播/对账投递
                migrated[rec.key] = "WAITING"

            # 3) 目标侧立即尝试一轮满足合同的投递
            Orchestrator(tstore).dispatch_ready(family_id)

            # 4) 若整族已终结则直接收口; 否则保持 migrating, 由转发/对账收口
            t_jobs = tstore.list_jobs(family_id)
            if t_jobs and all(j.state in TERMINAL_STATES for j in t_jobs):
                final_meta = dict(meta)
                final_meta["migration_to"] = target.name
                final_meta["generation"] = generation
                self._finalize_migration(family_id, final_meta, override_target=tstore)
            return HandoverResult(
                family_id=family_id, source=self.station.name, target=target.name,
                generation=generation, migrated_jobs=migrated,
                started_left_on_source=started_left,
            )
        finally:
            self.store.release_migration_lock(family_id, lock_token)

    def _finalize_migration(self, family_id: str, meta: dict[str, str],
                            override_target: FamilyStore | None = None) -> None:
        target_name = meta.get("migration_to")
        if not target_name:
            # 兜底: 从目录条目的迁移目标恢复
            entry = self.store.directory_get(family_id) or {}
            target_name = entry.get("migration_to")
        if not target_name:
            log.warning("cannot finalize %s: no migration target", family_id)
            return
        target = STATIONS.get(target_name)
        tstore = override_target or FamilyStore(self._connect(target), target.name)
        generation = int(meta.get("generation") or (self.store.directory_get(family_id) or {}).get("generation", 1))
        # 源侧元数据保留 (归属历史可查), owner 切到目标
        self.store.set_meta(family_id, owner=target.name, migration_to="", migration_from=self.station.name)
        try:
            tstore.set_meta(family_id, owner=target.name, migration_to="", migration_from=self.station.name)
        except UnknownFamily:
            pass
        final_entry = {
            "family_id": family_id,
            "work_order": meta.get("work_order", family_id),
            "owner": target.name,
            "generation": generation,
            "migrating": False,
            "migration_from": self.station.name,
            "migration_to": "",
            "updated_at": time.time(),
        }
        self.store.directory_put(family_id, final_entry)
        tstore.directory_put(family_id, final_entry)
        log.info("family %s handover finalized -> station %s", family_id, target.name)

    # -- 对账收敛 (在目标工位常驻) ----------------------------------------- #
    def reconcile_once(self) -> dict[str, Any]:
        summary = {"reaped": [], "redispatched": [], "pulled": [], "finalized": [], "skipped": []}
        for fid in self.store.scan_family_ids():
            try:
                self._reconcile_family(fid, summary)
            except UnknownFamily:
                log.warning("reconcile: family %s incomplete (no meta), skipping", fid)
                summary["skipped"].append(fid)
            except Exception:  # noqa: BLE001 - 单族异常隔离, 常驻循环不能被拖垮
                log.exception("reconcile: error while processing family %s", fid)
                summary["skipped"].append(fid)
        return summary

    def _reconcile_family(self, fid: str, summary: dict[str, list[str]]) -> None:
        now = time.time()
        meta = self.store.get_meta(fid)
        # (a) 过期租约回收: 死亡工作进程的 STARTED 任务重新投递, 不会永久等待
        for rec in self.store.list_jobs(fid):
            if rec.state != "STARTED" or rec.claim_expires_at is None:
                continue
            claim = self.store.get_claim(fid, rec.key)
            if claim and float(claim["expires"]) + REAP_GRACE_SECS > now:
                continue
            log.warning("reaping stale lease for %s/%s", fid, rec.key)
            self.store.r.hdel(self.store._k_claim(fid), rec.key)
            rec.state = "QUEUED"
            rec.claimed_by = None
            rec.claim_token = None
            rec.claim_expires_at = None
            self.store.update_job(fid, rec)
            self.dispatch_rq(rec)
            summary["reaped"].append(rec.key)

        # (b) 接续中: 从源工位拉取遗漏的终态/状态变更
        if meta.get("migration_from") and meta.get("migration_to") == self.station.name:
            src = STATIONS.get(meta["migration_from"])
            sstore = FamilyStore(self._connect(src), src.name)
            try:
                src_jobs = sstore.list_jobs(fid)
            except UnknownFamily:
                src_jobs = []
            for srec in src_jobs:
                try:
                    trec = self.store.get_job(fid, srec.key)
                except UnknownJob:
                    continue
                if trec.state not in TERMINAL_STATES and srec.state in TERMINAL_STATES:
                    self.store.r.hdel(self.store._k_claim(fid), srec.key)
                    self.store.update_job(fid, srec)
                    out: dict[str, list[str]] = {"queued": [], "canceled": [], "forwarded": []}
                    self._propagate_locally_on(self.store, fid, out)
                    summary["pulled"].append(srec.key)
            if self._family_all_terminal(fid):
                self._finalize_migration(fid, meta)
                summary["finalized"].append(fid)

        # (c) QUEUED 但 RQ 中无对应消息 (投递丢失) -> 补投, 不重复领取
        for rec in self.store.list_jobs(fid):
            if rec.state != "QUEUED" or not rec.rq_id:
                continue
            rq_job = self._queue().fetch_job(rec.rq_id)
            if rq_job is None or rq_job.get_status() in ("finished", "failed", "canceled"):
                log.warning("re-dispatching orphaned queued job %s/%s", fid, rec.key)
                self.dispatch_rq(rec)
                summary["redispatched"].append(rec.key)
