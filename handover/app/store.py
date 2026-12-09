"""族级逻辑状态机存储 (构建在工位自己的 Redis 之上)。

RQ 的 Queue / ScheduledJobRegistry / Job 依赖检索都只存在于单台 Redis 内,
跨库切换后无法自然接续。本模块用 *族命名空间* 的普通 Redis 结构保存一份
与具体库无关的逻辑状态, 迁移时整族复制到新库即可接续。

领取语义 (exactly-once 逻辑领取):
  claim_start / claim_finish 是 Lua 原子操作, 以 claim token + 租约作为栅栏:
    - QUEUED -> STARTED 只能有一个持有者;
    - 持有者心跳续租; 租约过期后同工位其他工作进程可以接管 (at-least-once 重投),
      旧持有者的 token 立即失效, 其结束写回会被拒绝, 不会产生第二个结果;
    - 已终结 (SUCCEEDED/FAILED/CANCELED) 的任务永远不能再次领取。
"""
from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass
from typing import Any

import redis as redis_lib

# 逻辑状态 (与 RQ 自身 JobStatus 解耦; RQ 只承担投递/调度载体角色)
JOB_STATES = (
    "WAITING",    # 依赖未满足, 或未到预约时间
    "SCHEDULED",  # 已预约未来时刻, 未到期
    "QUEUED",     # 已投递到本工位 RQ, 等待工作进程领取
    "STARTED",    # 已被某个工作进程领取
    "SUCCEEDED",
    "FAILED",
    "CANCELED",
)
TERMINAL_STATES = frozenset(("SUCCEEDED", "FAILED", "CANCELED"))
ACTIVE_STATES = frozenset(("WAITING", "SCHEDULED", "QUEUED", "STARTED"))
VALID_KINDS = frozenset(("prep", "review", "pack"))

DEFAULT_LEASE_SECS = 60.0
DIR_KEY = "fam:dir"
LOCK_TTL_SECS = 30.0


class StoreError(Exception):
    """业务/合同错误基类, 携带稳定的业务码。"""

    code = "store_error"

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message)
        if code:
            self.code = code


class UnknownFamily(StoreError):
    code = "unknown_family"


class UnknownJob(StoreError):
    code = "unknown_job"


class ContractViolation(StoreError):
    code = "contract_violation"


# --------------------------------------------------------------------------- #
# Lua: 原子领取 / 结束 / 心跳
# --------------------------------------------------------------------------- #
CLAIM_LUA = """
-- KEYS[1] = jobs hash, KEYS[2] = claim hash
-- ARGV    = job_key, worker_id, token, now(float), lease(float)
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return -3 end
local job = cjson.decode(raw)
local now = tonumber(ARGV[4])
local lease = tonumber(ARGV[5])
local existing_raw = redis.call('HGET', KEYS[2], ARGV[1])

if existing_raw then
  local ex = cjson.decode(existing_raw)
  if tonumber(ex.expires) > now then
     return 0                       -- 有效租约被他人持有
  end
  -- 租约过期: 允许接管, 旧 token 随之失效
end

if job.state == 'SUCCEEDED' or job.state == 'FAILED' or job.state == 'CANCELED' then
  return -1                          -- 已终结, 不可再领取
end
if job.state ~= 'QUEUED' and job.state ~= 'STARTED' then
  return -2                          -- WAITING/SCHEDULED: 依赖或时间门槛未放行
end

job.state = 'STARTED'
job.claimed_by = ARGV[2]
job.claim_token = ARGV[3]
job.claim_expires_at = now + lease
job.updated_at = now
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(job))
redis.call('HSET', KEYS[2], ARGV[1], cjson.encode({
  worker = ARGV[2], token = ARGV[3], expires = now + lease
}))
return 1
"""

FINISH_LUA = """
-- KEYS[1] = jobs hash, KEYS[2] = claim hash
-- ARGV = job_key, token, terminal_state, result_json, error_json, now
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return -3 end
local job = cjson.decode(raw)
local existing_raw = redis.call('HGET', KEYS[2], ARGV[1])
if not existing_raw then return -2 end
local ex = cjson.decode(existing_raw)
if ex.token ~= ARGV[2] then return 0 end      -- 栅栏: 租约已被接管/失效

job.state = ARGV[3]
job.result = cjson.decode(ARGV[4])
job.error = cjson.decode(ARGV[5])
job.finished_at = tonumber(ARGV[6])
job.updated_at = tonumber(ARGV[6])
job.claim_token = nil
job.claim_expires_at = nil
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(job))
redis.call('HDEL', KEYS[2], ARGV[1])
return 1
"""

HEARTBEAT_LUA = """
-- KEYS[1] = claim hash, KEYS[2] = jobs hash
-- ARGV = job_key, token, now, lease
local existing_raw = redis.call('HGET', KEYS[1], ARGV[1])
if not existing_raw then return -2 end
local ex = cjson.decode(existing_raw)
if ex.token ~= ARGV[2] then return 0 end
local expires = tonumber(ARGV[3]) + tonumber(ARGV[4])
ex.expires = expires
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(ex))
local raw = redis.call('HGET', KEYS[2], ARGV[1])
local job = cjson.decode(raw)
job.claim_expires_at = expires
job.updated_at = tonumber(ARGV[3])
redis.call('HSET', KEYS[2], ARGV[1], cjson.encode(job))
return 1
"""

PUT_IF_ABSENT_LUA = """
-- KEYS[1] = jobs hash; ARGV = job_key, job_json
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return 1
"""


@dataclass
class JobRecord:
    family_id: str
    key: str
    kind: str
    state: str
    depends_on: tuple[str, ...]
    allow_dependency_failure: bool
    scheduled_at: float | None
    payload: dict[str, Any]
    claimed_by: str | None = None
    claim_token: str | None = None
    claim_expires_at: float | None = None
    result: Any = None
    error: str | None = None
    created_at: float = 0.0
    updated_at: float = 0.0
    finished_at: float | None = None
    rq_id: str | None = None
    station: str | None = None
    execution_count: int = 0

    def to_json(self) -> str:
        return json.dumps(self.__dict__, ensure_ascii=False, sort_keys=True)

    @classmethod
    def from_json(cls, family_id: str, raw: str) -> "JobRecord":
        data = json.loads(raw)
        data.pop("family_id", None)
        data["depends_on"] = tuple(data.get("depends_on") or ())
        return cls(family_id=family_id, **data)

    def public_dict(self) -> dict[str, Any]:
        d = dict(self.__dict__)
        d["depends_on"] = list(self.depends_on)
        d.pop("claim_token", None)  # 内部栅栏不外露
        return d


class FamilyStore:
    """绑定单台 Redis 的族存储视图。"""

    def __init__(self, connection: redis_lib.Redis, station_name: str) -> None:
        self.r = connection
        self.station_name = station_name
        self._claim = self.r.register_script(CLAIM_LUA)
        self._finish = self.r.register_script(FINISH_LUA)
        self._heartbeat = self.r.register_script(HEARTBEAT_LUA)
        self._put_if_absent = self.r.register_script(PUT_IF_ABSENT_LUA)

    # -- key 布局 ---------------------------------------------------------- #
    def _k_meta(self, fid: str) -> str:
        return f"fam:{{{fid}}}:meta"

    def _k_jobs(self, fid: str) -> str:
        return f"fam:{{{fid}}}:jobs"

    def _k_claim(self, fid: str) -> str:
        return f"fam:{{{fid}}}:claim"

    def _k_lock(self, fid: str) -> str:
        return f"fam:{{{fid}}}:lock"

    def ping(self) -> bool:
        return bool(self.r.ping())

    # -- 族目录 (每台库各持一份, 创建/迁移时双写) --------------------------- #
    def directory_list(self) -> dict[str, dict[str, Any]]:
        raw = self.r.hgetall(DIR_KEY)
        return {fid.decode(): json.loads(val) for fid, val in raw.items()}

    def directory_get(self, fid: str) -> dict[str, Any] | None:
        raw = self.r.hget(DIR_KEY, fid)
        return json.loads(raw) if raw else None

    def directory_put(self, fid: str, entry: dict[str, Any]) -> None:
        self.r.hset(DIR_KEY, fid, json.dumps(entry, ensure_ascii=False, sort_keys=True))

    def require_directory(self, fid: str) -> dict[str, Any]:
        entry = self.directory_get(fid)
        if entry is None:
            raise UnknownFamily(f"family {fid!r} not found on station {self.station_name}")
        return entry

    # -- 族元数据 ---------------------------------------------------------- #
    def create_family(self, fid: str, work_order: str, owner: str, generation: int) -> None:
        now = time.time()
        self.r.hset(
            self._k_meta(fid),
            mapping={
                "family_id": fid,
                "work_order": work_order,
                "owner": owner,
                "generation": generation,
                "migration_from": "",
                "migration_to": "",
                "created_at": now,
                "updated_at": now,
            },
        )

    def get_meta(self, fid: str) -> dict[str, Any]:
        data = self.r.hgetall(self._k_meta(fid))
        if not data:
            raise UnknownFamily(f"family {fid!r} not found on station {self.station_name}")
        return {k.decode(): v.decode() for k, v in data.items()}

    def set_meta(self, fid: str, **fields: Any) -> None:
        if not fields:
            return
        fields["updated_at"] = time.time()
        self.r.hset(self._k_meta(fid), mapping={k: ("" if v is None else v) for k, v in fields.items()})

    # -- 任务记录 ---------------------------------------------------------- #
    def add_job(self, fid: str, job: JobRecord) -> None:
        if job.kind not in VALID_KINDS:
            raise ContractViolation(f"invalid kind {job.kind!r}")
        if job.state not in JOB_STATES:
            raise ContractViolation(f"invalid state {job.state!r}")
        added = self._put_if_absent(keys=[self._k_jobs(fid)], args=[job.key, job.to_json()])
        if not added:
            raise ContractViolation(
                f"job key {job.key!r} already exists in family {fid!r}", code="duplicate_job"
            )

    def put_job_raw(self, fid: str, key: str, raw_json: str) -> bool:
        """迁移复制用: 幂等写入, 返回是否为新建。"""
        return bool(self._put_if_absent(keys=[self._k_jobs(fid)], args=[key, raw_json]))

    def update_job(self, fid: str, job: JobRecord) -> None:
        job.updated_at = time.time()
        self.r.hset(self._k_jobs(fid), job.key, job.to_json())

    def get_job(self, fid: str, key: str) -> JobRecord:
        raw = self.r.hget(self._k_jobs(fid), key)
        if raw is None:
            raise UnknownJob(f"job {key!r} not found in family {fid!r}")
        return JobRecord.from_json(fid, raw)

    def list_jobs(self, fid: str) -> list[JobRecord]:
        rows = self.r.hgetall(self._k_jobs(fid))
        jobs = [JobRecord.from_json(fid, raw) for raw in rows.values()]
        jobs.sort(key=lambda j: j.key)
        return jobs

    def scan_family_ids(self) -> list[str]:
        return sorted(k.decode().split(":")[1].strip("{}") for k in self.r.scan_iter("fam:{*}:meta"))

    # -- 迁移锁 ------------------------------------------------------------ #
    def acquire_migration_lock(self, fid: str, token: str) -> bool:
        return bool(
            self.r.set(self._k_lock(fid), token, nx=True, ex=int(LOCK_TTL_SECS))
        )

    def release_migration_lock(self, fid: str, token: str) -> None:
        cur = self.r.get(self._k_lock(fid))
        if cur is not None and cur.decode() == token:
            self.r.delete(self._k_lock(fid))

    def refresh_migration_lock(self, fid: str, token: str) -> bool:
        cur = self.r.get(self._k_lock(fid))
        if cur is None or cur.decode() != token:
            return False
        self.r.set(self._k_lock(fid), token, ex=int(LOCK_TTL_SECS), xx=True)
        return True

    # -- 领取栅栏 ---------------------------------------------------------- #
    def claim_start(
        self, fid: str, key: str, worker_id: str, lease_secs: float = DEFAULT_LEASE_SECS
    ) -> tuple[int, str | None]:
        """返回 (rc, holder): 1 领取成功; 0 被他人有效持有; 负数见 Lua 注释。"""
        token = uuid.uuid4().hex
        rc = self._claim(
            keys=[self._k_jobs(fid), self._k_claim(fid)],
            args=[key, worker_id, token, time.time(), lease_secs],
        )
        holder = None
        if rc == 0:
            raw = self.r.hget(self._k_claim(fid), key)
            if raw:
                holder = json.loads(raw).get("worker")
        return int(rc), holder

    def claim_finish(
        self,
        fid: str,
        key: str,
        token: str,
        terminal_state: str,
        result: Any,
        error: str | None,
    ) -> int:
        if terminal_state not in TERMINAL_STATES:
            raise ContractViolation(f"finish requires terminal state, got {terminal_state!r}")
        return int(
            self._finish(
                keys=[self._k_jobs(fid), self._k_claim(fid)],
                args=[
                    key,
                    token,
                    terminal_state,
                    json.dumps(result, ensure_ascii=False),
                    json.dumps(error, ensure_ascii=False),
                    time.time(),
                ],
            )
        )

    def heartbeat(self, fid: str, key: str, token: str, lease_secs: float = DEFAULT_LEASE_SECS) -> int:
        return int(
            self._heartbeat(
                keys=[self._k_claim(fid), self._k_jobs(fid)],
                args=[key, token, time.time(), lease_secs],
            )
        )

    def get_claim(self, fid: str, key: str) -> dict[str, Any] | None:
        raw = self.r.hget(self._k_claim(fid), key)
        return json.loads(raw) if raw else None
