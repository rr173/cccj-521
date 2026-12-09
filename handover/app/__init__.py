"""工单族在线接续 (work-order family online handover).

业务模型:
  - 每张工单是一个 *族* (family), 族内任务分 prep(准备)/review(复核)/pack(包装) 三类,
    通过 depends_on 形成依赖图; review 可声明必须等待两项 prep 全部成功。
  - 逻辑身份是 (family_id, job_key), 不是裸 RQ job id —— 不同库中相同的裸任务 id
    仅凭 id 无法判定属于同一张工单, 所有状态都按族命名空间隔离。
  - 每个工位 (station) 持有自己的 Redis: RQ 的 Queue/ScheduledJobRegistry/依赖检索
    全部落在该库内; 本模块在 RQ 之上维护一份跨库可复制的 *逻辑状态机*。
"""

from .store import (
    FamilyStore,
    StoreError,
    UnknownFamily,
    UnknownJob,
    ContractViolation,
    JOB_STATES,
)
from .stations import STATIONS, StationCatalog, Station
from .orchestrator import Orchestrator, HandoverResult
from .tasks import run_job

__all__ = [
    "FamilyStore",
    "StoreError",
    "UnknownFamily",
    "UnknownJob",
    "ContractViolation",
    "JOB_STATES",
    "STATIONS",
    "StationCatalog",
    "Station",
    "Orchestrator",
    "HandoverResult",
    "run_job",
]
