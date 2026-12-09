# 工单族在线接续 (Work-Order Family Online Handover)

物料工单按 **准备 (prep) / 复核 (review) / 包装 (pack)** 三类 RQ job 形成依赖图，
复核可声明必须等待两项（或多项）准备全部成功。每个工位拥有自己独立的 Redis，
RQ 的 `Queue.enqueue_job`、`ScheduledJobRegistry` 与依赖检索都只存在于单台库内，
因此换工位时旧库未完成的工单无法被新库的工作进程自然接续，裸 job ID 也无法判断
是否对应同一张工单。

本系统在 RQ 之上提供**显式的工单族在线接续能力**。

## 核心设计

### 1. 逻辑身份 = (族 family_id, 任务 key)，不是裸 RQ job id
- 每张工单是一个**族 (family)**，族内任务用业务 key（`p1`/`rv`/`pk`…）标识。
- 两个库可存在相同裸任务 id，但分属不同族，RQ job id 由
  `rqjob-<sha1(family:key)>-<清洗后的 family__key>` 确定性生成，永不串单。
- 族命名空间的 Redis 结构保存一份**与具体库无关的逻辑状态机**，迁移时整族复制。

### 2. 显式接续 (`POST /families/<fid>/handover`)
- 迁移锁保证同一族同一时间只有一个接续动作；重复请求**幂等**（不产生新代际）。
- `STARTED` 任务留给旧工位跑完，终结结果**跨库转发**并在新库继续依赖传播。
- `QUEUED` 在新库重新入队（旧投递即便被领到也会被状态机/栅栏挡下）。
- `SCHEDULED` 按**原预约时刻**重建，未到期绝不提前。
- `WAITING` 复制状态，依赖满足时由传播/对账投递。
- 全终结族在接续流程内立即收口，owner 切到新工位，两库目录与元数据双写。

### 3. Exactly-once 逻辑领取（Lua 原子栅栏 + 租约）
- `claim_start` / `claim_finish` / `heartbeat` 均为 Lua 原子脚本。
- 有效租约期间第二领取者被挡；已终结任务永远不能再领取 → 不重复执行。
- 工作进程死亡后租约过期，同工位其他进程可接管；旧持有者 token 立即失效，
  其迟到的结束写回被拒绝，不会产生第二个结果。
- 对账循环兜底：过期租约回收、丢失投递补投、跨库终态补拉、迁移收口
  → 依赖满足后不会因切换而永久等待。

### 4. 依赖合同
- 硬依赖 `FAILED`/`CANCELED` → 下游按合同 `CANCELED`。
- `allow_dependency_failure=true` → 依赖终结即可继续流转。
- 预约任务未到 `scheduled_at` 时，调度线程只搬运**已到期**条目，绝不提前。

## 拓扑（满足：2 独立 Redis + 2 生产者 + ≥2 工作进程容器）

```
redis-a (6379)                redis-b (6380)      # 两台相互独立的 Redis 服务
producer-a / producer-b                           # 每工位一个生产者
worker-a1,a2 / worker-b1,b2                       # 四个工作进程容器
api (8080)                                        # 接收/查询/接续 HTTP API
```

容器化部署见 `docker-compose.yml`（2 redis + 2 producer + 4 worker + 1 api）。
本地等价进程拓扑见 `scripts/start_all.sh` / `stop_all.sh`。

## 运行

```bash
# 依赖: redis-py 与本仓库的 RQ (pip install redis; pip install -e ../)
bash scripts/start_all.sh        # 启动两台 redis + 2 生产者 + 4 worker + api

# 单元/合同测试
python -m unittest tests.test_handover -v

# 端到端: 接续全流程 (28 项断言)
python scripts/e2e_scenario.py

# 韧性:  worker 死亡租约接管 + 接续锁/幂等 (7 项断言)
python scripts/e2e_resilience.py
```

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/families` | 接收工单族 `{family_id, station, jobs[]}` |
| `GET`  | `/families/<fid>?station=` | 查询归属、迁移状态、各任务状态与最终结果 |
| `GET`  | `/families/<fid>/jobs/<key>` | 查询单个逻辑任务 |
| `POST` | `/families/<fid>/handover` | 显式接续 `{target: "B"}` |
| `POST` | `/families/<fid>/cancel` | 取消任务 `{job_key}` |
| `GET`  | `/families/<fid>/jobs/<key>/timeout` | 查看本次执行的超时截止时刻与剩余秒数（可带 `?execution_id=`） |
| `POST` | `/families/<fid>/jobs/<key>/timeout` | 在线调整**这一次执行**的时限：`{timeout}`（距执行开始的总秒数，延长/缩短同口径）、`{extend_by}` 或 `{deadline}`，可选 `{execution_id}`；执行已成功/失败/超时时返回 `409 adjustment_ineffective` |
| `GET`  | `/directory?station=` | 该库族目录 |

任务规格：`{key, kind: prep|review|pack, depends_on[], allow_dependency_failure, scheduled_at, payload}`。

所有业务拒绝（未知族、重复族、同站接续、取消已终结任务、悬空依赖等）返回
`4xx + {error, code}`；只有非预期错误才是 5xx。

## 目录

```
app/stations.py      工位目录 (A/B 各自独立 Redis)
app/store.py         族级逻辑状态机 + Lua 领取/心跳/终结栅栏
app/orchestrator.py  依赖合同、RQ 投递、在线接续、对账收敛
app/tasks.py         三类业务任务 + RQ 执行包装器 (门槛/栅栏/心跳/传播)
app/worker.py        工作进程 (SimpleWorker + 调度线程 + 对账线程)
app/producer.py      工位生产者
app/api.py           标准库 HTTP API
tests/               单元与合同测试
scripts/             启停脚本与端到端场景
docker-compose.yml   完整容器拓扑
```
