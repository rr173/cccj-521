# 结算通知在线接续 (Settlement Notification Online Cutover)

为两套**独立运行的 RQ 服务**提供可在线切换接收端的结算通知。普通一次性作业
（one-shot job）在到达**终态**（成功 `finished` 或最终失败 `failed`）时产生且只
产生一条结算通知；作业执行过程中的**重试不产生通知**。接收端地址不再随作业保存，
而是在作业进入终态的那一刻从该来源（source）的“接收端代际（generation）”解析，
因此可以在有积压的情况下在线切换。

## 需求到实现的对应关系

| 需求 | 实现 |
| --- | --- |
| 每个加入结算的作业在成功结果或最终失败时产生一条通知，重试不产生 | RQ 终态回调 + 终态判定门控（`manager.settle_success/settle_failure`）；中间失败因 `retries_left>0` 被忽略，返回 `Retry` 的“伪成功”也被忽略 |
| 切换前已提交终态 → 旧端；确认切换后才提交终态 → 新端（即使作业在旧地址期提交） | 归属在终态时按 `Switchboard` 当前代际解析，而非入队时；见 `SettlementManager.settle_terminal_job` |
| 与切换重叠的终态可归任一端，但归属一经确定保持稳定 | 通知记录创建是原子的“若不存在则写入”，代际/接收端字段写入后不可变 |
| 值班员按来源 + job ID 查看归属与交付是否已确认 | 控制 API `GET /sources/<src>/notifications/by-job/<job_id>` 及列表过滤 |
| 两个 Redis 中相同 job ID 各自结算 | 所有 Redis 键与通知 ID 都以 `source` 命名空间隔离（`ids.notification_id` 含来源哈希） |
| 旧端已落库但回复丢失：恢复后仍能确认、只记一笔，新端不出现同一笔 | 接收端按通知 ID 幂等入库；投递泵带租约无限重试（指数退避，有上限），确认前归属不变，始终投递到原代际 URL |
| 旧端无法确认窗口内，新端仍能确认新通知 | 新旧端是独立服务；切换后的通知投递到新代际 URL，与旧端故障无关 |
| 已确认记录切换前后均可查 | 通知与接收端记录均持久（Redis + 接收端 SQLite），确认后仅从待投递索引移除，记录保留可查 |
| 切换期间提交/处理/查询零非预期失败 | 切换是单次原子 `HINCRBY` + 配置写；作业路径不依赖切换；所有业务错误返回 4xx |
| 无回调的终态失败（返回 `Retry` 耗尽）也不漏通知 | 对账循环 `Reconciler` 扫描 Finished/Failed 注册表补建，创建本身幂等 |

## 核心组件

```
settle/
├── ids.py            来源隔离的确定性通知 ID
├── switchboard.py    接收端代际与在线切换（原子 generation 递增，历史保留）
├── ledger.py         通知台账：Lua 原子创建/租约领取/确认/退避重试
├── pump.py           投递泵：租约、退避、崩溃接管、确认前不放弃
├── receiver.py       接收端：SQLite 持久、幂等入库、可重确认、故障注入
├── manager.py        编排：终态结算、回调门控、对账补建、查询
├── rq_integration.py SettlementQueue（自动挂终态回调）、build_worker、Reconciler
├── settings.py       进程内 connection→source 的 manager 注册
├── api.py            值班控制面 HTTP API（切换/查询/对账）
├── client.py         API 客户端 + 接收端故障模式控制
├── tasks.py          演示用一次性作业（echo/slow/flaky/重试耗尽）
└── runtime/          容器/进程入口（producer/worker/api/receiver 四种角色）
scripts/
├── run_topology.py   本地多进程拓扑（等价 docker-compose，无需 Docker）
├── e2e_cutover.py    端到端切换全流程（37 项断言）
└── e2e_resilience.py 韧性演练：宕机、丢回复、泵崩溃接管（11 项断言）
```

### 通知 ID 与归属稳定性

`ntf_id = "ntf-" + source + "-" + sha1(source ␞ job_id ␞ terminal_status)`。
同一作业的成功与失败是不同 ID；同一 job ID 在来源 A、B 产生不同 ID。台账创建用
Lua 保证“不存在才写”，因此回调与对账并发、或终态事件重复，都不会产生第二条记录；
写入时的 `generation/receiver_id/receiver_url` 此后不再改变。

### 投递可靠性（无死信、可查证）

* 待投递通知存于按到期时间排序的 ZSET；泵用 Lua 原子领取并设置**过期租约**。
* 领取后状态 `in_flight`；HTTP 2xx → `confirmed` 并移出待投递集；其他结果或网络
  异常 → 回到 `pending`，按 `min(最大退避, 基础退避·2^attempts)` 加抖动重排。
* 泵崩溃只持有租约到过期，之后任意泵可接管，通知不会永久丢失，也不会被两个泵
  同时投递。
* 接收端以 `ntf_id` 为主键幂等入库，重复投递只增加 `confirm_count`，始终一行。

## 拓扑

两台相互独立的 Redis（不共享数据），每台一个生产者、两个 worker（worker 进程内
附带投递泵与对账线程），一个控制 API，新旧两个持久接收端：

```
redis-a (6379)   redis-b (6380)
producer-a/b     worker-a1,a2 / worker-b1,b2
control-api:8080 receiver-old:9101  receiver-new:9102
```

容器化：`docker compose up --build`（构建上下文需同时含仓库的 `rq/` 与本目录）。
本地多进程：`scripts/start_all.sh` / `stop_all.sh`。

## 运行测试与演练

```bash
# 依赖（redis-py 必须 <6，RQ 3.0.1 不兼容 redis-py 6/8）
pip install 'redis>=5,<6' fakeredis[lua] lupa pytest
pip install -e /workspace          # 仓库内的 RQ 3.0.1
pip install -e .

python -m pytest tests/ -q         # 37 个快速单元/集成测试（fakeredis）

# 端到端（需要可执行的 redis-server；可用 REDIS_BIN 指定）
REDIS_BIN=/path/to/redis-server python scripts/e2e_cutover.py
REDIS_BIN=/path/to/redis-server python scripts/e2e_resilience.py
```

## HTTP API（控制面）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/sources/<src>/initialize` | 初始化首个接收端 `{receiver_id, base_url}`（幂等） |
| `POST` | `/sources/<src>/switch` | 在线切换 `{receiver_id, base_url}`，返回新代际 |
| `GET`  | `/sources/<src>/receivers` | 当前接收端与全部代际历史 |
| `GET`  | `/sources/<src>/stats` | 各状态计数（pending/in_flight/confirmed/total/due） |
| `GET`  | `/sources/<src>/notifications/by-job/<job_id>` | 按 job ID 查归属与交付状态 |
| `GET`  | `/sources/<src>/notifications?state=&receiver_id=&job_id=` | 列表过滤 |
| `POST` | `/sources/<src>/reconcile` | 立即触发一次对账补建 |

业务错误（未知来源/作业、缺字段、坏 URL 等）一律 `4xx + {error, code}`，只有
非预期异常才是 5xx。

接收端（旧/新各自）额外提供：`POST /notifications`（幂等入库）、
`POST /notifications/<ntf_id>/reconfirm`（重新确认，不新增行）、
`GET /notifications?source=&job_id=`、以及演练用 `POST /control/mode`
（`ok` / `fail_no_store` / `store_then_fail`，后者复现“已落库但回复丢失”）。

## 关键设计取舍

* **地址不存作业、归属在终态解析**：这是在线切换对积压作业生效的前提。作业只携带
  无状态的结算回调，可切换的配置集中在各来源 Redis 的 switchboard。
* **终态门控而非依赖回调触发次数**：RQ 的失败回调发生在“是否重试”决策之前，且返回
  `Retry` 也会走成功回调，因此回调内必须按 `retries_left`/结果类型判断是否真终态；
  对账线程再兜底覆盖无回调的终态路径。
* **至少一次投递 + 接收端幂等 = 恰好一次落库**：网络/故障下不保证只发一次，但通知
  ID 确定性且接收端主键去重，保证每笔只记一条且可反复确认。
