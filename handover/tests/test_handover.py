"""单元/集成测试: 依赖合同、领取栅栏、预约门槛、在线接续。

直接跑: python -m unittest tests.test_handover -v
前置: 两台 redis-server 分别监听 6379/6380 (见 scripts/start_all.sh)。
"""
from __future__ import annotations

import json
import time
import unittest
from unittest import mock

import redis as redis_lib

from app.orchestrator import Orchestrator, rq_job_id
from app.stations import STATIONS
from app.store import (
    ContractViolation,
    FamilyStore,
    JobRecord,
    StoreError,
    TERMINAL_STATES,
    UnknownFamily,
    UnknownJob,
)

URL_A = "redis://127.0.0.1:6379/0"
URL_B = "redis://127.0.0.1:6380/0"


def _store(url: str, name: str) -> FamilyStore:
    return FamilyStore(redis_lib.Redis.from_url(url), name)


class StoreContractTests(unittest.TestCase):
    def setUp(self) -> None:
        for st in (URL_A, URL_B):
            c = redis_lib.Redis.from_url(st)
            c.flushdb()
        self.sa = _store(URL_A, "A")
        self.sb = _store(URL_B, "B")

    def test_claim_fence_blocks_duplicate_and_terminal(self) -> None:
        fid = "fam-fence"
        self.sa.create_family(fid, "wo", "A", 1)
        self.sa.directory_put(fid, {"family_id": fid, "owner": "A"})
        job = JobRecord(fid, "j1", "prep", "QUEUED", (), False, None, {}, created_at=time.time(), updated_at=time.time())
        self.sa.add_job(fid, job)

        rc, holder = self.sa.claim_start(fid, "j1", "w1", lease_secs=30)
        self.assertEqual(rc, 1)
        rc2, holder2 = self.sa.claim_start(fid, "j1", "w2", lease_secs=30)
        self.assertEqual(rc2, 0)            # 有效租约: 第二领取者被挡
        self.assertEqual(holder2, "w1")

        # 错误 token 不能终结
        bad = self.sa.claim_finish(fid, "j1", "deadbeef", "SUCCEEDED", {"x": 1}, None)
        self.assertEqual(bad, 0)
        rec = self.sa.get_job(fid, "j1")
        self.assertEqual(rec.state, "STARTED")  # 没有被错误写回

        # 正确 token 终结
        ok = self.sa.claim_finish(fid, "j1", rec.claim_token, "SUCCEEDED", {"x": 1}, None)
        self.assertEqual(ok, 1)
        rc3, _ = self.sa.claim_start(fid, "j1", "w3", lease_secs=30)
        self.assertEqual(rc3, -1)          # 已终结不可再领取 -> 不会重复执行

    def test_lease_expiry_allows_takeover_and_old_token_loses(self) -> None:
        fid = "fam-lease"
        self.sa.create_family(fid, "wo", "A", 1)
        self.sa.directory_put(fid, {"family_id": fid, "owner": "A"})
        job = JobRecord(fid, "j1", "prep", "QUEUED", (), False, None, {}, created_at=time.time(), updated_at=time.time())
        self.sa.add_job(fid, job)
        rc, _ = self.sa.claim_start(fid, "j1", "w1", lease_secs=0.2)
        self.assertEqual(rc, 1)
        old = self.sa.get_job(fid, "j1").claim_token
        time.sleep(0.35)
        rc2, _ = self.sa.claim_start(fid, "j1", "w2", lease_secs=30)
        self.assertEqual(rc2, 1)           # 租约过期可接管
        stale = self.sa.claim_finish(fid, "j1", old, "SUCCEEDED", {}, None)
        self.assertEqual(stale, 0)         # 旧持有者写回被拒
        new = self.sa.get_job(fid, "j1").claim_token
        self.assertNotEqual(old, new)

    def test_same_bare_job_id_in_two_libraries_stays_distinct(self) -> None:
        # 两个库预置相同裸 RQ 任务 id, 但属于不同族 -> 互不干扰
        for store, fid in ((self.sa, "fam-X"), (self.sb, "fam-Y")):
            store.create_family(fid, "wo", store.station_name, 1)
            store.directory_put(fid, {"family_id": fid, "owner": store.station_name})
            j = JobRecord(fid, "shared-key", "prep", "QUEUED", (), False, None, {},
                          created_at=time.time(), updated_at=time.time())
            store.add_job(fid, j)
        self.assertEqual(self.sa.get_job("fam-X", "shared-key").family_id, "fam-X")
        self.assertEqual(self.sb.get_job("fam-Y", "shared-key").family_id, "fam-Y")
        id_x = rq_job_id("fam-X", "shared-key")
        id_y = rq_job_id("fam-Y", "shared-key")
        self.assertTrue(id_x.startswith("rqjob-"))
        self.assertNotEqual(id_x, id_y)         # 同裸 key 不同族 -> 不同 RQ id
        self.assertEqual(rq_job_id("fam-X", "shared-key"), id_x)  # 确定性

    def test_dependency_contract_hard_fail_cancels_soft_fail_continues(self) -> None:
        fid = "fam-contract"
        self.sa.create_family(fid, "wo", "A", 1)
        self.sa.directory_put(fid, {"family_id": fid, "owner": "A"})
        specs = [
            JobRecord(fid, "p1", "prep", "FAILED", (), False, None, {}, created_at=0, updated_at=0),
            JobRecord(fid, "p2", "prep", "SUCCEEDED", (), False, None, {}, created_at=0, updated_at=0),
            # 硬依赖: p1 失败 -> review-hard 必须被取消
            JobRecord(fid, "rv-hard", "review", "WAITING", ("p1", "p2"), False, None, {},
                      created_at=0, updated_at=0),
            # 声明允许依赖失败: p1 失败仍可继续
            JobRecord(fid, "rv-soft", "review", "WAITING", ("p1",), True, None, {},
                      created_at=0, updated_at=0),
        ]
        for j in specs:
            self.sa.add_job(fid, j)
        orch = Orchestrator(self.sa)

        def _fake_dispatch(rec, **kw):
            rec.state = "SCHEDULED" if kw.get("delay", 0) > 0 else "QUEUED"
            self.sa.update_job(fid, rec)
            return "mock-rq-id"

        # 隔离真实 RQ 投递: 本测试只验证依赖合同状态机
        with mock.patch.object(orch, "dispatch_rq", _fake_dispatch):
            out = {"queued": [], "canceled": [], "forwarded": []}
            orch._propagate_locally(fid, out)
        self.assertIn("rv-hard", out["canceled"])
        self.assertIn("rv-soft", out["queued"])
        states = {j.key: j.state for j in self.sa.list_jobs(fid)}
        self.assertEqual(states["rv-hard"], "CANCELED")
        self.assertEqual(states["rv-soft"], "QUEUED")

    def test_scheduled_job_must_not_run_early(self) -> None:
        fid = "fam-sched"
        self.sa.create_family(fid, "wo", "A", 1)
        self.sa.directory_put(fid, {"family_id": fid, "owner": "A"})
        future = time.time() + 3600
        j = JobRecord(fid, "p1", "prep", "WAITING", (), False, future, {},
                      created_at=time.time(), updated_at=time.time())
        self.sa.add_job(fid, j)
        orch = Orchestrator(self.sa)

        def _fake_dispatch(rec, **kw):
            rec.state = "SCHEDULED" if kw.get("delay", 0) > 0 else "QUEUED"
            self.sa.update_job(fid, rec)
            return "mock-rq-id"

        with mock.patch.object(orch, "dispatch_rq", _fake_dispatch):
            orch.dispatch_ready(fid)
        rec = self.sa.get_job(fid, "p1")
        self.assertEqual(rec.state, "SCHEDULED")      # 未到期只能预约
        # 领取栅栏直接拒绝非 QUEUED/STARTED
        rc, _ = self.sa.claim_start(fid, "p1", "w", lease_secs=30)
        self.assertEqual(rc, -2)

    def test_handover_copies_family_and_preserves_contract(self) -> None:
        fid = "fam-ho"
        self.sa.create_family(fid, "wo", "A", 1)
        self.sa.directory_put(fid, {"family_id": fid, "owner": "A"})
        future = time.time() + 1800
        jobs = [
            JobRecord(fid, "p1", "prep", "STARTED", (), False, None, {"duration": 5},
                      claimed_by="worker-A1", claim_token="t1", claim_expires_at=time.time() + 30,
                      created_at=0, updated_at=0),
            JobRecord(fid, "p2", "prep", "QUEUED", (), False, None, {}, created_at=0, updated_at=0),
            JobRecord(fid, "rv", "review", "WAITING", ("p1", "p2"), False, None, {},
                      created_at=0, updated_at=0),
            JobRecord(fid, "pk", "pack", "WAITING", ("rv",), False, future, {},
                      created_at=0, updated_at=0),
        ]
        for j in jobs:
            self.sa.add_job(fid, j)
        result = Orchestrator(self.sa).handover(fid, "B")
        self.assertEqual(result.migrated_jobs["p1"], "STARTED_ON_SOURCE")
        self.assertEqual(result.migrated_jobs["p2"], "REENQUEUED")
        self.assertEqual(result.migrated_jobs["rv"], "WAITING")
        # 目标库得到完整副本, 且预约任务仍在未来
        tb = {j.key: j for j in self.sb.list_jobs(fid)}
        self.assertEqual(tb["p1"].state, "STARTED")
        self.assertEqual(tb["pk"].state, "SCHEDULED")
        self.assertGreater(tb["pk"].scheduled_at, time.time())
        # 裸 RQ id 在两库一致但逻辑归属由族命名空间区分, 不会串单
        self.assertTrue(rq_job_id(fid, "p2").startswith("rqjob-"))
        # 接续期间查询任一库都能回答归属
        qa = Orchestrator(self.sa).query(fid)
        qb = Orchestrator(self.sb).query(fid)
        self.assertTrue(qa["migrating"] and qb["migrating"])
        self.assertEqual(qa["resident_on"], "B")

    def test_unknown_family_is_business_rejection_not_crash(self) -> None:
        with self.assertRaises(UnknownFamily):
            Orchestrator(self.sa).query("nope")
        with self.assertRaises(StoreError):
            Orchestrator(self.sa).handover("nope", "B")

    def test_duplicate_job_key_rejected(self) -> None:
        fid = "fam-dup"
        self.sa.create_family(fid, "wo", "A", 1)
        self.sa.directory_put(fid, {"family_id": fid, "owner": "A"})
        j = JobRecord(fid, "k", "prep", "QUEUED", (), False, None, {}, created_at=0, updated_at=0)
        self.sa.add_job(fid, j)
        with self.assertRaises(ContractViolation):
            self.sa.add_job(fid, j)


if __name__ == "__main__":
    unittest.main(verbosity=2)
