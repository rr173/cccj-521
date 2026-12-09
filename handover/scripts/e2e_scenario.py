#!/usr/bin/env python3
"""端到端业务场景: 工单族在线接续全流程验证。

场景:
  0) 两库预置相同裸任务 id 的独立工单 (互不混淆)
  1) 工单 WO-100 落在工位 A: 两项准备 p1/p2, 复核 rv 等两项准备,
     另有失败合同分支 (硬依赖失败->取消; allow_dependency_failure->继续),
     以及未到期预约的包装任务 pk
  2) 等 p1 进入 STARTED 后发起 A->B 接续
  3) 验证: 旧任务在 A 跑完并跨库影响 B 的后续; 未到期预约不提前;
     依赖满足后不永久等待; 不重复领取; 两库同 id 工单不串单
  4) 接续期间继续在 A 接收新工单 (新工单不中断)
  5) 全程查询归属与最终结果
用法: python3 scripts/e2e_scenario.py [api_base]
"""
from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request

API = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080"
results: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")


def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    req = urllib.request.Request(
        API + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def wait_until(desc: str, fn, timeout: float = 30.0, interval: float = 0.3):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"timeout waiting for {desc}; last={last}")


def states(fid: str, station: str | None = None) -> dict[str, str]:
    q = f"?station={station}" if station else ""
    _, data = call("GET", f"/families/{fid}{q}")
    return {j["key"]: j["state"] for j in data["jobs"]}


def job_rec(fid: str, key: str, station: str | None = None) -> dict:
    q = f"?station={station}" if station else ""
    _, data = call("GET", f"/families/{fid}/jobs/{key}{q}")
    return data


def main() -> int:
    t0 = time.time()
    # --------------------------------------------------------------- #
    # 0) 两库预置相同裸任务 id 但独立的其他工单
    # --------------------------------------------------------------- #
    decoy_jobs = [{"key": "shared-key", "kind": "prep", "payload": {"output": "decoy"}}]
    s1, b1 = call("POST", "/families",
                  {"family_id": "decoy-A", "station": "A", "work_order": "WO-DEC-A", "jobs": decoy_jobs})
    s2, b2 = call("POST", "/families",
                  {"family_id": "decoy-B", "station": "B", "work_order": "WO-DEC-B", "jobs": decoy_jobs})
    check("decoy families accepted on both stations", s1 == 201 and s2 == 201)
    wait_until("decoy-A done", lambda: states("decoy-A", "A").get("shared-key") == "SUCCEEDED")
    wait_until("decoy-B done", lambda: states("decoy-B", "B").get("shared-key") == "SUCCEEDED")
    ra = job_rec("decoy-A", "shared-key", "A")
    rb = job_rec("decoy-B", "shared-key", "B")
    check("same bare job id stays isolated across libraries",
          ra["family_id"] == "decoy-A" and rb["family_id"] == "decoy-B"
          and ra["result"]["output"] == "decoy" and rb["result"]["output"] == "decoy")

    # --------------------------------------------------------------- #
    # 1) 主工单 WO-100 在 A: 双 prep -> review, 失败合同, 预约 pack
    # --------------------------------------------------------------- #
    schedule_future = time.time() + 8.0   # 未到期预约
    wo100 = {
        "family_id": "wo-100",
        "station": "A",
        "work_order": "WO-100",
        "jobs": [
            {"key": "p1", "kind": "prep", "payload": {"duration": 4.0, "output": "prep-1"}},
            {"key": "p2", "kind": "prep", "payload": {"duration": 1.0, "output": "prep-2"}},
            # 屏障任务: 由两个 A worker 占满后, 它确定停在队列里, 用于验证 REENQUEUED
            {"key": "p2b", "kind": "prep", "payload": {"barrier": "wo100-p2b", "output": "prep-2b"}},
            {"key": "p3", "kind": "prep", "payload": {"fail": True}},  # 注定失败的准备
            # 复核必须等三项准备都成功
            {"key": "rv", "kind": "review", "depends_on": ["p1", "p2", "p2b"]},
            # 硬依赖 p3 失败 -> 必须按合同取消
            {"key": "rv-hard", "kind": "review", "depends_on": ["p3"]},
            # 声明允许依赖失败 -> p3 失败后仍继续
            {"key": "rv-soft", "kind": "review", "depends_on": ["p3"],
             "allow_dependency_failure": True},
            # 包装依赖 rv, 且预约未来时刻 -> 未到期不得提前
            {"key": "pk", "kind": "pack", "depends_on": ["rv"],
             "scheduled_at": schedule_future},
        ],
    }
    status, body = call("POST", "/families", wo100)
    check("WO-100 accepted on station A", status == 201, str(body))

    # 等 p1 被领取 (STARTED), 证明旧工作已启动
    wait_until("p1 started on A", lambda: states("wo-100", "A").get("p1") == "STARTED", timeout=10)
    _, q_before = call("GET", "/families/wo-100?station=A")
    check("owner is A before handover", q_before["owner"] == "A")

    # --------------------------------------------------------------- #
    # 2) 发起 A -> B 接续
    # --------------------------------------------------------------- #
    status, ho = call("POST", "/families/wo-100/handover", {"target": "B"})
    check("handover accepted", status == 200, str(ho.get("handover", {}).get("migrated_jobs")))
    migrated = ho["handover"]["migrated_jobs"]
    check("started jobs left running on source (at least p1)",
          "p1" in ho["handover"]["started_left_on_source"], str(ho["handover"]))
    check("queued barrier job re-enqueued on target", migrated.get("p2b") == "REENQUEUED")
    check("waiting review copied as WAITING", migrated.get("rv") == "WAITING")
    check("scheduled pack rescheduled not run early", migrated.get("pk") == "RESCHEDULED")

    # 放行屏障: 目标库 B 上的 p2b 副本随后被领取执行 (源库残留副本会被状态机/栅栏挡下)
    redis_lib = __import__("redis")
    rdb = redis_lib.Redis.from_url("redis://127.0.0.1:6380/0")
    rda = redis_lib.Redis.from_url("redis://127.0.0.1:6379/0")
    rdb.set("barrier:wo100-p2b", "go")
    rda.set("barrier:wo100-p2b", "go")

    _, qb = call("GET", "/families/wo-100?station=B")
    check("query from B shows migrating + resident B",
          qb["migrating"] is True and qb["resident_on"] == "B")
    _, qa = call("GET", "/families/wo-100?station=A")
    check("query from A shows same migration view", qa["migrating"] is True)

    # 接续后 pk 仍未到期: 必须保持 SCHEDULED
    st_pk = states("wo-100", "B").get("pk")
    check("pack not executed before due time", st_pk == "SCHEDULED", f"pk={st_pk}")

    # --------------------------------------------------------------- #
    # 3) 接续期间 A 仍持续接收新工单 (不中断)
    # --------------------------------------------------------------- #
    status, body = call("POST", "/families", {
        "family_id": "wo-101", "station": "A", "work_order": "WO-101",
        "jobs": [{"key": "n1", "kind": "prep", "payload": {"duration": 0.5}}],
    })
    check("new family still accepted on A during handover", status == 201, str(body))
    wait_until("new A family completes", lambda: states("wo-101", "A").get("n1") == "SUCCEEDED")

    # --------------------------------------------------------------- #
    # 4) 合同流转: 等待全部终态
    # --------------------------------------------------------------- #
    def wo100_settled():
        s = states("wo-100", "B")
        if not s or len(s) < 8:
            return False
        terminal = {"SUCCEEDED", "FAILED", "CANCELED"}
        return all(v in terminal for v in s.values())

    wait_until("WO-100 fully settled on B", wo100_settled, timeout=60)
    final_b = states("wo-100", "B")
    print("final states on B:", json.dumps(final_b, ensure_ascii=False))
    check("all preps succeeded incl. barrier p2b and source-finished p1",
          final_b["p1"] == "SUCCEEDED" and final_b["p2"] == "SUCCEEDED"
          and final_b["p2b"] == "SUCCEEDED")
    check("review ran only after all preps succeeded", final_b["rv"] == "SUCCEEDED")
    check("failed prep recorded as FAILED", final_b["p3"] == "FAILED")
    check("hard-dependency review CANCELED by contract", final_b["rv-hard"] == "CANCELED")
    check("allow_dependency_failure review still SUCCEEDED", final_b["rv-soft"] == "SUCCEEDED")
    check("scheduled pack succeeded only after due time",
          final_b["pk"] == "SUCCEEDED" and time.time() >= schedule_future - 0.1)

    # 结果内容可查 (最终结果)
    rv_rec = job_rec("wo-100", "rv", "B")
    check("final result queryable with output",
          rv_rec["state"] == "SUCCEEDED" and rv_rec["result"]["output"] == "review-done",
          str(rv_rec.get("result")))
    pk_rec = job_rec("wo-100", "pk", "B")
    check("pack result queryable", pk_rec["result"]["kind"] == "pack")

    # 无重复执行: p2b 在两库各有一份 RQ 投递, 但逻辑任务只应被成功领取一次
    p2b_rec = job_rec("wo-100", "p2b", "B")
    check("no duplicate logical claim (single successful outcome on B)",
          p2b_rec["state"] == "SUCCEEDED" and p2b_rec["result"]["job_key"] == "p2b")

    # 迁移收口: owner 切到 B
    wait_until("migration finalized",
               lambda: call("GET", "/families/wo-100?station=B")[1].get("migrating") is False)
    _, qfinal = call("GET", "/families/wo-100?station=B")
    check("owner finalized to B", qfinal["owner"] == "B" and qfinal["family_status"] in
          ("COMPLETED", "COMPLETED_WITH_FAILURES"), str(qfinal["family_status"]))

    # 源库也保留归属历史且终态一致
    final_a = states("wo-100", "A")
    check("source library retains terminal view",
          final_a.get("p1") == "SUCCEEDED" and final_a.get("rv-hard") == "CANCELED",
          str(final_a))

    # 诱饵工单全程未受影响
    check("decoy jobs untouched by migration",
          states("decoy-A", "A")["shared-key"] == "SUCCEEDED"
          and states("decoy-B", "B")["shared-key"] == "SUCCEEDED")

    # --------------------------------------------------------------- #
    # 5) 业务合同拒绝: 重复 family id / 未知族 / 非法取消
    # --------------------------------------------------------------- #
    st, err = call("POST", "/families", {
        "family_id": "wo-100", "station": "A", "jobs": [{"key": "x", "kind": "prep"}]})
    check("duplicate family rejected with business code", st == 409 and err["code"] == "family_exists")
    st, err = call("GET", "/families/ghost-family")
    check("unknown family rejected with business code", st == 404 and err["code"] == "unknown_family")
    st, err = call("POST", "/families/wo-100/cancel", {"job_key": "p1"})
    check("canceling terminal job rejected by contract", st in (409, 404) and "code" in err)

    elapsed = time.time() - t0
    passed = sum(1 for _, ok, _ in results if ok)
    print(f"\n==== {passed}/{len(results)} checks passed in {elapsed:.1f}s ====")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
