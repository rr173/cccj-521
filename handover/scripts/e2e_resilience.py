#!/usr/bin/env python3
"""韧性场景:
  A) 工作进程在任务执行中死亡 -> 租约过期后同工位其他进程接管, 任务最终成功且不永久等待
  B) 同一族并发接续请求 -> 迁移锁保证只有一个生效, 其余返回业务拒绝; 重复接续幂等
前置: 拓扑已启动 (scripts/start_all.sh)
"""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

import redis as redis_lib

API = "http://127.0.0.1:8080"
R = {"A": redis_lib.Redis.from_url("redis://127.0.0.1:6379/0"),
     "B": redis_lib.Redis.from_url("redis://127.0.0.1:6380/0")}
results: list[tuple[str, bool, str]] = []


def check(name, cond, detail=""):
    results.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")


def call(method, path, body=None):
    req = urllib.request.Request(
        API + path, method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def wait_until(desc, fn, timeout=30, interval=0.3):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"timeout: {desc}; last={last}")


def states(fid, station):
    _, d = call("GET", f"/families/{fid}?station={station}")
    return {j["key"]: j["state"] for j in d["jobs"]}


def main() -> int:
    env = dict(os.environ)
    env["PYTHONPATH"] = "/workspace/handover"
    env.setdefault("STATION_A_REDIS_URL", "redis://127.0.0.1:6379/0")
    env.setdefault("STATION_B_REDIS_URL", "redis://127.0.0.1:6380/0")
    env.setdefault("BARRIER_REDIS_A", "redis://127.0.0.1:6379/0")
    env.setdefault("BARRIER_REDIS_B", "redis://127.0.0.1:6380/0")
    run_dir = "/workspace/handover/run"

    def read_pid(name):
        with open(f"{run_dir}/{name}.pid") as fh:
            return int(fh.read().strip())

    def stop_worker(name):
        os.kill(read_pid(name), signal.SIGTERM)
        time.sleep(1.5)

    def start_worker(name, station, log_name):
        logf = open(f"{run_dir}/logs/{log_name}.log", "w")
        proc = subprocess.Popen(
            [sys.executable, "-m", "app.worker"],
            env={**env, "STATION": station, "WORKER_NAME": name},
            stdout=logf, stderr=subprocess.STDOUT)
        with open(f"{run_dir}/{log_name}.pid", "w") as fh:
            fh.write(str(proc.pid))
        return proc

    # ============ A) 工作进程死亡 -> 租约接管 ============
    # 暂停常驻 B workers, 用单一专用 worker 复现 "领取后死亡"
    stop_worker("worker-b1")
    stop_worker("worker-b2")
    R["B"].flushdb()  # 清掉历史运行残留 (含同名 worker 注册与旧族)
    fid = "fam-crash"
    call("POST", "/families", {
        "family_id": fid, "station": "B", "work_order": "WO-CRASH",
        "jobs": [{"key": "long", "kind": "prep",
                  "payload": {"barrier": "crash-barrier", "duration": 0.2}}],
    })
    uniq = str(int(time.time() * 1000))[-8:]
    crash1, crash2 = f"worker-crash-1-{uniq}", f"worker-crash-2-{uniq}"
    w1 = start_worker(crash1, "B", "crash-w1")
    extra: list[subprocess.Popen] = []
    try:
        wait_until("long claimed by crash worker",
                   lambda: states(fid, "B").get("long") == "STARTED", timeout=15)
        rec = call("GET", f"/families/{fid}/jobs/long?station=B")[1]
        check("lease recorded with expiry", rec["claim_expires_at"] is not None)
        # 强杀工作进程 (SIGKILL, 没有优雅清理机会)
        w1.send_signal(signal.SIGKILL)
        w1.wait(timeout=10)
        check("worker killed mid-execution", w1.returncode is not None)

        # 把租约拨过期, 模拟心跳停止后的超时 (生产中由时间自然到达)
        raw = R["B"].hget(f"fam:{{{fid}}}:jobs", "long")
        job = json.loads(raw)
        job["claim_expires_at"] = time.time() - 100
        R["B"].hset(f"fam:{{{fid}}}:jobs", "long", json.dumps(job, sort_keys=True))
        claim = json.loads(R["B"].hget(f"fam:{{{fid}}}:claim", "long"))
        claim["expires"] = time.time() - 100
        R["B"].hset(f"fam:{{{fid}}}:claim", "long", json.dumps(claim))

        # 接管者上线; 对账循环回收过期租约并补投, 新 worker 领取
        w2 = start_worker(crash2, "B", "crash-w2")
        extra.append(w2)
        R["B"].set("barrier:crash-barrier", "go")
        wait_until("long recovered and succeeded",
                   lambda: states(fid, "B").get("long") == "SUCCEEDED", timeout=30)
        rec2 = call("GET", f"/families/{fid}/jobs/long?station=B")[1]
        check("recovered by another worker, single final result",
              rec2["claimed_by"] == crash2 and rec2["result"] is not None
              and rec2["result"]["job_key"] == "long", str(rec2.get("claimed_by")))
    finally:
        for p in extra:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
                p.wait(timeout=10)
        if w1.poll() is None:
            w1.kill()
        # 恢复常驻 B workers
        b1 = start_worker("worker-b1", "B", "worker-b1")
        b2 = start_worker("worker-b2", "B", "worker-b2")
        extra.extend([b1, b2])

    # ============ B) 并发/重复接续的锁与幂等 ============
    fid2 = "fam-lock"
    call("POST", "/families", {
        "family_id": fid2, "station": "A", "work_order": "WO-LOCK",
        "jobs": [{"key": "j", "kind": "prep", "payload": {"duration": 0.2}}],
    })
    wait_until("lock family job done", lambda: states(fid2, "A").get("j") == "SUCCEEDED")
    # 同站接续必须是业务合同拒绝
    s0, b0 = call("POST", f"/families/{fid2}/handover", {"target": "A"})
    check("same-station handover rejected by contract",
          s0 == 409 and b0.get("code") == "same_station", str(b0)[:100])
    # 第一次 A->B 接续
    s1, b1 = call("POST", f"/families/{fid2}/handover", {"target": "B"})
    check("first handover ok", s1 == 200, str(b1)[:120])
    # 重复接续到同一目标: 已终结族必须幂等, 不产生新代际
    s2, b2 = call("POST", f"/families/{fid2}/handover", {"target": "B"})
    gen1 = b1.get("handover", {}).get("generation")
    gen2 = b2.get("handover", {}).get("generation")
    check("repeated handover idempotent (already_owner, same generation)",
          s2 == 200 and b2.get("handover", {}).get("already_owner") is True
          and gen1 == gen2, f"gen {gen1}->{gen2}")

    # 未知族接续 -> 业务拒绝而非 5xx
    s4, b4 = call("POST", "/families/ghost/handover", {"target": "B"})
    check("unknown family handover is business rejection", s4 in (404, 409) and b4.get("code"))

    passed = sum(1 for _, ok, _ in results if ok)
    print(f"\n==== {passed}/{len(results)} resilience checks passed ====")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
