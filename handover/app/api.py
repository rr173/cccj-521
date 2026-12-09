"""HTTP API (标准库实现, 无第三方 web 依赖)。

路由:
  GET  /health
  POST /families                 接收一张工单 (族), body: {family_id, work_order, station?, jobs[]}
  GET  /families/<fid>           查询工单归属与最终结果 (可指定 ?station= 从任一库查)
  GET  /families/<fid>/jobs/<k>  查询单个逻辑任务
  POST /families/<fid>/handover  显式接续, body: {target: "B"}
  POST /families/<fid>/cancel    取消任务, body: {job_key}
  GET  /families/<fid>/jobs/<k>/timeout   查看本次执行的超时截止时刻/剩余秒数
  POST /families/<fid>/jobs/<k>/timeout   在线调整本次执行时限
         body: {timeout} (距本次开始的总秒数, 延长/缩短同口径) | {extend_by} | {deadline}
         可选 {execution_id}; 执行已终结时返回 409 code=adjustment_ineffective
  GET  /directory                本库族目录
所有业务拒绝都返回 4xx + {error, code}; 非预期错误才是 5xx。
"""
from __future__ import annotations

import json
import logging
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from .orchestrator import Orchestrator
from .stations import STATIONS
from .store import ContractViolation, FamilyStore, StoreError, UnknownFamily, UnknownJob

log = logging.getLogger("handover.api")


def _store_for(station_name: str | None) -> FamilyStore:
    station = STATIONS.get(station_name) if station_name else STATIONS.all()[0]
    return FamilyStore(Orchestrator._connect(station), station.name)


class Handler(BaseHTTPRequestHandler):
    server_version = "HandoverAPI/1.0"

    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        log.info("%s - %s", self.address_string(), fmt % args)

    # -- helpers ----------------------------------------------------------- #
    def _json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False, default=str).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length == 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode())

    def _qs(self) -> dict[str, str]:
        q = parse_qs(urlparse(self.path).query)
        return {k: v[0] for k, v in q.items()}

    # -- GET --------------------------------------------------------------- #
    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/")
        try:
            if path == "/health":
                ok = {}
                for st in STATIONS.all():
                    try:
                        ok[st.name] = _store_for(st.name).ping()
                    except Exception:  # noqa: BLE001
                        ok[st.name] = False
                return self._json(200, {"status": "ok", "redis": ok})
            if path == "/directory":
                station = self._qs().get("station")
                return self._json(200, {"directory": _store_for(station).directory_list()})
            parts = path.split("/")
            # /families/<fid>
            if len(parts) == 3 and parts[1] == "families":
                station = self._qs().get("station")
                return self._json(200, Orchestrator(_store_for(station)).query(parts[2]))
            # /families/<fid>/jobs/<key>
            if len(parts) == 5 and parts[1] == "families" and parts[3] == "jobs":
                station = self._qs().get("station")
                store = _store_for(station)
                rec = store.get_job(parts[2], parts[4])
                return self._json(200, rec.public_dict())
            # /families/<fid>/jobs/<key>/timeout
            if len(parts) == 6 and parts[1] == "families" and parts[3] == "jobs" and parts[5] == "timeout":
                station = self._qs().get("station")
                store = _store_for(station)
                execution_id = self._qs().get("execution_id")
                status = Orchestrator(store).timeout_status(parts[2], parts[4], execution_id)
                return self._json(200, {"timeout": status})
            return self._json(404, {"error": "not found", "code": "not_found"})
        except (UnknownFamily, UnknownJob) as exc:
            return self._json(404, {"error": str(exc), "code": exc.code})
        except StoreError as exc:
            return self._json(409, {"error": str(exc), "code": exc.code})
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected error on GET %s", path)
            return self._json(500, {"error": str(exc), "code": "internal_error"})

    # -- POST -------------------------------------------------------------- #
    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/")
        try:
            body = self._read_json()
            parts = path.split("/")
            if path == "/families":
                station_name = body.get("station", STATIONS.all()[0].name)
                store = _store_for(station_name)
                orch = Orchestrator(store)
                other = STATIONS.other(station_name)
                ostore = _store_for(other.name)

                def _dual_write(fid: str, entry: dict) -> None:
                    ostore.directory_put(fid, entry)

                entry = orch.create_family(
                    str(body["family_id"]),
                    str(body.get("work_order", body["family_id"])),
                    body["jobs"],
                    directory_writer=_dual_write,
                )
                return self._json(201, {"accepted": True, "family": entry})
            if len(parts) == 4 and parts[1] == "families" and parts[3] == "handover":
                target = str(body.get("target", ""))
                # 接续请求可投递到任一工位 API: 在接收请求的库上判定归属,
                # 由该库的 Orchestrator 执行 (target 名称保持调用方视角)
                req_station = self._qs().get("station")
                store = _store_for(req_station)
                result = Orchestrator(store).handover(parts[2], target)
                return self._json(200, {"handover": result.as_dict()})
            if len(parts) == 4 and parts[1] == "families" and parts[3] == "cancel":
                station = self._qs().get("station")
                store = _store_for(station)
                rec = Orchestrator(store).cancel_job(parts[2], str(body["job_key"]))
                return self._json(200, {"canceled": rec.public_dict()})
            # /families/<fid>/jobs/<key>/timeout
            if len(parts) == 6 and parts[1] == "families" and parts[3] == "jobs" and parts[5] == "timeout":
                station = self._qs().get("station")
                store = _store_for(station)
                response = Orchestrator(store).adjust_timeout(
                    parts[2],
                    parts[4],
                    timeout=body.get("timeout"),
                    extend_by=body.get("extend_by"),
                    deadline=body.get("deadline"),
                    execution_id=body.get("execution_id") or self._qs().get("execution_id"),
                )
                return self._json(200, {"adjusted": response})
            return self._json(404, {"error": "not found", "code": "not_found"})
        except KeyError as exc:
            return self._json(400, {"error": f"missing field {exc}", "code": "bad_request"})
        except json.JSONDecodeError as exc:
            return self._json(400, {"error": f"invalid json: {exc}", "code": "bad_request"})
        except StoreError as exc:
            status = 404 if isinstance(exc, (UnknownFamily, UnknownJob)) else 409
            return self._json(status, {"error": str(exc), "code": exc.code})
        except Exception as exc:  # noqa: BLE001
            log.exception("unexpected error on POST %s", path)
            return self._json(500, {"error": str(exc), "code": "internal_error"})


def serve(host: str = "0.0.0.0", port: int = 8080) -> None:
    httpd = ThreadingHTTPServer((host, port), Handler)
    log.info("handover API listening on %s:%s", host, port)
    httpd.serve_forever()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    import os

    serve(port=int(os.environ.get("API_PORT", "8080")))
