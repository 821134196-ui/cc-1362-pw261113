"""HTTP 接口层：把 QueueEngine 暴露为 JSON over HTTP。

路由：
    GET  /health
    POST /clients/register          {"client_id", "role"}
    POST /tasks/enqueue             {"role", "payload", "priority"?}
    POST /tasks/lease               {"client_id", "max_tasks"}
    POST /tasks/ack                 {"client_id", "task_ids":[...]}
    POST /tasks/return              {"client_id", "task_ids":[...]}
    POST /tasks/renew               {"client_id", "task_ids":[...]}
    GET  /stats
"""

from __future__ import annotations

import json
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .engine import BrokerError, QueueEngine
from .policy import CreditPolicy, FixedBatchPolicy, RateCreditPolicy


def build_policy(name: str, lease_ttl: float) -> CreditPolicy:
    if name == "fixed":
        return FixedBatchPolicy(cap=4)
    if name == "rate":
        return RateCreditPolicy(lease_ttl=lease_ttl, min_cap=1, max_cap=16)
    raise ValueError(f"未知策略: {name!r}")


class _Handler(BaseHTTPRequestHandler):
    engine: QueueEngine  # 由 server 工厂注入到类上

    def log_message(self, fmt: str, *args) -> None:  # 安静一点
        if getattr(self.server, "verbose", False):
            sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def _send(self, status: int, body) -> None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            raise BrokerError(400, "请求体必须是 JSON")
        raw = self.rfile.read(length)
        try:
            body = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BrokerError(400, f"非法 JSON: {exc}") from exc
        if not isinstance(body, dict):
            raise BrokerError(400, "请求体必须是 JSON 对象")
        return body

    def do_GET(self) -> None:  # noqa: N802
        try:
            if self.path == "/health":
                self._send(200, {"ok": True})
            elif self.path == "/stats":
                self._send(200, self.engine.stats())
            else:
                self._send(404, {"error": "not found", "path": self.path})
        except Exception as exc:  # noqa: BLE001
            self._send(500, {"error": repr(exc)})

    def do_POST(self) -> None:  # noqa: N802
        try:
            body = self._read_json()
            eng = self.engine
            if self.path == "/clients/register":
                result = eng.register_client(body["client_id"], body["role"])
            elif self.path == "/tasks/enqueue":
                result = eng.enqueue(
                    role=body["role"],
                    payload=body["payload"],
                    priority=int(body.get("priority", 0)),
                    task_id=body.get("task_id"),
                )
            elif self.path == "/tasks/lease":
                result = {
                    "tasks": eng.lease(body["client_id"], int(body["max_tasks"]))
                }
            elif self.path == "/tasks/ack":
                result = eng.ack(body["client_id"], list(body["task_ids"]))
            elif self.path == "/tasks/return":
                result = eng.return_tasks(body["client_id"], list(body["task_ids"]))
            elif self.path == "/tasks/renew":
                result = eng.renew(body["client_id"], list(body["task_ids"]))
            else:
                self._send(404, {"error": "not found", "path": self.path})
                return
            self._send(200, result)
        except BrokerError as exc:
            self._send(exc.status, {"error": exc.message})
        except KeyError as exc:
            self._send(400, {"error": f"缺少必填字段: {exc.args[0]!r}"})
        except (TypeError, ValueError) as exc:
            self._send(400, {"error": str(exc)})
        except Exception as exc:  # noqa: BLE001
            self._send(500, {"error": repr(exc)})


def create_server(
    db_path: str,
    host: str = "127.0.0.1",
    port: int = 0,
    lease_ttl: float = 30.0,
    max_attempts: int = 3,
    global_window: int = 64,
    policy: str = "fixed",
    reaper_interval: float | None = None,
) -> ThreadingHTTPServer:
    engine = QueueEngine(
        db_path=db_path,
        lease_ttl=lease_ttl,
        max_attempts=max_attempts,
        global_window=global_window,
        policy=build_policy(policy, lease_ttl),
        reaper_interval=reaper_interval,
    )

    class _BoundHandler(_Handler):
        pass

    _BoundHandler.engine = engine
    httpd = ThreadingHTTPServer((host, port), _BoundHandler)
    httpd.engine = engine  # type: ignore[attr-defined]

    # 注意：httpd.shutdown() 必须从 serve_forever() 之外的线程调用——
    # 在信号处理器（主线程）里直接调用会与 serve_forever 的 selector 循环死锁。
    # 因此信号处理器只负责起一个独立线程去触发 shutdown。
    def _request_shutdown(signum, frame):  # noqa: ANN001
        threading.Thread(target=httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _request_shutdown)
    signal.signal(signal.SIGINT, _request_shutdown)
    return httpd


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="任务队列代理 HTTP 服务")
    parser.add_argument("--db", required=True, help="SQLite 落盘路径")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--lease-ttl", type=float, default=30.0)
    parser.add_argument("--max-attempts", type=int, default=3)
    parser.add_argument("--global-window", type=int, default=64)
    parser.add_argument(
        "--policy", choices=["fixed", "rate"], default="fixed"
    )
    parser.add_argument("--reaper-interval", type=float, default=None)
    args = parser.parse_args(argv)

    httpd = create_server(
        db_path=args.db,
        host=args.host,
        port=args.port,
        lease_ttl=args.lease_ttl,
        max_attempts=args.max_attempts,
        global_window=args.global_window,
        policy=args.policy,
        reaper_interval=args.reaper_interval,
    )
    print(
        f"broker listening on http://{args.host}:{httpd.server_address[1]} "
        f"(db={args.db}, policy={args.policy}, ttl={args.lease_ttl}s)",
        flush=True,
    )
    try:
        httpd.serve_forever()
    finally:
        httpd.engine.close()
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
