"""测试辅助：真实 HTTP 客户端与子进程 broker 管理（仅用标准库）。"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class HttpClient:
    def __init__(self, base_url: str):
        self.base_url = base_url.rstrip("/")

    def _request(self, method: str, path: str, body=None, timeout: float = 10.0):
        data = None
        headers = {"Content-Type": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(
            self.base_url + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def get(self, path: str):
        return self._request("GET", path)

    def post(self, path: str, body):
        return self._request("POST", path, body)

    # 业务快捷方式
    def register(self, client_id: str, role: str):
        return self.post("/clients/register", {"client_id": client_id, "role": role})

    def enqueue(self, role: str, payload, priority: int = 0, task_id=None):
        body = {"role": role, "payload": payload, "priority": priority}
        if task_id is not None:
            body["task_id"] = task_id
        return self.post("/tasks/enqueue", body)

    def lease(self, client_id: str, max_tasks: int):
        return self.post("/tasks/lease", {"client_id": client_id, "max_tasks": max_tasks})

    def ack(self, client_id: str, task_ids: list[str]):
        return self.post("/tasks/ack", {"client_id": client_id, "task_ids": task_ids})

    def return_tasks(self, client_id: str, task_ids: list[str]):
        return self.post("/tasks/return", {"client_id": client_id, "task_ids": task_ids})

    def renew(self, client_id: str, task_ids: list[str]):
        return self.post("/tasks/renew", {"client_id": client_id, "task_ids": task_ids})

    def stats(self):
        return self.get("/stats")[1]


def wait_until(predicate, timeout: float = 10.0, interval: float = 0.05):
    """轮询直到 predicate 为真，超时抛出 AssertionError。"""
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"等待条件超时，最后值={last!r}")


class BrokerProc:
    """以独立子进程启动真实 HTTP broker，用于并发与落盘重启测试。"""

    def __init__(
        self,
        policy: str = "fixed",
        lease_ttl: float = 0.8,
        max_attempts: int = 3,
        global_window: int = 16,
        reaper_interval: float = 0.1,
        db_path: str | None = None,
    ):
        self.tmpdir = tempfile.mkdtemp(prefix="broker-test-")
        self.db_path = db_path or os.path.join(self.tmpdir, "queue.db")
        self.proc: subprocess.Popen | None = None
        self._args = dict(
            policy=policy,
            lease_ttl=lease_ttl,
            max_attempts=max_attempts,
            global_window=global_window,
            reaper_interval=reaper_interval,
        )
        self.client = self.start()

    def start(self) -> HttpClient:
        port = 0  # 让内核分配空闲端口
        # 不用 -I：隔离模式会把 cwd/PYTHONPATH 排除出 sys.path，无法导入 broker 包。
        # 本项目仅运行自有代码、读取测试临时目录中的数据库，无不可信下载数据。
        cmd = [
            sys.executable,
            "-m",
            "broker.server",
            "--db",
            self.db_path,
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--policy",
            self._args["policy"],
            "--lease-ttl",
            str(self._args["lease_ttl"]),
            "--max-attempts",
            str(self._args["max_attempts"]),
            "--global-window",
            str(self._args["global_window"]),
            "--reaper-interval",
            str(self._args["reaper_interval"]),
        ]
        self.proc = subprocess.Popen(
            cmd,
            cwd=REPO_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        assert self.proc.stdout is not None
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError(f"broker 启动失败: {self.proc.wait()}")
        # "broker listening on http://127.0.0.1:PORT (...)"
        token = "on http://127.0.0.1:"
        assert token in line, f"无法解析监听地址: {line!r}"
        bound_port = int(line.split(token, 1)[1].split(" ", 1)[0])
        client = HttpClient(f"http://127.0.0.1:{bound_port}")
        wait_until(lambda: client.get("/health")[0] == 200, timeout=5.0)
        return client

    def stop(self) -> str:
        assert self.proc is not None
        self.proc.terminate()
        try:
            self.proc.wait(timeout=5)
            out = self.proc.stdout.read() if self.proc.stdout else ""
        except subprocess.TimeoutExpired:
            self.proc.kill()
            out, _ = self.proc.communicate()
        return out or ""

    def restart(self) -> HttpClient:
        self.stop()
        return self.start()

    def cleanup(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.stop()
        # 清理 SQLite 主库与 WAL 侧车文件及临时目录
        import shutil

        shutil.rmtree(self.tmpdir, ignore_errors=True)
