"""队列引擎：SQLite 落盘 + 批量租约 + 超时重派。

任务生命周期：
    pending --lease--> leased --ack--> done
                       |           \--expire--> pending（attempt 未满）/ dead（耗尽）
                       \--return--> pending / dead
                       \--renew---> leased（延长过期时间）

积压按角色（role）隔离：lease 只取与客户端同 role 的 pending 任务；同 role 内部按
（优先级降序、入队顺序）派发。
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from typing import Any

from .policy import CreditPolicy, FixedBatchPolicy

PENDING = "pending"
LEASED = "leased"
DONE = "done"
DEAD = "dead"

VALID_ROLES = {"transcode", "thumbnail", "notify", "index"}
VALID_PRIORITIES = (0, 1, 2)  # 数值越大优先级越高


class BrokerError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


class QueueEngine:
    def __init__(
        self,
        db_path: str,
        lease_ttl: float = 30.0,
        max_attempts: int = 3,
        global_window: int = 64,
        policy: CreditPolicy | None = None,
        reaper_interval: float | None = None,
        time_func=time.time,
    ):
        self.db_path = db_path
        self.lease_ttl = lease_ttl
        self.max_attempts = max_attempts
        self.global_window = global_window
        self.policy: CreditPolicy = policy or FixedBatchPolicy()
        self.reaper_interval = reaper_interval or max(0.05, lease_ttl / 4.0)
        # 可注入时钟，方便单元测试；默认墙上时钟 time.time —— 过期时间戳要落盘，
        # 必须能跨进程比较（monotonic 时钟在不同进程间读数不可比）。
        # 跨进程重启后 reaper 会把旧租约（expires_at < 当前墙上时间）统一收回。
        self._clock = time_func
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._conn = sqlite3.connect(
            db_path,
            check_same_thread=False,
            isolation_level=None,  # 自动提交，事务由我们显式控制
            timeout=30.0,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=30000")
        self._init_schema()
        # 启动即跑一遍：回收上一进程遗留、在新时钟下已过期的租约。
        self.reap_expired()
        self._reaper = threading.Thread(
            target=self._reaper_loop, name="lease-reaper", daemon=True
        )
        self._reaper.start()

    # ------------------------------------------------------------------ 存储

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    id          TEXT PRIMARY KEY,
                    role        TEXT NOT NULL,
                    priority    INTEGER NOT NULL DEFAULT 0,
                    payload     TEXT NOT NULL,
                    status      TEXT NOT NULL,
                    attempts    INTEGER NOT NULL DEFAULT 0,
                    enqueued_at REAL NOT NULL,
                    leased_by   TEXT,
                    leased_at   REAL,
                    expires_at  REAL,
                    seq         INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_dispatch
                    ON tasks(role, status, priority DESC, seq);
                CREATE INDEX IF NOT EXISTS idx_expires ON tasks(status, expires_at);

                CREATE TABLE IF NOT EXISTS clients (
                    id          TEXT PRIMARY KEY,
                    role        TEXT NOT NULL,
                    cap         INTEGER NOT NULL,
                    registered_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS client_stats (
                    client_id   TEXT PRIMARY KEY,
                    acks        INTEGER NOT NULL DEFAULT 0,
                    returns     INTEGER NOT NULL DEFAULT 0,
                    timeouts    INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS meta (
                    key   TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                """
            )

    # ----------------------------------------------------------------- 客户端

    def register_client(self, client_id: str, role: str) -> dict[str, Any]:
        if role not in VALID_ROLES:
            raise BrokerError(400, f"未知 role: {role!r}，合法值: {sorted(VALID_ROLES)}")
        now = self._clock()
        with self._lock:
            row = self._conn.execute(
                "SELECT id, role, cap FROM clients WHERE id=?", (client_id,)
            ).fetchone()
            if row is not None:
                if row["role"] != role:
                    raise BrokerError(
                        409, f"客户端 {client_id!r} 已注册为 role={row['role']!r}"
                    )
                return {"client_id": client_id, "role": role, "cap": row["cap"]}
            cap = self.policy.initial_cap()
            self._conn.execute(
                "INSERT INTO clients(id, role, cap, registered_at) VALUES(?,?,?,?)",
                (client_id, role, cap, now),
            )
            self._conn.execute(
                "INSERT OR IGNORE INTO client_stats(client_id) VALUES(?)", (client_id,)
            )
            return {"client_id": client_id, "role": role, "cap": cap}

    def _get_client(self, client_id: str) -> sqlite3.Row:
        row = self._conn.execute(
            "SELECT * FROM clients WHERE id=?", (client_id,)
        ).fetchone()
        if row is None:
            raise BrokerError(404, f"未注册的客户端: {client_id!r}，请先 register")
        return row

    # ------------------------------------------------------------------ 入队

    def enqueue(
        self,
        role: str,
        payload: Any,
        priority: int = 0,
        task_id: str | None = None,
    ) -> dict[str, Any]:
        if role not in VALID_ROLES:
            raise BrokerError(400, f"未知 role: {role!r}")
        if priority not in VALID_PRIORITIES:
            raise BrokerError(400, f"priority 必须属于 {VALID_PRIORITIES}")
        now = self._clock()
        task_id = task_id or f"t-{uuid.uuid4().hex[:12]}"
        with self._lock:
            seq = int(
                self._conn.execute(
                    "SELECT COALESCE(MAX(seq), 0) + 1 AS n FROM tasks"
                ).fetchone()["n"]
            )
            self._conn.execute(
                """INSERT INTO tasks(id, role, priority, payload, status, attempts,
                                     enqueued_at, seq)
                   VALUES(?,?,?,?,?,0,?,?)""",
                (task_id, role, priority, json.dumps(payload), PENDING, now, seq),
            )
        return self._task_dict(self._conn.execute(
            "SELECT * FROM tasks WHERE id=?", (task_id,)
        ).fetchone())

    # ------------------------------------------------------------------ 租约

    def lease(self, client_id: str, max_tasks: int) -> list[dict[str, Any]]:
        if max_tasks < 1:
            raise BrokerError(400, "max_tasks 必须 >= 1")
        now = self._clock()
        leased: list[dict[str, Any]] = []
        with self._lock:
            client = self._get_client(client_id)
            # 1. 重算该客户端 cap（速率策略在此收缩/扩张）
            cap = self.policy.recompute_cap(client_id, client["cap"], now)
            if cap != client["cap"]:
                self._conn.execute(
                    "UPDATE clients SET cap=? WHERE id=?", (cap, client_id)
                )
            # 2. 客户端本地窗口：cap - 未确认租约
            outstanding = self._conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE leased_by=? AND status=?",
                (client_id, LEASED),
            ).fetchone()["n"]
            client_budget = max(0, cap - outstanding)
            # 3. 全局窗口：所有在飞租约不能超过 global_window
            in_flight = self._conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE status=?", (LEASED,)
            ).fetchone()["n"]
            global_budget = max(0, self.global_window - in_flight)
            budget = min(max_tasks, client_budget, global_budget)
            if budget == 0:
                return []
            rows = self._conn.execute(
                """SELECT id FROM tasks
                   WHERE role=? AND status=?
                   ORDER BY priority DESC, seq ASC
                   LIMIT ?""",
                (client["role"], PENDING, budget),
            ).fetchall()
            if not rows:
                return []
            expires = now + self.lease_ttl
            self._conn.execute("BEGIN")
            try:
                for row in rows:
                    self._conn.execute(
                        """UPDATE tasks SET status=?, leased_by=?, leased_at=?,
                                            expires_at=?, attempts=attempts+1
                           WHERE id=? AND status=?""",
                        (LEASED, client_id, now, expires, row["id"], PENDING),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            leased = [
                self._task_dict(
                    self._conn.execute(
                        "SELECT * FROM tasks WHERE id=?", (row["id"],)
                    ).fetchone()
                )
                for row in rows
            ]
        return leased

    # ------------------------------------------------- ack / return / renew

    def _owned_leased(self, client_id: str, task_ids: list[str]) -> list[sqlite3.Row]:
        if not task_ids:
            raise BrokerError(400, "task_ids 不能为空")
        if len(set(task_ids)) != len(task_ids):
            raise BrokerError(400, "task_ids 存在重复项")
        found: dict[str, sqlite3.Row] = {}
        for tid in task_ids:
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE id=?", (tid,)
            ).fetchone()
            if row is None:
                raise BrokerError(404, f"任务不存在: {tid!r}")
            if row["leased_by"] != client_id or row["status"] != LEASED:
                raise BrokerError(
                    409,
                    f"任务 {tid!r} 当前不在客户端 {client_id!r} 的租约中"
                    f"（status={row['status']}, leased_by={row['leased_by']!r}）",
                )
            found[tid] = row
        return [found[t] for t in task_ids]

    def ack(self, client_id: str, task_ids: list[str]) -> dict[str, Any]:
        with self._lock:
            self._get_client(client_id)
            rows = self._owned_leased(client_id, task_ids)
            self._conn.execute("BEGIN")
            try:
                for row in rows:
                    self._conn.execute(
                        "UPDATE tasks SET status=? WHERE id=?", (DONE, row["id"])
                    )
                self._conn.execute(
                    "UPDATE client_stats SET acks=acks+? WHERE client_id=?",
                    (len(rows), client_id),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            self.policy.note_ack(client_id, len(rows), self._clock())
        return {"acked": len(rows), "task_ids": [r["id"] for r in rows]}

    def return_tasks(self, client_id: str, task_ids: list[str]) -> dict[str, Any]:
        """实际开始前退回：pending 化并立即可被其他客户端领取；attempts 不增加。"""
        with self._lock:
            self._get_client(client_id)
            rows = self._owned_leased(client_id, task_ids)
            self._conn.execute("BEGIN")
            try:
                for row in rows:
                    new_status = PENDING
                    if row["attempts"] >= self.max_attempts:
                        # 极端情况下退回时已达上限（正常 return 不增加 attempts，
                        # 这里只做防御），直接进死信。
                        new_status = DEAD
                    self._conn.execute(
                        """UPDATE tasks SET status=?, leased_by=NULL, leased_at=NULL,
                                            expires_at=NULL WHERE id=?""",
                        (new_status, row["id"]),
                    )
                self._conn.execute(
                    "UPDATE client_stats SET returns=returns+? WHERE client_id=?",
                    (len(rows), client_id),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return {"returned": len(rows), "task_ids": [r["id"] for r in rows]}

    def renew(self, client_id: str, task_ids: list[str]) -> dict[str, Any]:
        with self._lock:
            self._get_client(client_id)
            rows = self._owned_leased(client_id, task_ids)
            expires = self._clock() + self.lease_ttl
            self._conn.execute("BEGIN")
            try:
                for row in rows:
                    self._conn.execute(
                        "UPDATE tasks SET expires_at=? WHERE id=?", (expires, row["id"])
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return {
            "renewed": len(rows),
            "task_ids": [r["id"] for r in rows],
            "expires_at": expires,
        }

    # ------------------------------------------------------------------ reaper

    def reap_expired(self) -> dict[str, int]:
        """收回所有过期租约：未满 attempts 回到 pending，否则进死信。"""
        now = self._clock()
        requeued = dead = 0
        per_client: dict[str, int] = {}
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, leased_by, attempts FROM tasks "
                "WHERE status=? AND expires_at<=?",
                (LEASED, now),
            ).fetchall()
            if not rows:
                return {"requeued": 0, "dead": 0}
            self._conn.execute("BEGIN")
            try:
                for row in rows:
                    if row["attempts"] >= self.max_attempts:
                        self._conn.execute(
                            "UPDATE tasks SET status=?, leased_by=NULL, "
                            "leased_at=NULL, expires_at=NULL WHERE id=?",
                            (DEAD, row["id"]),
                        )
                        dead += 1
                    else:
                        self._conn.execute(
                            "UPDATE tasks SET status=?, leased_by=NULL, "
                            "leased_at=NULL, expires_at=NULL WHERE id=?",
                            (PENDING, row["id"]),
                        )
                        requeued += 1
                    per_client[row["leased_by"]] = (
                        per_client.get(row["leased_by"], 0) + 1
                    )
                for cid, n in per_client.items():
                    self._conn.execute(
                        "UPDATE client_stats SET timeouts=timeouts+? WHERE client_id=?",
                        (n, cid),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            for cid, n in per_client.items():
                self.policy.note_expire(cid, n, now)
                # 速率策略在超时后立即重算 cap 并持久化
                row = self._conn.execute(
                    "SELECT cap FROM clients WHERE id=?", (cid,)
                ).fetchone()
                if row is not None:
                    new_cap = self.policy.recompute_cap(cid, row["cap"], now)
                    if new_cap != row["cap"]:
                        self._conn.execute(
                            "UPDATE clients SET cap=? WHERE id=?", (new_cap, cid)
                        )
        return {"requeued": requeued, "dead": dead}

    def _reaper_loop(self) -> None:
        while not self._stop.wait(self.reaper_interval):
            try:
                self.reap_expired()
            except Exception as exc:  # 后台线程不能静默死掉
                print(f"[reaper] 周期回收失败: {exc!r}", flush=True)

    # ------------------------------------------------------------------ 统计

    def stats(self) -> dict[str, Any]:
        now = self._clock()
        with self._lock:
            counts = {
                r["status"]: r["n"]
                for r in self._conn.execute(
                    "SELECT status, COUNT(*) AS n FROM tasks GROUP BY status"
                ).fetchall()
            }
            by_role = [
                {"role": r["role"], "pending": r["n"]}
                for r in self._conn.execute(
                    "SELECT role, COUNT(*) AS n FROM tasks WHERE status=? "
                    "GROUP BY role ORDER BY role",
                    (PENDING,),
                ).fetchall()
            ]
            by_priority = [
                {"priority": r["priority"], "pending": r["n"]}
                for r in self._conn.execute(
                    "SELECT priority, COUNT(*) AS n FROM tasks WHERE status=? "
                    "GROUP BY priority ORDER BY priority",
                    (PENDING,),
                ).fetchall()
            ]
            in_flight = self._conn.execute(
                "SELECT COUNT(*) AS n FROM tasks WHERE status=?", (LEASED,)
            ).fetchone()["n"]
            clients = []
            for c in self._conn.execute(
                "SELECT c.*, s.acks, s.returns, s.timeouts "
                "FROM clients c LEFT JOIN client_stats s ON s.client_id=c.id "
                "ORDER BY c.id"
            ).fetchall():
                outstanding = self._conn.execute(
                    "SELECT COUNT(*) AS n FROM tasks "
                    "WHERE leased_by=? AND status=?",
                    (c["id"], LEASED),
                ).fetchone()["n"]
                clients.append(
                    {
                        "client_id": c["id"],
                        "role": c["role"],
                        "cap": c["cap"],
                        "outstanding": outstanding,
                        "ack_rate": round(
                            self.policy.ack_rate(c["id"], now), 4
                        ),
                        "acks": c["acks"],
                        "returns": c["returns"],
                        "timeouts": c["timeouts"],
                    }
                )
            return {
                "policy": self.policy.name,
                "lease_ttl": self.lease_ttl,
                "global_window": self.global_window,
                "in_flight": in_flight,
                "tasks": {
                    "pending": counts.get(PENDING, 0),
                    "leased": counts.get(LEASED, 0),
                    "done": counts.get(DONE, 0),
                    "dead": counts.get(DEAD, 0),
                },
                "pending_by_role": by_role,
                "pending_by_priority": by_priority,
                "clients": clients,
            }

    # ------------------------------------------------------------------ 辅助

    def _task_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": row["id"],
            "role": row["role"],
            "priority": row["priority"],
            "payload": json.loads(row["payload"]),
            "status": row["status"],
            "attempts": row["attempts"],
            "leased_by": row["leased_by"],
            "expires_at": row["expires_at"],
        }

    def close(self) -> None:
        self._stop.set()
        self._reaper.join(timeout=2.0)
        with self._lock:
            self._conn.close()
