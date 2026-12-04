"""引擎级单元测试：注入假时钟，精确控制租约超时。"""

import os
import shutil
import tempfile
import unittest

from broker.engine import QueueEngine, PENDING, LEASED, DONE, DEAD
from broker.policy import FixedBatchPolicy, RateCreditPolicy


class FakeClock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt


class EngineTest(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.tmp = tempfile.mkdtemp(prefix="broker-unit-")
        self.db = os.path.join(self.tmp, "q.db")
        self.eng = QueueEngine(
            self.db,
            lease_ttl=10.0,
            max_attempts=3,
            global_window=16,
            policy=FixedBatchPolicy(cap=4),
            reaper_interval=60.0,  # 测试里手动调 reap，后台线程基本不跑
            time_func=self.clock,
        )

    def tearDown(self):
        self.eng.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _seed(self, role="transcode", n=10, priority=0):
        for i in range(n):
            self.eng.enqueue(role, {"i": i}, priority=priority, task_id=f"{role}-{i}")

    def test_batch_lease_ack_and_local_window(self):
        self.eng.register_client("c1", "transcode")
        self._seed(n=10)
        got = self.eng.lease("c1", 4)
        self.assertEqual(len(got), 4)  # 固定 cap=4
        # 本地窗口占满：再领不到
        self.assertEqual(self.eng.lease("c1", 4), [])
        self.eng.ack("c1", [t["id"] for t in got[:2]])
        got2 = self.eng.lease("c1", 4)
        self.assertEqual(len(got2), 2)  # 只释放出 2 个名额
        self.assertEqual({t["status"] for t in got2}, {LEASED})

    def test_partial_return_releases_window_and_keeps_attempts(self):
        self.eng.register_client("c1", "transcode")
        self._seed(n=6)
        got = self.eng.lease("c1", 4)
        keep, send_back = got[:3], got[3:]
        res = self.eng.return_tasks("c1", [t["id"] for t in send_back])
        self.assertEqual(res["returned"], 1)
        # 退回的任务回到 pending，attempts 不增加（return 不计重派尝试）
        row = self.eng._conn.execute(
            "SELECT * FROM tasks WHERE id=?", (send_back[0]["id"],)
        ).fetchone()
        self.assertEqual(row["status"], PENDING)
        self.assertEqual(row["attempts"], 1)
        self.assertIsNone(row["leased_by"])
        # 窗口立即释放，可再领；保留的 3 个仍在租约中
        again = self.eng.lease("c1", 4)
        self.assertEqual([t["id"] for t in again], [send_back[0]["id"]])
        still_held = self.eng._conn.execute(
            "SELECT COUNT(*) AS n FROM tasks WHERE leased_by=? AND status=?",
            ("c1", LEASED),
        ).fetchone()["n"]
        self.assertEqual(still_held, 4)  # 3 保留 + 1 重领

    def test_returned_task_reusable_by_other_client(self):
        self.eng.register_client("c1", "transcode")
        self.eng.register_client("c2", "transcode")
        self._seed(n=4)
        got = self.eng.lease("c1", 4)
        self.eng.return_tasks("c1", [t["id"] for t in got])
        got2 = self.eng.lease("c2", 4)
        self.assertEqual(len(got2), 4)
        self.assertEqual({t["leased_by"] for t in got2}, {"c2"})

    def test_role_isolation(self):
        self.eng.register_client("v", "transcode")
        self.eng.register_client("t", "thumbnail")
        self._seed("transcode", n=3)
        self._seed("thumbnail", n=2)
        self.assertEqual([t["id"] for t in self.eng.lease("v", 10)],
                         ["transcode-0", "transcode-1", "transcode-2"])
        self.assertEqual([t["id"] for t in self.eng.lease("t", 10)],
                         ["thumbnail-0", "thumbnail-1"])
        # 跨 role 注册冲突
        with self.assertRaises(Exception):
            self.eng.register_client("v", "notify")

    def test_priority_order_within_role(self):
        self.eng.register_client("c1", "transcode")
        self.eng.enqueue("transcode", {"n": 1}, priority=0, task_id="p0-a")
        self.eng.enqueue("transcode", {"n": 2}, priority=2, task_id="p2-a")
        self.eng.enqueue("transcode", {"n": 3}, priority=1, task_id="p1-a")
        self.eng.enqueue("transcode", {"n": 4}, priority=2, task_id="p2-b")
        got = self.eng.lease("c1", 10)
        self.assertEqual(
            [t["id"] for t in got], ["p2-a", "p2-b", "p1-a", "p0-a"]
        )

    def test_renew_holds_lease_past_original_ttl(self):
        self.eng.register_client("c1", "transcode")
        self._seed(n=2)
        got = self.eng.lease("c1", 2)
        ids = [t["id"] for t in got]
        self.clock.advance(9.0)
        self.eng.renew("c1", ids)  # 续租：expires 重置为 t+10
        self.clock.advance(9.0)   # 距原过期已过 18s
        # 还没到新的过期点，reaper 不应动它
        self.assertEqual(self.eng.reap_expired(), {"requeued": 0, "dead": 0})
        held = self.eng._conn.execute(
            "SELECT status FROM tasks WHERE id=?", (ids[0],)
        ).fetchone()["status"]
        self.assertEqual(held, LEASED)
        self.clock.advance(2.0)  # 续租后也过期
        res = self.eng.reap_expired()
        self.assertEqual(res["requeued"], 2)

    def test_timeout_requeue_then_dead_letter(self):
        self.eng.register_client("c1", "transcode")
        self._seed(n=1)
        for attempt in range(1, 4):
            got = self.eng.lease("c1", 1)
            self.assertEqual(len(got), 1)
            self.assertEqual(got[0]["attempts"], attempt)
            self.clock.advance(11.0)
            if attempt < 3:
                res = self.eng.reap_expired()
                self.assertEqual(res["requeued"], 1)
                row = self.eng._conn.execute(
                    "SELECT status, attempts FROM tasks WHERE id=?",
                    ("transcode-0",),
                ).fetchone()
                self.assertEqual(row["status"], PENDING)
                self.assertEqual(row["attempts"], attempt)
            else:
                res = self.eng.reap_expired()
                self.assertEqual(res["dead"], 1)
        row = self.eng._conn.execute(
            "SELECT status FROM tasks WHERE id=?", ("transcode-0",)
        ).fetchone()
        self.assertEqual(row["status"], DEAD)
        # 死信不再被派发
        self.assertEqual(self.eng.lease("c1", 1), [])

    def test_global_window_caps_total_inflight(self):
        self.eng.register_client("c1", "transcode")
        self.eng.register_client("c2", "transcode")
        self._seed(n=20)
        a = self.eng.lease("c1", 4)
        b = self.eng.lease("c2", 4)
        c = self.eng.lease("c1", 4)  # c1 窗口满 -> []
        self.assertEqual(len(a), 4)
        self.assertEqual(len(b), 4)
        self.assertEqual(c, [])
        stats = self.eng.stats()
        self.assertEqual(stats["in_flight"], 8)
        self.assertLessEqual(stats["in_flight"], stats["global_window"])

    def test_strict_ownership_checks(self):
        from broker.engine import BrokerError

        self.eng.register_client("c1", "transcode")
        self.eng.register_client("c2", "transcode")
        self._seed(n=2)
        got = self.eng.lease("c1", 2)
        ids = [t["id"] for t in got]
        # 别人不能 ack / renew / return
        for op in ("ack", "renew", "return_tasks"):
            with self.assertRaises(BrokerError) as ctx:
                getattr(self.eng, op)("c2", ids[:1])
            self.assertEqual(ctx.exception.status, 409)
        # 不存在的任务
        with self.assertRaises(BrokerError) as ctx:
            self.eng.ack("c1", ["nope"])
        self.assertEqual(ctx.exception.status, 404)
        # 正常 ack 后不能重复 ack
        self.eng.ack("c1", ids[:1])
        with self.assertRaises(BrokerError) as ctx:
            self.eng.ack("c1", ids[:1])
        self.assertEqual(ctx.exception.status, 409)


class RatePolicyTest(unittest.TestCase):
    def test_cap_tracks_ack_rate_and_starves_silent_client(self):
        clock = FakeClock()
        policy = RateCreditPolicy(lease_ttl=10.0, min_cap=1, max_cap=16, window=20.0)
        # 无确认历史 -> cap 始终为最小值 1
        self.assertEqual(policy.recompute_cap("greedy", 1, clock()), 1)
        # 每秒确认 1 个，持续 10 秒：rate=0.5（window=20），cap=ceil(0.5*10*2)=10
        for _ in range(10):
            clock.advance(1.0)
            policy.note_ack("worker", 1, clock())
        cap = policy.recompute_cap("worker", 1, clock())
        self.assertEqual(cap, 10)
        # 停止确认，窗口滑出后 cap 回落到 min
        clock.advance(21.0)
        self.assertEqual(policy.recompute_cap("worker", cap, clock()), 1)
        # 超时事件会清空确认历史，cap 立即缩回
        for _ in range(5):
            clock.advance(1.0)
            policy.note_ack("worker2", 1, clock())
        self.assertGreater(policy.recompute_cap("worker2", 1, clock()), 1)
        policy.note_expire("worker2", 5, clock())
        self.assertEqual(policy.recompute_cap("worker2", 8, clock()), 1)


if __name__ == "__main__":
    unittest.main()
