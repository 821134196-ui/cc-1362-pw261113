"""HTTP 端到端测试：真实并发请求 + 子进程重启验证队列落盘。"""

import threading
import time
import unittest

from tests._http import BrokerProc, wait_until


class HTTPFlowTest(unittest.TestCase):
    def setUp(self):
        self.broker = BrokerProc(policy="fixed", lease_ttl=0.8, max_attempts=3,
                                 global_window=16, reaper_interval=0.1)
        self.http = self.broker.client

    def tearDown(self):
        self.broker.cleanup()

    def test_batch_lease_partial_return_and_ack(self):
        st, _ = self.http.register("c1", "transcode")
        self.assertEqual(st, 200)
        for i in range(10):
            st, _ = self.http.enqueue("transcode", {"i": i}, task_id=f"t{i}")
            self.assertEqual(st, 200)
        st, body = self.http.lease("c1", 4)
        self.assertEqual(st, 200)
        self.assertEqual(len(body["tasks"]), 4)
        ids = [t["id"] for t in body["tasks"]]
        # 窗口满，再领为空
        _, body = self.http.lease("c1", 4)
        self.assertEqual(body["tasks"], [])
        # 实际开始前退回 2 个
        st, body = self.http.return_tasks("c1", ids[:2])
        self.assertEqual(st, 200)
        self.assertEqual(body["returned"], 2)
        # 退回的立刻可再领
        _, body = self.http.lease("c1", 4)
        self.assertEqual([t["id"] for t in body["tasks"]], ids[:2])
        # 全部确认
        st, body = self.http.ack("c1", ids)
        self.assertEqual(body["acked"], 4)
        stats = self.http.stats()
        self.assertEqual(stats["tasks"]["done"], 4)
        self.assertEqual(stats["tasks"]["pending"], 6)
        self.assertEqual(stats["clients"][0]["acks"], 4)

    def test_role_isolation_over_http(self):
        self.http.register("v1", "transcode")
        self.http.register("t1", "thumbnail")
        for i in range(3):
            self.http.enqueue("transcode", {"i": i}, task_id=f"v{i}")
        for i in range(2):
            self.http.enqueue("thumbnail", {"i": i}, task_id=f"th{i}")
        _, v = self.http.lease("v1", 10)
        _, th = self.http.lease("t1", 10)
        self.assertEqual({t["id"] for t in v["tasks"]}, {"v0", "v1", "v2"})
        self.assertEqual({t["id"] for t in th["tasks"]}, {"th0", "th1"})
        # 非法 role / 重复注册不同 role
        st, body = self.http.register("x", "nonsense")
        self.assertEqual(st, 400)
        st, body = self.http.register("v1", "notify")
        self.assertEqual(st, 409)

    def test_three_priority_levels_drain_in_order(self):
        self.http.register("c1", "transcode")
        plan = [("a", 0), ("b", 2), ("c", 1), ("d", 2), ("e", 0), ("f", 1)]
        for tid, prio in plan:
            self.http.enqueue("transcode", {"x": tid}, priority=prio, task_id=tid)
        # fixed cap=4，一次只能领 4 个；分两次领取，顺序仍须严格按优先级
        _, body = self.http.lease("c1", 10)
        first = [t["id"] for t in body["tasks"]]
        self.assertEqual(first, ["b", "d", "c", "f"])
        self.http.ack("c1", first)
        _, body = self.http.lease("c1", 10)
        second = [t["id"] for t in body["tasks"]]
        order = first + second
        # 优先级 2 -> 1 -> 0，同级按入队顺序
        self.assertEqual(order, ["b", "d", "c", "f", "a", "e"])
        # 三级优先级同时积压时，全部按优先级派发，pending 清零
        stats = self.http.stats()
        self.assertEqual(stats["tasks"]["pending"], 0)
        self.assertEqual(stats["tasks"]["done"] + stats["tasks"]["leased"], 6)

    def test_renew_prevents_timeout_redispatch(self):
        # ttl=0.8s：每 0.4s 续租一次，4 次续租累计 1.6s 后租约仍应有效
        self.http.register("c1", "transcode")
        self.http.enqueue("transcode", {"k": 1}, task_id="x1")
        _, body = self.http.lease("c1", 1)
        tid = body["tasks"][0]["id"]
        for _ in range(4):
            time.sleep(0.4)
            st, body = self.http.renew("c1", [tid])
            self.assertEqual(st, 200)
        stats = self.http.stats()
        self.assertEqual(stats["tasks"]["leased"], 1)
        self.assertEqual(stats["tasks"]["pending"], 0)
        # 不再续租，等一个 ttl 后应被重派
        wait_until(
            lambda: self.http.stats()["tasks"]["pending"] == 1, timeout=3.0
        )

    def test_timeout_redispatch_and_dead_letter(self):
        self.http.register("lazy", "transcode")
        self.http.register("worker", "transcode")
        self.http.enqueue("transcode", {"k": 1}, task_id="job")
        self.http.lease("lazy", 1)  # 领走但不做
        # 超时后回 pending，可被 worker 领走（lazy 也在重试领取，谁先抢到都合法，
        # 这里直接由 worker 领；若被 lazy 抢走则等它再次超时后再领）
        wait_until(
            lambda: self.http.stats()["tasks"]["pending"] == 1, timeout=3.0
        )
        body = {"tasks": []}
        for _ in range(10):
            _, body = self.http.lease("worker", 1)
            if body["tasks"]:
                break
            time.sleep(0.3)
        self.assertEqual([t["id"] for t in body["tasks"]], ["job"])
        self.assertEqual(body["tasks"][0]["attempts"], 2)
        self.http.ack("worker", ["job"])
        wait_until(lambda: self.http.stats()["tasks"]["done"] == 1)
        # 另一个任务连续超时 3 次 -> dead
        self.http.enqueue("transcode", {"k": 2}, task_id="cursed")
        for expected_attempt in (1, 2, 3):
            self.http.lease("lazy", 1)
            if expected_attempt < 3:
                wait_until(
                    lambda: self.http.stats()["tasks"]["pending"] == 1, timeout=3.0
                )
            else:
                wait_until(
                    lambda: self.http.stats()["tasks"]["dead"] == 1, timeout=3.0
                )
        stats = self.http.stats()
        # lazy 累计超时：job 1 次 + cursed 3 轮各 1 次 = 4（进死信那轮也计 timeout）
        lazy = next(c for c in stats["clients"] if c["client_id"] == "lazy")
        self.assertEqual(lazy["timeouts"], 4)
        # worker 成功确认过 job
        worker = next(c for c in stats["clients"] if c["client_id"] == "worker")
        self.assertEqual(worker["acks"], 1)

    def test_concurrent_leases_never_double_dispatch(self):
        self.http.register("c1", "transcode")
        for i in range(100):
            self.http.enqueue("transcode", {"i": i}, task_id=f"j{i}")
        results: list[list[str]] = []
        errors: list[Exception] = []
        barrier = threading.Barrier(8)

        def grab():
            try:
                barrier.wait()
                _, body = self.http.lease("c1", 20)
                results.append([t["id"] for t in body["tasks"]])
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=grab) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
        self.assertEqual(errors, [])
        all_ids = [tid for batch in results for tid in batch]
        self.assertEqual(len(all_ids), len(set(all_ids)), "同一任务被派发给多个请求")
        # fixed cap=4：8 个并发请求总共最多拿到 4 个（本地窗口约束）
        self.assertEqual(len(all_ids), 4)

    def test_greedy_client_cannot_drain_window_fixed_policy(self):
        self.http.register("greedy", "transcode")
        self.http.register("honest", "transcode")
        for i in range(30):
            self.http.enqueue("transcode", {"i": i}, task_id=f"g{i}")
        # 贪婪者反复领，最多持有 cap=4
        _, body = self.http.lease("greedy", 30)
        self.assertEqual(len(body["tasks"]), 4)
        self.http.lease("greedy", 30)
        # 诚实客户端仍可立即领到任务（全局窗口 16，贪婪者只占 4）
        _, body = self.http.lease("honest", 4)
        self.assertEqual(len(body["tasks"]), 4)
        stats = self.http.stats()
        self.assertEqual(stats["in_flight"], 8)
        self.assertEqual(stats["tasks"]["pending"], 22)

    def test_persistence_across_restart(self):
        self.http.register("c1", "transcode")
        self.http.register("c2", "thumbnail")
        for i in range(6):
            self.http.enqueue("transcode", {"i": i}, task_id=f"r{i}", priority=i % 3)
        for i in range(2):
            self.http.enqueue("thumbnail", {"i": i}, task_id=f"rt{i}")
        _, body = self.http.lease("c1", 4)
        leased_ids = {t["id"] for t in body["tasks"]}
        self.assertEqual(len(leased_ids), 4)
        # 重启进程（同一个 db 文件）
        new_http = self.broker.restart()
        st, _ = new_http.get("/health")
        self.assertEqual(st, 200)
        # 客户端与任务都还在；旧租约在新进程的墙上时钟下立即判定过期
        wait_until(
            lambda: new_http.stats()["tasks"]["leased"] == 0
            and new_http.stats()["tasks"]["pending"] == 8,
            timeout=3.0,
        )
        stats = new_http.stats()
        self.assertEqual(len(stats["clients"]), 2)
        # 重派顺序仍按优先级（c1 的 fixed cap=4，分两次领）。
        # attempts 在领取时递增：重启前领过的 4 个任务再领 -> 2；
        # 从未被领过的 2 个任务首次领取 -> 1。
        all_tasks = []
        for _ in range(2):
            _, body = new_http.lease("c1", 10)
            batch = body["tasks"]
            if not batch:
                break
            all_tasks.extend(batch)
            new_http.ack("c1", [t["id"] for t in batch])
        ids = [t["id"] for t in all_tasks]
        self.assertEqual(len(ids), 6)
        self.assertEqual(sorted(t["attempts"] for t in all_tasks), [1, 1, 2, 2, 2, 2])
        priorities = [t["priority"] for t in all_tasks]
        self.assertEqual(priorities, sorted(priorities, reverse=True))
        wait_until(lambda: new_http.stats()["tasks"]["done"] == 6)

    def test_error_contracts(self):
        st, _ = self.http.post("/tasks/lease", {"client_id": "ghost", "max_tasks": 1})
        self.assertEqual(st, 404)
        self.http.register("c1", "transcode")
        st, _ = self.http.lease("c1", 0)
        self.assertEqual(st, 400)
        st, _ = self.http.ack("c1", ["missing"])
        self.assertEqual(st, 404)
        st, _ = self.http.enqueue("transcode", {"x": 1}, priority=9)
        self.assertEqual(st, 400)
        st, _ = self.http.post("/tasks/ack", {"client_id": "c1"})  # 缺字段
        self.assertEqual(st, 400)


if __name__ == "__main__":
    unittest.main()
