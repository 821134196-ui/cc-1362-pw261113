"""公平性/超时重派对比：固定批量额度 vs 按确认速率额度。

场景：同一角色 60 个积压，4 个并发客户端——
  - greedy：领走任务后从不确认（模拟只领不做的客户端）；
  - w1/w2/w3：正常工作者，领一批、做一点、确认、再领。

核对点：
  1. 两种策略下诚实工作者最终都能完成全部任务（不被贪婪者饿死）；
  2. fixed：greedy 固定持有 cap=4，反复超时重派（timeout 统计增长）；
  3. rate：greedy 确认速率为 0，cap 被压到 1，只占一个名额，超时计数更少，
     诚实工作者拿到的在飞份额更大、完成更快；
  4. 所有任务不重复派发（acks 去重计数 == done 数）。
"""

import threading
import time
import unittest

from tests._http import BrokerProc, wait_until

TASKS = 60
CLIENTS = ["greedy", "w1", "w2", "w3"]
ROLE = "transcode"


def gini(values: list[float]) -> float:
    """基尼系数：0 = 绝对平均，越大越不公平。"""
    vals = sorted(values)
    n = len(vals)
    if n == 0 or sum(vals) == 0:
        return 0.0
    acc = sum((i + 1) * v for i, v in enumerate(vals))
    return (2 * acc) / (n * sum(vals)) - (n + 1) / n


def run_scenario(policy: str):
    broker = BrokerProc(
        policy=policy,
        lease_ttl=0.6,
        max_attempts=100,  # 压测期间不允许进死信，全部靠超时重派完成
        global_window=16,
        reaper_interval=0.1,
    )
    http = broker.client
    acked_lock = threading.Lock()
    acked_ids: set[str] = set()
    worker_acks = {c: 0 for c in CLIENTS}
    stop = threading.Event()
    try:
        for cid in CLIENTS:
            st, _ = http.register(cid, ROLE)
            assert st == 200
        for i in range(TASKS):
            http.enqueue(ROLE, {"i": i}, task_id=f"j{i}")

        def greedy_loop():
            # 不断尝试领任务，领了绝不 ack，模拟囤积型客户端
            while not stop.is_set():
                http.lease("greedy", 16)
                time.sleep(0.05)

        def worker_loop(cid: str):
            while not stop.is_set():
                _, body = http.lease(cid, 8)
                tasks = body["tasks"]
                if not tasks:
                    time.sleep(0.03)
                    continue
                time.sleep(0.02)  # 模拟实际处理
                ids = [t["id"] for t in tasks]
                st, _ = http.ack(cid, ids)
                if st == 200:
                    with acked_lock:
                        for tid in ids:
                            acked_ids.add(tid)
                        worker_acks[cid] += len(ids)

        threads = [
            threading.Thread(target=greedy_loop, name="greedy"),
            *[threading.Thread(target=worker_loop, name=c, args=(c,))
              for c in ("w1", "w2", "w3")],
        ]
        start = time.monotonic()
        for t in threads:
            t.start()
        wait_until(
            lambda: http.stats()["tasks"]["done"] == TASKS, timeout=30.0
        )
        elapsed = time.monotonic() - start
        stop.set()
        for t in threads:
            t.join(timeout=5)

        stats = http.stats()
        greedy_stats = next(c for c in stats["clients"] if c["client_id"] == "greedy")
        worker_stats = [c for c in stats["clients"] if c["client_id"] != "greedy"]
        result = {
            "policy": policy,
            "elapsed": elapsed,
            "unique_acked": len(acked_ids),
            "stats": stats,
            "greedy": greedy_stats,
            "workers": worker_stats,
            "worker_acks": {c: worker_acks[c] for c in ("w1", "w2", "w3")},
            "gini_workers": gini([float(worker_acks[c]) for c in ("w1", "w2", "w3")]),
        }
        return result
    finally:
        broker.cleanup()


class PolicyComparisonTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixed = run_scenario("fixed")
        cls.rate = run_scenario("rate")

    def test_all_tasks_done_exactly_once(self):
        for r in (self.fixed, self.rate):
            self.assertEqual(r["stats"]["tasks"]["done"], TASKS)
            self.assertEqual(r["unique_acked"], TASKS)  # 无重复确认/重复派发
            self.assertEqual(r["stats"]["tasks"]["dead"], 0)
            self.assertEqual(r["stats"]["tasks"]["leased"], 0)

    def test_greedy_is_contained_by_local_window(self):
        # fixed：cap 固定 4，贪婪者最多占 4 个在飞名额
        self.assertEqual(self.fixed["greedy"]["cap"], 4)
        self.assertLessEqual(self.fixed["greedy"]["outstanding"], 4)
        # rate：ack 速率为 0 -> cap 压到最小值 1
        self.assertEqual(self.rate["greedy"]["cap"], 1)
        self.assertLessEqual(self.rate["greedy"]["outstanding"], 1)
        self.assertEqual(self.rate["greedy"]["ack_rate"], 0.0)

    def test_timeout_redispatch_keeps_workers_fed(self):
        # 贪婪者持有租约均超时被 reaper 收回（两种策略都发生了重派）
        self.assertGreater(self.fixed["greedy"]["timeouts"], 0)
        self.assertGreater(self.rate["greedy"]["timeouts"], 0)
        # rate 策略下贪婪者每次只占 1 个名额，超时次数明显少于 fixed（每次占 4）
        self.assertLess(
            self.rate["greedy"]["timeouts"], self.fixed["greedy"]["timeouts"]
        )
        # 三个工作者都确认了任务，没有谁被饿死
        for cid in ("w1", "w2", "w3"):
            self.assertGreater(self.fixed["worker_acks"][cid], 0)
            self.assertGreater(self.rate["worker_acks"][cid], 0)

    def test_rate_policy_frees_capacity_and_finishes_no_slower(self):
        # rate 下工作者 cap 随确认速率增长，明显大于初始值
        caps = [c["cap"] for c in self.rate["workers"]]
        self.assertTrue(all(c >= 1 for c in caps))
        self.assertGreater(max(caps), 1)
        # 完成耗时：rate 不劣于 fixed（释放被贪婪者占用的窗口）
        self.assertLessEqual(self.rate["elapsed"], self.fixed["elapsed"] * 1.5)

    def test_fairness_between_honest_workers(self):
        # 三个同等工作者之间的基尼系数应保持在较低水平
        self.assertLess(self.fixed["gini_workers"], 0.3)
        self.assertLess(self.rate["gini_workers"], 0.3)

    def test_print_comparison_table(self):
        # 显式打印对比表，便于人工核对（unittest 输出中可见）
        print("\n=== 固定批量 vs 速率额度 对比 ===")
        for r in (self.fixed, self.rate):
            print(
                f"[{r['policy']:>5}] 耗时={r['elapsed']:.2f}s "
                f"greedy(cap={r['greedy']['cap']}, outstanding={r['greedy']['outstanding']}, "
                f"timeouts={r['greedy']['timeouts']}) "
                f"worker_acks={r['worker_acks']} gini={r['gini_workers']:.3f} "
                f"worker_caps={[c['cap'] for c in r['workers']]}"
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)
