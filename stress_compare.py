#!/usr/bin/env python3
"""独立压测脚本：固定批量额度 vs 按确认速率额度。

场景：同一角色 N 个积压，1 个只领不做的贪婪客户端 + K 个诚实工作者并发。
输出两种策略下的公平性、窗口占用、超时重派次数与完成耗时对比。

用法：
    python3 stress_compare.py [--tasks 120] [--workers 3] [--ttl 0.6]
"""

from __future__ import annotations

import argparse
import threading
import time

from tests._http import BrokerProc, wait_until
from tests.test_policy_comparison import gini

ROLE = "transcode"


def run(policy: str, tasks: int, workers: int, ttl: float) -> dict:
    broker = BrokerProc(
        policy=policy,
        lease_ttl=ttl,
        max_attempts=10_000,
        global_window=16,
        reaper_interval=0.1,
    )
    http = broker.client
    worker_ids = [f"w{i}" for i in range(workers)]
    acks = {cid: 0 for cid in ["greedy", *worker_ids]}
    acked_ids: set[str] = set()
    lock = threading.Lock()
    stop = threading.Event()
    try:
        http.register("greedy", ROLE)
        for cid in worker_ids:
            http.register(cid, ROLE)
        for i in range(tasks):
            http.enqueue(ROLE, {"i": i}, task_id=f"j{i}")

        def greedy():
            while not stop.is_set():
                http.lease("greedy", 32)
                time.sleep(0.05)

        def worker(cid: str):
            while not stop.is_set():
                _, body = http.lease(cid, 8)
                batch = body["tasks"]
                if not batch:
                    time.sleep(0.03)
                    continue
                time.sleep(0.02)
                ids = [t["id"] for t in batch]
                st, _ = http.ack(cid, ids)
                if st == 200:
                    with lock:
                        acked_ids.update(ids)
                        acks[cid] += len(ids)

        threads = [
            threading.Thread(target=greedy, name="greedy"),
            *[threading.Thread(target=worker, args=(cid,), name=cid)
              for cid in worker_ids],
        ]
        t0 = time.monotonic()
        for t in threads:
            t.start()
        wait_until(lambda: http.stats()["tasks"]["done"] == tasks, timeout=60.0)
        elapsed = time.monotonic() - t0
        stop.set()
        for t in threads:
            t.join(timeout=5)

        stats = http.stats()
        return {
            "policy": policy,
            "elapsed": elapsed,
            "stats": stats,
            "acks": acks,
            "unique_acked": len(acked_ids),
            "gini": gini([float(acks[c]) for c in worker_ids]),
        }
    finally:
        broker.cleanup()


def main() -> int:
    parser = argparse.ArgumentParser(description="额度策略公平性对比压测")
    parser.add_argument("--tasks", type=int, default=120)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--ttl", type=float, default=0.6)
    args = parser.parse_args()

    results = []
    for policy in ("fixed", "rate"):
        print(f"-> 运行 {policy} 策略（tasks={args.tasks}, workers={args.workers}）...")
        results.append(run(policy, args.tasks, args.workers, args.ttl))

    print("\n================ 策略对比结果 ================")
    header = f"{'指标':<22}{'fixed(固定批量)':>20}{'rate(按确认速率)':>20}"
    print(header)
    print("-" * len(header))
    rows = [
        ("完成耗时(s)", f"{results[0]['elapsed']:.3f}", f"{results[1]['elapsed']:.3f}"),
        ("唯一确认任务数", results[0]["unique_acked"], results[1]["unique_acked"]),
        ("死信数", results[0]["stats"]["tasks"]["dead"],
         results[1]["stats"]["tasks"]["dead"]),
        ("工作者 ack 基尼系数", f"{results[0]['gini']:.3f}", f"{results[1]['gini']:.3f}"),
    ]
    for label, a, b in rows:
        print(f"{label:<22}{str(a):>20}{str(b):>20}")

    for r in results:
        print(f"\n[{r['policy']}] 客户端明细：")
        print(f"  {'client':<10}{'cap':>5}{'outstanding':>12}{'acks':>7}"
              f"{'timeouts':>10}{'ack_rate':>10}")
        for c in r["stats"]["clients"]:
            print(f"  {c['client_id']:<10}{c['cap']:>5}{c['outstanding']:>12}"
                  f"{c['acks']:>7}{c['timeouts']:>10}{c['ack_rate']:>10}")

    # 核对断言
    fixed, rate = results
    assert fixed["unique_acked"] == args.tasks, "fixed: 存在重复派发/丢失"
    assert rate["unique_acked"] == args.tasks, "rate: 存在重复派发/丢失"
    g = next(c for c in fixed["stats"]["clients"] if c["client_id"] == "greedy")
    r_g = next(c for c in rate["stats"]["clients"] if c["client_id"] == "greedy")
    assert g["cap"] == 4 and g["outstanding"] <= 4
    assert r_g["cap"] == 1 and r_g["outstanding"] <= 1
    assert r_g["timeouts"] < g["timeouts"], "rate 应减少贪婪者造成的超时重派"
    print("\n✓ 核对通过：无重复派发；贪婪者被限制在本地窗口内；"
          "rate 下其 cap 压至 1、超时重派更少。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
