"""客户端额度（credit）策略。

每个客户端有一个 cap：允许同时持有的未完成租约上限。lease 发放量同时受
``cap - 当前未确认数`` 和 broker 全局窗口约束，因此一个只领任务不确认的客户端
无法耗光整个分发窗口。
"""

from __future__ import annotations

import math
from collections import defaultdict, deque


class CreditPolicy:
    """策略接口。"""

    name = "base"

    def initial_cap(self) -> int:
        raise NotImplementedError

    def note_ack(self, client_id: str, n: int, now: float) -> None:
        """客户端确认了 n 个任务。"""

    def note_expire(self, client_id: str, n: int, now: float) -> None:
        """客户端有 n 个租约超时被 reaper 收回。"""

    def recompute_cap(self, client_id: str, current_cap: int, now: float) -> int:
        """重新计算客户端当前 cap（每次 lease 和每个 reaper 周期都会调用）。"""
        raise NotImplementedError

    def ack_rate(self, client_id: str, now: float) -> float:
        """近期确认速率（个/秒），用于统计展示。"""
        return 0.0


class FixedBatchPolicy(CreditPolicy):
    """固定批量策略：所有客户端的 cap 恒定，每次最多领固定数量。"""

    name = "fixed"

    def __init__(self, cap: int = 4):
        if cap < 1:
            raise ValueError("fixed cap 必须 >= 1")
        self._cap = cap

    def initial_cap(self) -> int:
        return self._cap

    def recompute_cap(self, client_id: str, current_cap: int, now: float) -> int:
        return self._cap


class RateCreditPolicy(CreditPolicy):
    """按确认速率给额度（Little 定律：并发额度 ≈ 确认速率 × 租约时长 × 流水线系数）。

    cap(t) = clamp(ceil(ack_rate * lease_ttl * pipeline), min_cap, max_cap)

    - 没有任何确认的客户端 ack_rate=0，cap 收缩到 min_cap（默认 1），无法囤积任务；
    - 稳定确认的客户端 cap 随吞吐上涨，直到 max_cap；
    - ack 时间窗只保存在内存中，broker 重启后从 min_cap 重新爬坡（cap 持久化值会在
      下次 lease/tick 时被重算覆盖）。
    """

    name = "rate"

    def __init__(
        self,
        lease_ttl: float,
        min_cap: int = 1,
        max_cap: int = 16,
        window: float | None = None,
        pipeline: float = 2.0,
    ):
        self.ttl = lease_ttl
        self.min_cap = min_cap
        self.max_cap = max_cap
        self.window = window if window is not None else lease_ttl * 2.0
        self.pipeline = pipeline
        self._ack_times: dict[str, deque[float]] = defaultdict(deque)

    def initial_cap(self) -> int:
        return self.min_cap

    def note_ack(self, client_id: str, n: int, now: float) -> None:
        d = self._ack_times[client_id]
        for _ in range(n):
            d.append(now)
        self._trim(d, now)

    def note_expire(self, client_id: str, n: int, now: float) -> None:
        # 超时代表这批工作未产出确认，丢弃最老的确认历史，避免虚高速率。
        d = self._ack_times[client_id]
        self._trim(d, now)
        for _ in range(min(n, len(d))):
            d.popleft()

    def _trim(self, d: deque[float], now: float) -> None:
        boundary = now - self.window
        while d and d[0] < boundary:
            d.popleft()

    def ack_rate(self, client_id: str, now: float) -> float:
        d = self._ack_times[client_id]
        self._trim(d, now)
        return len(d) / self.window

    def recompute_cap(self, client_id: str, current_cap: int, now: float) -> int:
        rate = self.ack_rate(client_id, now)
        cap = math.ceil(rate * self.ttl * self.pipeline)
        return max(self.min_cap, min(self.max_cap, cap))
