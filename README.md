# 任务队列代理（Job Broker）

一个纯标准库实现的持久化任务代理：客户端一次领取一批任务（批量租约），
可以在实际开始前退回部分任务；积压按客户端角色隔离；通过**每客户端额度窗口**
防止"只领不做"的客户端耗光分发容量；支持续租、超时自动重派、死信、多优先级。

无第三方依赖，仅需 Python 3.11+（标准库 `http.server` + `sqlite3`）。

## 目录结构

```
broker/
  policy.py        # 额度策略：固定批量 / 按确认速率自适应
  engine.py        # 队列引擎：SQLite 落盘、租约生命周期、后台 reaper
  server.py        # HTTP JSON 接口（ThreadingHTTPServer，真实并发）
tests/
  test_engine.py           # 引擎单元测试（注入假时钟，精确控制超时）
  test_http_flow.py        # HTTP 端到端：真实并发请求、子进程重启落盘
  test_policy_comparison.py# fixed vs rate 公平性/超时重派对比（unittest 断言）
  _http.py                 # 测试辅助：HTTP 客户端 + 子进程 broker 管理
stress_compare.py          # 可独立运行的策略对比压测脚本
```

## 运行

```bash
# 启动服务（端口 0 表示让内核分配；落盘到 SQLite WAL）
python3 -m broker.server --db data/q.db --port 8080 \
    --policy fixed --lease-ttl 30 --global-window 64

# 跑全部测试（25 个，约 70s，含真实并发与进程重启）
python3 -m unittest discover -s tests -v

# 独立压测对比
python3 stress_compare.py --tasks 120 --workers 3
```

## HTTP 接口

| 方法 | 路径 |  body |
|---|---|---|
| POST | `/clients/register` | `{"client_id","role"}`（角色冲突返回 409） |
| POST | `/tasks/enqueue` | `{"role","payload","priority"∈{0,1,2},"task_id"?}` |
| POST | `/tasks/lease` | `{"client_id","max_tasks"}` → `{"tasks":[...]}` |
| POST | `/tasks/ack` | `{"client_id","task_ids":[...]}` |
| POST | `/tasks/return` | `{"client_id","task_ids":[...]}` 开始前退回 |
| POST | `/tasks/renew` | `{"client_id","task_ids":[...]}` 续租一个 ttl |
| GET  | `/stats` | 任务计数、按角色/优先级积压、每客户端 cap/在飞/超时 |
| GET  | `/health` | 存活探针 |

## 关键设计

### 1. 任务生命周期与角色隔离

```
pending ──lease──▶ leased ──ack──▶ done
                     ├─ return ─▶ pending（立即重新可领，不计 attempts）
                     ├─ renew  ─▶ leased（expires_at 重置）
                     └─ expire ─▶ pending（attempts 未满）/ dead（耗尽，默认 3 次）
```

- 角色集合：`transcode / thumbnail / notify / index`，lease 只取与客户端同 role
  的 pending 任务，不同角色积压互不可见。
- 同角色内派发顺序：`priority DESC, seq ASC`（优先级 2 > 1 > 0，同级 FIFO）。
- `attempts` 在**领取时**递增；return 不递增（客户端没真正执行）；
  expire 不递增（下次领取才递增），因此 max_attempts 统计的是真实派发次数。

### 2. 本地窗口保护（防囤积）

每次 lease 的实际发放量是三个预算的最小值：

```
budget = min(请求量 max_tasks,
             客户端 cap - 该客户端当前在飞租约,   # 本地窗口
             global_window - 全局当前在飞租约)    # 全局窗口
```

贪婪客户端把自己的 `cap` 占满后再请求只会得到空列表，无法占用其他客户端的名额。

### 3. 两种额度策略（`broker/policy.py`）

- **FixedBatchPolicy（fixed）**：所有客户端 cap 恒定（默认 4），每次最多领一批。
  简单可预测，但囤积者始终占着 4 个名额、每轮 ttl 都产生超时重派。
- **RateCreditPolicy（rate）**：按确认速率给额度，Little 定律
  `cap = clamp(ceil(ack_rate × lease_ttl × pipeline系数), min_cap=1, max_cap=16)`。
  - 没有任何确认的客户端 ack_rate=0，cap 收缩到 1，无法囤积；
  - 稳定确认的工作者 cap 随吞吐上涨（压测中涨到 8~16）；
  - 超时事件会丢弃其确认历史，cap 立即缩回；
  - ack 时间窗只在内存中，重启后从 min_cap 重新爬坡（cap 持久化值在下次
    lease/reaper tick 时被重算覆盖）。

### 4. 持久化与并发

- SQLite WAL + 显式事务，所有状态变更在引擎的 `RLock` 与 DB 事务双重保护下完成；
  并发 lease 用 `UPDATE ... WHERE status='pending'` 条件更新，杜绝双重派发。
- 过期时间戳用墙上时钟 `time.time`（不是 monotonic），以便**跨进程比较**；
  服务重启后启动即跑一次 reaper，回收上一进程遗留的过期租约。
- 后台 reaper 线程按 `lease_ttl/4` 周期扫描 `expires_at <= now` 的租约。

## 测试如何对应需求

| 需求 | 测试 |
|---|---|
| 一次领一批、开始前退回部分 | `test_batch_lease_*`、`test_partial_return_*`、HTTP 同名用例 |
| 按角色隔离积压 | `test_role_isolation`、`test_role_isolation_over_http` |
| 囤积者耗不光窗口 | `test_greedy_client_cannot_drain_window_*`、`test_global_window_*` |
| 真实并发请求 | `test_concurrent_leases_never_double_dispatch`（8 线程屏障并发、100 任务） |
| 队列落盘 | `test_persistence_across_restart`（子进程 kill 后用同一 db 重启） |
| 续租 | `test_renew_holds_lease_past_original_ttl`、`test_renew_prevents_timeout_redispatch` |
| 多等级同时积压 | `test_priority_order_within_role`、`test_three_priority_levels_drain_in_order` |
| 超时重派/死信 | `test_timeout_requeue_then_dead_letter`、`test_timeout_redispatch_and_dead_letter` |
| fixed vs rate 公平性 | `tests/test_policy_comparison.py` + `stress_compare.py` |

## 实测对比（120 任务，1 贪婪客户端 + 3 诚实工作者，ttl=0.6s）

```
指标                     fixed(固定批量)      rate(按确认速率)
唯一确认任务数                  120                 120   （均无重复派发/丢失）
死信数                          0                   0
工作者 ack 基尼系数            0.000               0.294（冷启动爬坡导致）
贪婪者 cap                       4                   1
贪婪者超时重派次数               4                   1
工作者最终 cap                  4/4/4            16/16/8（随确认速率扩张）
```

fixed 下三个同等工作者完全均分（基尼 0），但贪婪者每轮固定占用 4 个名额并
产生 4 次超时重派；rate 下贪婪者 cap 被压到 1、只产生 1 次超时，释放出的窗口
让活跃工作者额度自动扩张。
