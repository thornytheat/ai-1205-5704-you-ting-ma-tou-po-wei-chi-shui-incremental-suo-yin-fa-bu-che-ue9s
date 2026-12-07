# 系统规格契约 · marina_berth_index

## 1. 模块依赖有向无环图（DAG）

所有领域子包位于 `src/marina_berth_index/` 下，仅允许经 `__init__.py`、`contracts.py` 或 `service.py` 公开门面衔接：

- `berth_delta_stream` (M1) -> `core`
- `draft_inverted_seg` (M2) -> `berth_delta_stream.contracts`, `core`
- `shorepower_tombstone` (M3) -> `core`
- `harbor_atomic_switch` (M4) -> `core`
- `berth_query_planner` (M5) -> `draft_inverted_seg`, `shorepower_tombstone`, `harbor_atomic_switch`, `core`
- `dredge_recall_rollback` (M6) -> `draft_inverted_seg`, `shorepower_tombstone`, `harbor_atomic_switch`, `core`
- `marina_gen_journal` (M7) -> `harbor_atomic_switch.contracts`, `dredge_recall_rollback.contracts`, `berth_query_planner.contracts`, `core`

## 2. 数据契约与物理量纲

- **尺度单位**：`loa_max_m`（总长，米）、`beam_max_m`（型宽，米）、`draft_limit_m`（水深吃水限制，米）。检索准入条件：
  - `berth.draft_limit_m >= vessel_draft_m + keel_clearance_margin_m`
  - `berth.loa_max_m >= vessel_loa_m + loa_clearance_margin_m`
  - `berth.beam_max_m >= vessel_beam_m + beam_clearance_margin_m`
- **岸电等级枚举**：`("30A", "50A", "3-phase")`，对应故障位掩码 `0b001`、`0b010`、`0b100`。
- **时间窗口约定**：所有空档期与疏浚封泊期均采用半开整数 Unix 秒区间 `[start_epoch, end_epoch)`。相交判定：`a.start < b.end and b.start < a.end`；相邻拼接判定：`a.end == b.start`。

## 3. 核心排序与数值稳定公式

1. **设施文本 BM25**：
   $$\text{IDF}(t) = \ln\left(1 + \frac{N - \text{df}(t) + 0.5}{\text{df}(t) + 0.5}\right), \quad \text{BM25}(d, q) = \sum_{t \in q} \text{IDF}(t) \cdot \frac{\text{tf}(t, d) \cdot (k_1 + 1)}{\text{tf}(t, d) + k_1 (1 - b + b \cdot \frac{|d|}{\text{avgdl}})}$$
2. **多路 RRF + Z-Score 融合**：
   $$\text{RRF}(b) = \sum_{s \in \{\text{draft}, \text{shorepower}, \text{bm25}\}} w_s \cdot \frac{1}{k_{\text{rrf}} + \text{rank}_s(b)}$$
3. **稳定 LogSumExp 概率校准**：
   $$\text{LSE}(x) = \max_i x_i + \ln \sum_i \exp(x_i - \max_i x_i)$$
   相对 80 位 `Decimal` 参考实现的误差上界：`atol < 1e-6`。

## 4. 状态迁移与乐观锁协议

- 世代状态：`STAGED -> ACTIVE -> SUPERSEDED / ROLLED_BACK`。
- SQLite WAL 表 `harbor_active_pointer` 维护唯一行 `lock_key='active'` 与单调 `lock_version`。每次发布或回滚执行条件更新 `WHERE lock_key='active' AND lock_version=?`，命中 0 行时返回 `STALE_GENERATION_CONFLICT`（HTTP 409）。
- 世代号由独立单调序列表 `harbor_generation_sequence` 在 `BEGIN IMMEDIATE` 写事务内预留，泊位发布与疏浚封泊共用同一序列，二者绝不可能撞用同一世代号；世代注册表与段/墓碑快照表对 `generation_id` 改为主键冲突即报 `GENERATION_ID_COLLISION`（HTTP 409），不再静默覆盖。
- 已被标记 `ROLLED_BACK` 的世代永久作废，任何把它选为回滚目标的请求在 CAS 之前即被拒绝，原因码 `ROLLBACK_TARGET_VOIDED`（HTTP 409）。
- 撤泊解封范围由系统裁定（`SYSTEM_ADJUDICATED`）：活跃指针仍停留在召回世代且无并发增量时执行 `FULL_GENERATION_ROLLBACK` 整代回退至基线；一旦检测到并发泊位吃水增量、并发封泊/岸电检修通告或活跃指针已越过召回世代，则改写为 `LOCAL_INCREMENTAL_UNSEAL`，在新世代内仅抬升召回封泊并保留全部并发更新，同时把被解封的召回世代标记为 `ROLLED_BACK`。
- 幂等表 `harbor_idempotent_orders` 以 `order_id` 为主键记录首发响应。同一发布/疏浚撤泊单的超时重试命中既有单据时直接回放原响应并附 `IDEMPOTENT_REPLAY`，状态迁移只生效一次；同一 `order_id` 携带不同请求体时返回 `IDEMPOTENCY_KEY_REUSED`（HTTP 409）。

## 5. 原因码与退化处理表

| 原因码 | 触发场景 | 行为约定 |
|---|---|---|
| `PRIORITY_CONFLICT_RESOLVED` | 多条增量更新命中同一泊位 | 按源优先级总序保留最高优先记录并登记被取代事件 |
| `OVERLAP_CONFLICT` | 同泊位疏浚封泊窗口半开相交 | 保留全部有效窗口并合并停电掩码，同时写入冲突清单 |
| `STALE_GENERATION_CONFLICT` | 携带过期 `lock_version` 发布或回滚 | 事务回滚，拒绝覆盖当前活跃世代 |
| `GENERATION_ID_COLLISION` | 并发写试图注册或落盘同一 `generation_id` | 主键冲突硬失败，禁止互相篡写世代快照 |
| `ROLLBACK_TARGET_VOIDED` | 回滚目标世代已是 `ROLLED_BACK` 作废态 | 在 CAS 之前拒绝，作废世代不可再选为回滚目标 |
| `IDEMPOTENT_REPLAY` | 同一 `order_id` 单据超时重试 | 回放首发响应，不重复执行状态迁移，回执标注世代号与解封结果 |
| `IDEMPOTENCY_KEY_REUSED` | 同一 `order_id` 绑定了不同请求体 | 返回 HTTP 409，拒绝把单据应用到错误操作 |
| `EMPTY_RELEVANT_SET` | 离线评测查询未标注相关泊位 | 指标置 `0.0` 并计入 `empty_relevant_count`，不抛出除零异常 |
| `ALL_BERTHS_TOMBSTONED` | 候选泊位在查询时段全部封泊 | 返回空命中列表并附带被封泊泊位 ID |
| `CACHE_INVALIDATED_GEN_SWITCH` | 活跃世代号或 `config_hash` 发生变化 | 丢弃旧倒排读取器缓存并重新加载新世代快照 |
