# 架构与核心设计 · marina_berth_index

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：面向游艇港务泊位空档与吃水限制的增量倒排索引发布、疏浚封泊半开区间墓碑位图、SQLite WAL 乐观锁原子切换、多路召回 RRF/Z-Score 融合与紧急撤单回滚凭证对账。
- **业务场景**：港务调度与泊位搜索引擎工程师验证多源冲突消解、世代隔离与缓存失效、极端分值校准及疏浚回滚一致性。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| `泊位变更流接入与冲突消解` | 解析泊位物理尺度、岸电等级与半开空档，按源优先级总序消解并发冲突 | `src/marina_berth_index/berth_delta_stream/contracts.py` `src/marina_berth_index/berth_delta_stream/delta_ingestor.py` `src/marina_berth_index/berth_delta_stream/service.py` | `tests/test_berth_delta_stream.py` |
| `吃水与岸电倒排索引段` | 构建并增量更新 LOA/船宽/吃水分桶、岸电与设施词项 BM25 倒排段，绑定世代与配置指纹缓存 | `src/marina_berth_index/draft_inverted_seg/contracts.py` `src/marina_berth_index/draft_inverted_seg/inverted_segment.py` `src/marina_berth_index/draft_inverted_seg/service.py` | `tests/test_draft_inverted_seg.py` |
| `疏浚封泊与岸电墓碑位图` | 编译半开疏浚封泊窗与岸电故障位掩码，识别重叠封泊冲突 | `src/marina_berth_index/shorepower_tombstone/contracts.py` `src/marina_berth_index/shorepower_tombstone/tombstone_bitmap.py` `src/marina_berth_index/shorepower_tombstone/service.py` | `tests/test_shorepower_tombstone.py` |
| `港务原子世代路由` | 校验快照摘要并基于 SQLite WAL 乐观锁 CAS 原子切换活跃世代与视图文件 | `src/marina_berth_index/harbor_atomic_switch/contracts.py` `src/marina_berth_index/harbor_atomic_switch/generation_router.py` `src/marina_berth_index/harbor_atomic_switch/service.py` | `tests/test_harbor_atomic_switch.py` |
| `泊位多路检索与离线评测` | 执行吃水贴合度 + 岸电覆盖率 + 设施 BM25 的 RRF/Z-Score 融合、稳定概率校准与 NDCG/MRR 评测 | `src/marina_berth_index/berth_query_planner/contracts.py` `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py` `src/marina_berth_index/berth_query_planner/service.py` | `tests/test_berth_query_planner.py` |
| `疏浚撤泊与回滚协调器` | 发布紧急疏浚封泊世代并支持乐观锁回滚至已验证历史世代、签发回滚凭证 | `src/marina_berth_index/dredge_recall_rollback/contracts.py` `src/marina_berth_index/dredge_recall_rollback/rollback_coordinator.py` `src/marina_berth_index/dredge_recall_rollback/service.py` | `tests/test_dredge_recall_rollback.py` |
| `世代审计流水与四方对账` | 写入链式防篡改发布/回滚/评测凭据并执行指针、快照、泊位守恒与链式完整性四方核验 | `src/marina_berth_index/marina_gen_journal/contracts.py` `src/marina_berth_index/marina_gen_journal/receipt_ledger.py` `src/marina_berth_index/marina_gen_journal/service.py` | `tests/test_marina_gen_journal.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 多信源同泊位变更同批到达且顺序乱序：构造四元组总序键 `(source_priority, event_epoch, sequence_no, event_id)` 确定性裁决并输出冲突记录 | `src/marina_berth_index/berth_delta_stream/delta_ingestor.py:91` | `tests/test_berth_delta_stream.py::TestBerthDeltaStream::test_priority_conflict_order_invariant` |
| INV-02 | 泊位相邻空档窗口端点边界归属：统一采用半开区间 `[start_epoch, end_epoch)` 合并与覆盖度计算 | `src/marina_berth_index/berth_delta_stream/delta_ingestor.py:37` | `tests/test_berth_delta_stream.py::TestBerthDeltaStream::test_half_open_availability_intervals` |
| INV-03 | 同泊位多条疏浚封泊通告时间重叠：半开区间两两检测交集并标记 `OVERLAP_CONFLICT`，查询期按并集位掩码收紧 | `src/marina_berth_index/shorepower_tombstone/tombstone_bitmap.py:32` | `tests/test_shorepower_tombstone.py::TestShorepowerTombstone::test_dredge_window_overlap_tagging` |
| INV-04 | 并发发布或回滚携带陈旧锁版本：SQLite WAL 事务内执行 `WHERE lock_key='active' AND lock_version=?` CAS 校验并拒绝陈旧提交 | `src/marina_berth_index/harbor_atomic_switch/generation_router.py:109` | `tests/test_harbor_atomic_switch.py::TestHarborAtomicSwitch::test_optimistic_lock_rejects_stale_commit` |
| INV-05 | 极值分值 `±500` 触发指数上溢与下溢：平移最大值 `max(logits)` 计算稳定 `logsumexp` 与校准概率，与 80 位 Decimal 基线误差 `<1e-6` | `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py:31` | `tests/test_berth_query_planner.py::TestBerthQueryPlanner::test_stabilized_logsumexp_extreme_logits` |
| INV-06 | 无相关泊位查询或全泊位被疏浚封泊：显式返回 `EMPTY_RELEVANT_SET` / `ALL_BERTHS_TOMBSTONED` 状态码与安全零分并单独计数 | `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py:219` | `tests/test_berth_query_planner.py::TestBerthQueryPlanner::test_empty_relevant_berth_ndcg_mrr_safe` |
| INV-07 | 异构多路召回分值尺度差异百倍：采用 RRF 倒数秩融合叠加 Welford Z-Score 校准，保证单路正比例放缩不改变融合排序 | `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py:163` | `tests/test_berth_query_planner.py::TestBerthQueryPlanner::test_rrf_zscore_scale_invariant_fusion` |
| INV-08 | 发布、回滚或超参变更后阅读器复用旧缓存：缓存键绑定 `(generation_id, config_hash, segment_digest)`，任一要素变更自动失效重建 | `src/marina_berth_index/draft_inverted_seg/inverted_segment.py:110` | `tests/test_draft_inverted_seg.py::TestDraftInvertedSeg::test_generation_config_cache_invalidation` |
| INV-09 | 泊位发布与疏浚封泊并发撞世代号：单调序列表在 WAL 写事务内预留世代号，注册表/快照表主键冲突硬失败 `GENERATION_ID_COLLISION` | `src/marina_berth_index/core/harbor_wal.py` `src/marina_berth_index/harbor_atomic_switch/generation_router.py` | `tests/test_concurrent_unseal_idempotency.py::TestGenerationReservationAndCollision` |
| INV-10 | 撤泊解封范围：系统比对三代快照裁定整代回退 `FULL_GENERATION_ROLLBACK` 或局部解封 `LOCAL_INCREMENTAL_UNSEAL`，后者仅抬升召回封泊并保留并发吃水增量与岸电检修 | `src/marina_berth_index/dredge_recall_rollback/unseal_scope.py` | `tests/test_concurrent_unseal_idempotency.py::TestUnsealScopeAdjudication` |
| INV-11 | 已回滚作废世代不可再选为回滚目标：CAS 前校验状态，命中 `ROLLED_BACK` 即 `ROLLBACK_TARGET_VOIDED` | `src/marina_berth_index/harbor_atomic_switch/generation_router.py` | `tests/test_concurrent_unseal_idempotency.py::TestVoidedGenerationGuard` |
| INV-12 | 同一发布/撤泊单超时重试只生效一次：幂等表按 `order_id` 回放首发响应 `IDEMPOTENT_REPLAY`，同号不同体拒绝 `IDEMPOTENCY_KEY_REUSED` | `src/marina_berth_index/core/idempotency.py` | `tests/test_concurrent_unseal_idempotency.py::TestEngineLevelIdempotency` |
