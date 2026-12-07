# 系统设计文档 · 游艇码头泊位吃水增量索引发布与撤泊回滚（`marina_berth_index`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：面向游艇港务泊位空档与吃水限制的增量倒排索引发布、疏浚封泊半开区间墓碑位图、SQLite WAL 乐观锁原子切换、多路召回 RRF/Z-Score 融合与紧急撤单回滚凭证对账。
- 使用者与场景：港务调度与泊位搜索引擎工程师验证多源冲突消解、世代隔离与缓存失效、极端分值校准及疏浚回滚一致性。
- **业务对象与输出**：对象：游艇港务泊位空档吃水变更流与岸电船长倒排索引段；结果：原子可停靠泊位活跃世代视图与疏浚封泊撤单回滚凭证
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 泊位变更流接入与冲突消解 | 解析泊位物理尺度、岸电等级与半开空档，按源优先级总序消解并发冲突 | `POST /api/v1/marina/deltas/ingest` | `src/marina_berth_index/berth_delta_stream/contracts.py` `src/marina_berth_index/berth_delta_stream/delta_ingestor.py` `src/marina_berth_index/berth_delta_stream/service.py` | `tests/test_berth_delta_stream.py` |
| 吃水与岸电倒排索引段 | 构建并增量更新 LOA/船宽/吃水分桶、岸电与设施词项 BM25 倒排段，绑定世代与配置指纹缓存 | `POST /api/v1/marina/index/publish` | `src/marina_berth_index/draft_inverted_seg/contracts.py` `src/marina_berth_index/draft_inverted_seg/inverted_segment.py` `src/marina_berth_index/draft_inverted_seg/service.py` | `tests/test_draft_inverted_seg.py` |
| 疏浚封泊与岸电墓碑位图 | 编译半开疏浚封泊窗与岸电故障位掩码，识别重叠封泊冲突 | `POST /api/v1/marina/tombstones/compile` | `src/marina_berth_index/shorepower_tombstone/contracts.py` `src/marina_berth_index/shorepower_tombstone/tombstone_bitmap.py` `src/marina_berth_index/shorepower_tombstone/service.py` | `tests/test_shorepower_tombstone.py` |
| 港务原子世代路由 | 校验快照摘要并基于 SQLite WAL 乐观锁 CAS 原子切换活跃世代与视图文件 | `POST /api/v1/marina/index/publish` | `src/marina_berth_index/harbor_atomic_switch/contracts.py` `src/marina_berth_index/harbor_atomic_switch/generation_router.py` `src/marina_berth_index/harbor_atomic_switch/service.py` | `tests/test_harbor_atomic_switch.py` |
| 泊位多路检索与离线评测 | 执行吃水贴合度 + 岸电覆盖率 + 设施 BM25 的 RRF/Z-Score 融合、稳定概率校准与 NDCG/MRR 评测 | `POST /api/v1/marina/search` | `src/marina_berth_index/berth_query_planner/contracts.py` `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py` `src/marina_berth_index/berth_query_planner/service.py` | `tests/test_berth_query_planner.py` |
| 疏浚撤泊与回滚协调器 | 发布紧急疏浚封泊世代并支持乐观锁回滚至已验证历史世代、签发回滚凭证 | `POST /api/v1/marina/rollback` | `src/marina_berth_index/dredge_recall_rollback/contracts.py` `src/marina_berth_index/dredge_recall_rollback/rollback_coordinator.py` `src/marina_berth_index/dredge_recall_rollback/service.py` | `tests/test_dredge_recall_rollback.py` |
| 世代审计流水与四方对账 | 写入链式防篡改发布/回滚/评测凭据并执行指针、快照、泊位守恒与链式完整性四方核验 | `POST /api/v1/marina/reconcile` | `src/marina_berth_index/marina_gen_journal/contracts.py` `src/marina_berth_index/marina_gen_journal/receipt_ledger.py` `src/marina_berth_index/marina_gen_journal/service.py` | `tests/test_marina_gen_journal.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 规则优先级冲突仲裁 | 多信源同泊位变更同批到达且顺序乱序；直觉处理易导致：后读记录无条件覆盖先读记录，洗牌输入结果漂移 | 构造四元组总序键 `(source_priority, event_epoch, sequence_no, event_id)` 确定性裁决并输出冲突记录 | `src/marina_berth_index/berth_delta_stream/delta_ingestor.py:91` | `tests/test_berth_delta_stream.py::TestBerthDeltaStream::test_priority_conflict_order_invariant` |
| 半开时间与数值区间边界 | 泊位相邻空档窗口端点边界归属；直觉处理易导致：闭区间 `[start, end]` 重复计数边界秒或误判相邻窗口冲突 | 统一采用半开区间 `[start_epoch, end_epoch)` 合并与覆盖度计算 | `src/marina_berth_index/berth_delta_stream/delta_ingestor.py:37` | `tests/test_berth_delta_stream.py::TestBerthDeltaStream::test_half_open_availability_intervals` |
| 版本生效时间窗重叠控制 | 同泊位多条疏浚封泊通告时间重叠；直觉处理易导致：后一条覆盖前一条导致岸电故障掩码或停泊限制丢失 | 半开区间两两检测交集并标记 `OVERLAP_CONFLICT`，查询期按并集位掩码收紧 | `src/marina_berth_index/shorepower_tombstone/tombstone_bitmap.py:32` | `tests/test_shorepower_tombstone.py::TestShorepowerTombstone::test_dredge_window_overlap_tagging` |
| 并发更新乐观锁冲突拦截 | 并发发布或回滚携带陈旧锁版本；直觉处理易导致：无条件更新指针导致陈旧写入覆盖新近活跃世代 | SQLite WAL 事务内执行 `WHERE lock_key='active' AND lock_version=?` CAS 校验并拒绝陈旧提交 | `src/marina_berth_index/harbor_atomic_switch/generation_router.py:109` | `tests/test_harbor_atomic_switch.py::TestHarborAtomicSwitch::test_optimistic_lock_rejects_stale_commit` |
| 极端得分数值溢出稳定性 | 极值分值 `±500` 触发指数上溢与下溢；直觉处理易导致：直接调用 `math.exp(x)` 抛出 `OverflowError` 或产生 `NaN/Inf` | 平移最大值 `max(logits)` 计算稳定 `logsumexp` 与校准概率，与 80 位 Decimal 基线误差 `<1e-6` | `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py:31` | `tests/test_berth_query_planner.py::TestBerthQueryPlanner::test_stabilized_logsumexp_extreme_logits` |
| 空集与零正样本安全评测 | 无相关泊位查询或全泊位被疏浚封泊；直觉处理易导致：`dcg / idcg` 或 `hits / pos_total` 除零崩溃 | 显式返回 `EMPTY_RELEVANT_SET` / `ALL_BERTHS_TOMBSTONED` 状态码与安全零分并单独计数 | `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py:219` | `tests/test_berth_query_planner.py::TestBerthQueryPlanner::test_empty_relevant_berth_ndcg_mrr_safe` |
| 多路异构分数融合与位置纠偏 | 异构多路召回分值尺度差异百倍；直觉处理易导致：直接线性相加导致 BM25 放大 100 倍后碾压吃水与岸电物理匹配 | 采用 RRF 倒数秩融合叠加 Welford Z-Score 校准，保证单路正比例放缩不改变融合排序 | `src/marina_berth_index/berth_query_planner/bm25_berth_ranker.py:163` | `tests/test_berth_query_planner.py::TestBerthQueryPlanner::test_rrf_zscore_scale_invariant_fusion` |
| 版本与参数变更缓存自动失效 | 发布、回滚或超参变更后阅读器复用旧缓存；直觉处理易导致：仅按查询键缓存导致疏浚回滚或策略阈值改动后返回旧索引结果 | 缓存键绑定 `(generation_id, config_hash, segment_digest)`，任一要素变更自动失效重建 | `src/marina_berth_index/draft_inverted_seg/inverted_segment.py:110` | `tests/test_draft_inverted_seg.py::TestDraftInvertedSeg::test_generation_config_cache_invalidation` |
| 并发写世代号撞号 | 泊位发布与疏浚封泊并发各取 `MAX(id)+1`；直觉处理易导致：两个写者拿到同一世代号并互相覆盖快照 | 独立单调序列表在 `BEGIN IMMEDIATE` 写事务内预留世代号，注册表与快照表对 `generation_id` 主键冲突硬失败 `GENERATION_ID_COLLISION` | `src/marina_berth_index/core/harbor_wal.py` `src/marina_berth_index/harbor_atomic_switch/generation_router.py` | `tests/test_concurrent_unseal_idempotency.py::TestGenerationReservationAndCollision` |
| 撤泊解封范围语义改写 | 整代回退可快速恢复基线却抹掉同期他泊位吃水增量与岸电检修；直觉处理易导致：无条件整代回退覆盖并发更新 | 系统比对基线/召回/活跃三代快照裁定 `FULL_GENERATION_ROLLBACK` 与 `LOCAL_INCREMENTAL_UNSEAL`，局部解封只抬升召回封泊并保留并发增量 | `src/marina_berth_index/dredge_recall_rollback/unseal_scope.py` `src/marina_berth_index/dredge_recall_rollback/rollback_coordinator.py` | `tests/test_concurrent_unseal_idempotency.py::TestUnsealScopeAdjudication` |
| 作废世代被再次选为回滚目标 | 已 `ROLLED_BACK` 的世代仍可被回滚选中；直觉处理易导致：复活已撤销的封泊世代破坏状态机 | CAS 之前校验目标世代状态，作废世代直接拒绝 `ROLLBACK_TARGET_VOIDED`，局部解封成功后亦把召回世代标记作废 | `src/marina_berth_index/harbor_atomic_switch/generation_router.py` `src/marina_berth_index/dredge_recall_rollback/rollback_coordinator.py` | `tests/test_concurrent_unseal_idempotency.py::TestVoidedGenerationGuard` |
| 超时重试重复生效 | 客户端超时后重发同一发布/撤泊单；直觉处理易导致：同一单据生成两个世代或两次回滚 | 幂等表以 `order_id` 记录首发响应，重试回放原响应 `IDEMPOTENT_REPLAY`，同号不同体拒绝 `IDEMPOTENCY_KEY_REUSED` | `src/marina_berth_index/core/idempotency.py` `src/marina_berth_index/pipeline.py` | `tests/test_concurrent_unseal_idempotency.py::TestIdempotencyGuard` `tests/test_concurrent_unseal_idempotency.py::TestEngineLevelIdempotency` |

## 4. 核心不变式与一致性约束

- 泊位数量守恒：`total_indexed_berths - tombstoned_berths_count == open_berths_count`。
- 世代切换原子性：SQLite WAL 乐观锁版本号 `lock_version` 在每次成功发布或回滚后严格递增 `+1`，且 `active_generation_view.json` 与库内指针一致。
- 世代号全局唯一且单调：并发发布与疏浚封泊共用同一预留序列，任一 `generation_id` 在世代注册表、段快照表、墓碑快照表中至多写入一次，撞号即 `GENERATION_ID_COLLISION` 硬失败。
- 作废世代不可复活：进入 `ROLLED_BACK` 状态的世代不能再作为任何回滚的目标，重选即 `ROLLBACK_TARGET_VOIDED`。
- 单据恰好生效一次：同一 `order_id` 的发布/疏浚撤泊/回滚重试只产生一次状态迁移，重试回放首发回执；回执明确携带世代号（`to_generation_id`、`lock_version`）与解封结果（`unseal_scope`、`lifted_notice_ids`、保留的并发增量）。
- 审计链完整性：每条日志记录携带前驱摘要 `prev_digest` 与自身 `digest`，篡改任意历史记录即触发校验失败。

## 5. 运行边界与非目标范围

- 当前版本基于单机 SQLite WAL 与本地内存倒排段实现，未涵盖跨数据中心多节点共识复制与 AIS 实时雷达航迹接入。
