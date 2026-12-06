> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# marina_berth_index

游艇码头泊位吃水增量索引发布与撤泊回滚引擎（Python 3.11 纯标准库后端）。

## 项目结构

- `src/marina_berth_index/core/`：SQLite WAL 持久化存储、原子 JSON 写入、策略配置摘要与只读容器状态目录解析。
- `src/marina_berth_index/berth_delta_stream/`：泊位物理尺度与半开空档区间 `[start, end)` 接入、多信源优先级冲突裁决。
- `src/marina_berth_index/draft_inverted_seg/`：吃水/船长分桶、岸电等级与设施词项增量倒排段及世代指纹缓存。
- `src/marina_berth_index/shorepower_tombstone/`：疏浚封泊半开窗口重叠检测与岸电故障位图过滤。
- `src/marina_berth_index/harbor_atomic_switch/`：基于 SQLite WAL 乐观锁 CAS 的活跃世代切换与原子视图发布。
- `src/marina_berth_index/berth_query_planner/`：吃水贴合度、岸电覆盖率与 BM25 设施文本的 RRF/Z-Score 融合排序、稳定 LogSumExp 校准与 NDCG/MRR 评测。
- `src/marina_berth_index/dredge_recall_rollback/`：紧急疏浚封泊世代发布与原子撤泊回滚凭证生成。
- `src/marina_berth_index/marina_gen_journal/`：链式世代审计流水账本与四方一致核验。

## 快速运行

### 运行单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 运行 CLI 演示与退化测试

```bash
PYTHONPATH=src python3 -m marina_berth_index.cli demo
PYTHONPATH=src python3 -m marina_berth_index.cli degraded
```

### 启动 HTTP API 服务

```bash
docker compose up --build
curl -s http://127.0.0.1:18604/healthz
curl -s http://127.0.0.1:18604/routes
```

详见 [docs/SPEC.md](docs/SPEC.md)。
