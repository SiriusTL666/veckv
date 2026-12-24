# 成员 6（其二）：契约维护 + 自动化 Chaos 测试 + 压测出图 (`bench-chaos`)

- **锁定技术栈**：Python 3.11 + `httpx` + `asyncio` + `matplotlib` / `seaborn` + `numpy`
- **同时负责**：维护根目录 `proto/*.proto`、`scripts/gen_proto.*`、`docker-compose.yml` 与 `AGENTS.md`

## 核心交付要求

1. **演示数据集准备与一键导入 (`seed_dataset.py`)**：
   - 准备 500–2000 条真实中文/英文学术或课程文档 JSON（含 `text` 与 `metadata: {author, year, category, chapter}`），支持一键批量写入 Gateway 供答辩演示与压测使用。
2. **自动化 Chaos 容错验收脚本 (`run_chaos_suite.py`)**：
   - 自动执行 4 大容错场景并输出 JSON/Markdown 验收报告：
     1. 连续 5 次杀 Raft Leader → 测量每次新主选举耗时（RTO）与元数据零丢失校验；
     2. 杀 `kv-s1-p` 与 `vec-s1-p` → 校验检索请求持续成功率与 Failover 切流；
     3. 故障期间持续写入新文档 → 重启被杀节点 → 等待追平后逐条比对主从 `last_seq` 与数据 100% 一致性；
     4. 注入 100ms 网络延迟 → 对比 `SYNC` 与 `ASYNC` 写入延迟变化。
3. **多维度性能压测与自动出图 (`run_benchmarks.py`)**：
   - 自动在 `bench-chaos/results/` 下生成 4 张 **300 DPI 中文论文级高清 PNG 图表**（直接插进小组报告与答辩 PPT）：
     1. `01_scalability_shards.png`：1 分片 vs 2 分片 vs 4 分片 QPS 与 P99 延迟对比；
     2. `02_consistency_sync_vs_async.png`：SYNC 强一致 vs ASYNC 最终一致写吞吐与延迟对比；
     3. `03_index_hnsw_vs_flat.png`：HNSW vs Flat 的 Recall@10 与查询延迟对比；
     4. `04_failover_rto.png`：Raft 选主与分片故障切换耗时（RTO）统计及故障期间成功率曲线。
