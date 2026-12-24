# 成员 2：分布式网关与协调器 (`services/gateway`)

- **锁定技术栈**：Go 1.23 + `gin` + `google.golang.org/grpc`
- **消费契约**：`proto/meta.proto`、`proto/kv.proto`、`proto/vector.proto`
- **对外提供**：根目录 [AGENTS.md](../../AGENTS.md) 第 3 节定义的全部 `/api/v1/*` HTTP REST API
- **务必先读**：根目录 [AGENTS.md](../../AGENTS.md)

## 核心交付要求

1. **控制面拓扑发现与 Leader 自动重连**：
   - 后台每 `1s` 轮询 `META_ADDRS` 获取最新 `ClusterTopology` 与全部 3 个 Raft 节点的 `GetRaftStatus`；任一 `meta` 节点宕机自动切换健康节点。
2. **手写分布式路由与 ID 生成**：
   - 手写 **Snowflake 雪花算法**（对应第 17 节）：当写入请求未传 `doc_id` 时自动生成全局唯一 ID；
   - 手写 **带虚拟节点（默认 64）的一致性哈希环**：将 `doc_id` 稳定映射到 `shard-1` / `shard-2`（并支持动态扩展到 4 分片压测）。
3. **四大核心链路与容错切流**：
   - **联合写入（`POST /api/v1/docs` & `/batch`）**：调 `embedder.Embed` → 并发写对应分片的 `KV Primary` 和 `Vector Primary` → **轻量 2PC 补偿**（若一方失败则调用另一方 `Delete` 回滚，保证 KV 与向量不静默分裂）；
   - **精确查/删（`GET/DELETE /api/v1/docs/:doc_id`）**：按一致性哈希直达目标分片；`EVENTUAL` 读支持主从负载均衡，`Primary` 失败自动切 `Replica`；
   - **混合语义检索（`POST /api/v1/search`）**：调 `embedder.Embed` → 若带 `filter` 先并发向所有 `KV-Shard` 调 `FilterByMetadata` 汇总候选 `doc_id` → **goroutine 并发 Scatter** 到所有分片健康向量节点调 `SearchTopK`（失败自动 failover 到同分片另一副本并标记 `failover: true`）→ **Gather 归并全局 Top-K** → 批量从 `KV-Shard` `BatchGet` 补全正文与元数据，返回每分片 `shard_traces` 耗时。
4. **监控指标聚合与运行时热切换**：
   - 内存中用滑动窗口（60s）统计实时 QPS、平均延迟、P99 延迟与错误率，在 `GET /api/v1/cluster/status` 中聚合返回给前端大屏；
   - `POST /api/v1/cluster/config` 广播调用各分片 `SetConfig`，支持不停机切换 `SYNC/ASYNC` 与 `HNSW/FLAT`。
5. **独立自测 & Dockerfile**：
   - 提供一致性哈希分布测试、Snowflake 唯一性测试与基于 Mock gRPC Server 的端到端 API 单测。
