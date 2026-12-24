# 成员 3：KV 分片存储与主从复制引擎 (`services/kv-shard`)

- **锁定技术栈**：Go 1.23 + `google.golang.org/grpc` + `bbolt` + 自研 WAL 日志
- **实现契约**：`proto/kv.proto` 中的 `KVService`；消费 `proto/meta.proto` 上报注册与心跳
- **务必先读**：根目录 [AGENTS.md](../../AGENTS.md)

## 核心交付要求

1. **持久化 KV 存储与元数据过滤**：
   - 持久化存储 `doc_id -> Document{text, metadata_json, updated_at_ms, seq}` 到 `DATA_DIR`（`bbolt` 存储引擎 + 顺序追加 WAL 日志文件）；
   - 实现 `Put / Get / Delete / BatchGet` 与 `FilterByMetadata`（解析 `metadata_json`，支持 `eq / ne / gt / gte / lt / lte / contains` 多条件 AND 过滤）。
2. **可动态切换的主从复制（第 7 章核心实验）**：
   - `REPL_SYNC` 模式：Primary 写本地 WAL 与存储后，**同步等待** `peer.ReplicateEntries` 返回成功再响应客户端（若对端已宕机超时，记录降级并在响应中置 `replicated=false`，不阻塞崩溃）；
   - `REPL_ASYNC` 模式：Primary 写本地后**立即返回**，后台异步协程批量推送至 Replica；
   - 支持通过 `SetConfig` 运行时热切换 `SYNC/ASYNC` 及角色晋升（`REPLICA -> PRIMARY`）。
3. **心跳租约与宕机重启自愈**：
   - 启动时向 `META_ADDRS` 注册并定时发 `Heartbeat`（携带 `last_seq` 与 `doc_count`）；若收到控制面下发 `assigned_role=PRIMARY` 自动完成晋升；
   - 节点重启启动完成后，主动向 `PEER_ADDR` 发起 `SyncFromSeq(last_seq)` 拉取宕机期间缺失的 WAL 条目并按序回放，实现数据 100% 追平。
4. **HTTP 健康检查（`:6100`）与独立自测**：
   - `GET /health` 返回节点存活与角色状态；
   - 附带单测验证：同步/异步复制、属性过滤、以及模拟 Replica 停机后重启通过 `SyncFromSeq` 完整补齐数据。
