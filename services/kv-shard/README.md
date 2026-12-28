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

## 写入与复制规则

参见 [KV 分片主从复制修复说明](replication-fixes.md)，了解故障复现、模式选择、回归测试和 Docker 验证结果。

- 只有 PRIMARY 可接受客户端的 `Put` 和 `Delete`。REPLICA 会返回 `ok=false`，不会修改本地 WAL。只有 REPLICA 可应用对端的复制日志。
- 当前 proto3 契约中，未传 `replication_mode` 和显式传 `REPL_SYNC` 都是零值，两者均使用节点当前配置。单次请求可指定 `REPL_ASYNC`。节点处于异步模式时，需先通过 `SetConfig` 切回同步模式才能要求同步确认。
- 副本只接受连续的新增序号，遇到缺口会拒绝整批并返回已应用进度。主节点在本次 RPC 的剩余时间内分批补发。副本启动后还会每隔约 500 ms 检查一次，补齐遗漏的日志。已经追平时无需扫描 WAL。
- 旧版本若已跳过某些序号，增量同步无法发现 `last_seq` 之前的缺失记录。升级前应核对主从内容，发现差异时先备份，再从可信数据源重建副本。

## 模块代码结构

```text
services/kv-shard/
├── Dockerfile                      # 多阶段构建（golang:1.23-alpine -> alpine:3.20 含 iproute2/tc）
├── go.mod / go.sum                 # 独立 Go 模块（replace veckv => ../.. 复用 gen/go）
├── cmd/kv-shard/main.go            # 节点入口（配置加载、启动 gRPC :6000 + HTTP :6100、心跳与优雅退出）
├── scripts/test.ps1                # 一键本地自测脚本（go vet + go test + go build）
└── internal/
    ├── config/                     # 环境变量解析与校验（NODE_ID/SHARD_ID/ROLE/PEER_ADDR/META_ADDRS）
    ├── storage/                    # bbolt 存储引擎 + CRC32 二进制追加 WAL + 7 种元数据 AND 过滤
    ├── replication/                # SYNC 同步降级 / ASYNC 攒批异步推送 / SyncFromSeq 重启追平 / SetConfig
    ├── meta/                       # Meta-Raft 注册与租约心跳客户端（Leader 重定向、晋升/降级联动）
    └── server/                     # gRPC KVService 9 个 RPC + HTTP /health 端点 + 端到端单测
```

## 快速自测与构建验证

```powershell
# 1. 一键运行全部静态检查、单元测试与编译验证
.\services\kv-shard\scripts\test.ps1

# 2. 或在模块目录手动运行单测
cd services\kv-shard
go test -v ./...

# 3. 在仓库根目录构建精简 Docker 镜像
cd ..\..
docker build -f services/kv-shard/Dockerfile -t veckv-kv-shard:test .

# 4. 单容器健康检查冒烟测试
docker run -d --name veckv-kv-smoke -p 16100:6100 -e NODE_ID=kv-s1-p -e SHARD_ID=shard-1 -e ROLE=PRIMARY veckv-kv-shard:test
curl http://127.0.0.1:16100/health
docker rm -f veckv-kv-smoke
```

## 答辩核心代码定位速查

| 高频答辩问题 | 代码位置 | 关键设计说明 |
| :--- | :--- | :--- |
| **自研 WAL 格式与崩溃恢复** | `internal/storage/wal.go` — `OpenWAL` / `scanWAL` / `AppendBatch` | `[4B 长度][4B CRC32][KVWalEntry]` 顺序追加 + `fsync`；重启自动截断崩溃半写尾帧，并重放 `seq > bbolt.last_seq` 条目 |
| **持久化存储与幂等回放** | `internal/storage/storage.go` — `Put` / `Delete` / `ApplyWalEntries` | 先写 WAL 再更新 `bbolt`（`docs` / `meta` 双 Bucket）；`ApplyWalEntries` 按 `seq` 排序并跳过 `seq <= last_seq` 防止重复应用 |
| **元数据多条件 AND 过滤** | `internal/storage/filter.go` — `MatchConditions` | 解析 `metadata_json`，支持 `eq / ne / gt / gte / lt / lte / contains`（含数值比较与 JSON 数组元素匹配） |
| **SYNC vs ASYNC 复制与降级** | `internal/replication/replication.go` — `Replicate` / `asyncWorker` | `REPL_SYNC` 带 `1500ms` 超时同步等待副本确认，宕机时优雅降级置 `replicated=false`；`REPL_ASYNC` 队列攒批异步推送 |
| **宕机重启增量追平** | `internal/replication/replication.go` — `SyncFromPeer` / `StartCatchUpLoop` | 节点重启后向 `PEER_ADDR` 发起 `SyncFromSeq(local_last_seq)` 拉取增量 WAL 并幂等回放追平 |
| **Meta-Raft 心跳、晋升与防双主** | `internal/meta/client.go` + `internal/replication/replication.go` (`UpdateFromHeartbeat`) | 自动跟随 `leader_addr` 重定向；收到 `ROLE_PRIMARY` 自动晋升，旧主复活收到 `ROLE_REPLICA` 自动降级并触发追平 |
