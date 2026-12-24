# 成员 1：自研 Raft-KV 控制面 (`services/meta-raft`)

- **锁定技术栈**：Go 1.23 + `google.golang.org/grpc` + `bbolt`（或原生二进制 WAL + Snapshot 文件）
- **实现契约**：`proto/meta.proto` 中的 `MetaService` 与 `RaftInternalService`
- **务必先读**：根目录 [AGENTS.md](../../AGENTS.md)

## 核心交付要求

1. **手写 Raft 核心状态机**（禁止直接套用 `etcd` / `hashicorp/raft` 黑盒）：
   - 角色状态机：`FOLLOWER` / `CANDIDATE` / `LEADER`；
   - 随机选举超时（建议 `300ms–600ms`）、定时心跳（建议 `100ms`）；
   - `RequestVote`（带日志新旧比较）、`AppendEntries`（含冲突回退与 `commitIndex` 推进）、WAL 持久化（`currentTerm`, `votedFor`, `log[]`）与基础 `InstallSnapshot`。
2. **强一致元数据与集群拓扑管理**：
   - 通用 `MetaPut / MetaGet / MetaDelete`（写请求经 Raft 日志提交后应用到状态机；若打到 Follower 返回 `leader_addr` 供客户端重定向或内部转发）；
   - `RegisterNode` 与 `Heartbeat`：管理数据节点 Lease 租约（默认 TTL 5s），Leader 后台定时扫描超时节点并标记 `alive=false`，若某分片 `PRIMARY` 失联且存在存活 `REPLICA`，自动通过 `HeartbeatResponse.assigned_role` 将其提升为 `PRIMARY`；
   - `GetClusterTopology` 与 `GetRaftStatus`：返回最新分片映射表及本节点 `role / term / leader_id / commit_index / log_length`。
3. **HTTP 状态与健康检查（`:5100`）**：
   - `GET /health` 返回 `{"status":"ok","node_id":"...","role":"...","term":...}`。
4. **独立自测 & Dockerfile**：
   - 提供 Go 单元测试验证：3 节点选主 → 杀掉 Leader 1 秒内重新选出新主 → 写入重启后日志不丢；
   - `services/meta-raft/Dockerfile` 使用多阶段 Go 构建（从仓库根目录作为 build context，见 `docker-compose.yml`）。
