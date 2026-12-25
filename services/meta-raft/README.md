# 成员 1：自研 Raft-KV 控制面 (`services/meta-raft`)

- **锁定技术栈**：Go 1.23 + `google.golang.org/grpc` + 自研 **CRC32 二进制增量追加 WAL** + Snapshot 持久化
- **实现契约**：`proto/meta.proto` 中的 `MetaService` 与 `RaftInternalService`（**零修改冻结 `.proto`**）
- **务必先读**：根目录 [AGENTS.md](../../AGENTS.md)

## 模块代码结构

```text
services/meta-raft/
├── Dockerfile                        # 多阶段构建（golang:1.23-alpine -> alpine:3.20 含 iproute2/tc）
├── cmd/
│   ├── meta-raft/main.go             # 节点入口（解析环境变量、启动 Raft + gRPC :5000 + HTTP :5100）
│   └── meta-ctl/main.go              # 运维/演示 CLI（status / put / get / topo）
├── scripts/
│   └── run_local_3nodes.ps1          # 免 Docker 本机一键拉起 3 节点 Raft 集群演示脚本
└── internal/
    ├── raft/
    │   ├── raft.go                   # 手写 Raft 核心：Pre-Vote / 选主 / 日志复制 / ReadIndex 线性一致读 / Snapshot
    │   ├── storage.go                # 二进制增量 Append-Only WAL（每帧 CRC32-IEEE 校验 + 崩溃尾帧自愈）
    │   ├── transport.go              # gRPC RaftInternalService 服务端与连接池（metadata 携带 Pre-Vote 标记）
    │   ├── raft_test.go              # CRC32 损坏尾帧自愈、过期日志拒票、乱序 AppendEntries 安全性单测
    │   └── chaos_test.go             # 脑裂网络分区、Pre-Vote 防抖、ReadIndex 防脏读、5 节点 15% 丢包压测
    ├── statemachine/
    │   └── sm.go                     # 确定性状态机：强一致 KV + 节点注册表 + 自动副本晋升 + 防双主
    └── server/
        ├── grpc_server.go            # MetaService 7 个 RPC（Follower 自动转发 + MetaGet ReadIndex 线性一致读）
        ├── lease_monitor.go          # Leader 侧租约扫描器（通过 Raft 共识确定性摘除宕机节点）
        ├── http_server.go            # HTTP :5100 /health 与 /status 监控端点
        └── cluster_test.go           # 真实 3 节点 gRPC 集成测试（选主/杀主恢复/租约晋升/快照）
```

## 快速运行与验证

```powershell
# 1. 运行全部 11 项测试（WAL CRC32 自愈 + 脑裂分区 + Pre-Vote + ReadIndex + 5 节点丢包 + 真实 3 节点 gRPC 集群）
go test -v ./services/meta-raft/...

# 2. 免 Docker 本机一键启动 3 节点 Raft 集群（端口 5001-5003, HTTP 5101-5103）
.\services\meta-raft\scripts\run_local_3nodes.ps1

# 3. 另开终端用 meta-ctl 互动演示
.\bin\meta-ctl.exe status
.\bin\meta-ctl.exe put cluster/demo hello-raft
.\bin\meta-ctl.exe get cluster/demo
```

## 答辩核心代码定位速查（老师提问直接切过去看）

| 高频答辩问题 | 代码位置 | 关键设计说明 |
| :--- | :--- | :--- |
| **Pre-Vote 防断网节点抖动 (§9.6)** | `internal/raft/raft.go` — `startPreVoteLocked` / `HandlePreVote` | 选主前先经 gRPC metadata `x-raft-prevote` 预探测，不涨 Term、不打断健康主（含 Leader Lease 保护）；零修改 `.proto` |
| **ReadIndex 线性一致读 (§8)** | `internal/raft/raft.go` — `ReadIndex` / `confirmLeadership` + `server/grpc_server.go` (`MetaGet`) | Leader 读前先记录 `commitIndex` 并发一轮多数派心跳确认未失主，再等 `lastApplied >= readIdx`；分区旧主直接拒绝脏读 |
| **防脑裂与过期日志拒票 (§5.4.1)** | `internal/raft/raft.go` — `startElectionLocked` / `HandleRequestVote` | 多数派（≥2 票）+ 每任期单票刷盘 + `300–600ms` 随机超时 + 比较 `LastLogTerm/Index` 拒绝落后候选者 |
| **日志冲突回退 & 只提交本任期 (§5.4.2)** | `internal/raft/raft.go` — `HandleAppendEntries` / `advanceCommitIndexLocked` | 冲突按 `ConflictTerm/Index` 快速回退，且仅当 `termAt(idx) == currentTerm` 时推进 `commitIndex` |
| **CRC32 二进制增量 WAL & 尾帧自愈** | `internal/raft/storage.go` — `AppendEntries` / `AppendTruncate` / `LoadState` | O(新增条目) 增量追加二进制帧 + 每帧 `CRC32-IEEE` + `fsync`；重启自动截断崩溃半写损坏尾帧，零丢已提交日志 |
| **日志压缩与快照传输 (§7)** | `internal/raft/raft.go` — `tryCompactLog` / `HandleInstallSnapshot` | 日志超阈值原子重写紧凑 WAL 与快照，落后节点通过 `InstallSnapshot` 追平 |
| **租约摘除与防双主晋升** | `internal/server/lease_monitor.go` + `internal/statemachine/sm.go` | Leader 检测心跳超时后经 Raft 提交 `CmdExpireNodes`，全集群确定性提拔最高 `last_seq` 副本为 `PRIMARY`；旧主复活强制降级为 `REPLICA` 并下发新主 `peer_addr` |
| **脑裂分区与不可靠网络实验证明** | `internal/raft/chaos_test.go` | `TestPreVotePreventsDisruptiveTermSpike`、`TestSplitBrainPartitionLinearizableReadAndDirtyLogRollback`、`TestFiveNodeUnreliableNetworkConcurrentWrites` |
