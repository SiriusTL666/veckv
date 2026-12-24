# 成员 1：自研 Raft-KV 控制面 (`services/meta-raft`)

- **锁定技术栈**：Go 1.23 + `google.golang.org/grpc` + 自研原子 WAL / Snapshot 持久化
- **实现契约**：`proto/meta.proto` 中的 `MetaService` 与 `RaftInternalService`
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
    │   ├── raft.go                   # 手写 Raft 核心：选主、心跳、日志复制、冲突快速回退、Snapshot
    │   ├── storage.go                # 原子 WAL + Snapshot 落盘（tmp -> fsync -> rename）
    │   ├── transport.go              # gRPC RaftInternalService 服务端与连接池客户端
    │   └── raft_test.go              # WAL 持久化、过期日志拒票、乱序 AppendEntries 安全性单测
    ├── statemachine/
    │   └── sm.go                     # 确定性状态机：强一致 KV + 节点注册表 + 自动副本晋升 + 防双主
    └── server/
        ├── grpc_server.go            # MetaService 7 个 RPC（支持 Follower 自动转发到 Leader）
        ├── lease_monitor.go          # Leader 侧租约扫描器（通过 Raft 共识确定性摘除宕机节点）
        ├── http_server.go            # HTTP :5100 /health 与 /status 监控端点
        └── cluster_test.go           # 真实 3 节点 gRPC 集成测试（选主/杀主恢复/租约晋升/快照）
```

## 快速运行与验证

```powershell
# 1. 运行全部单元测试与真实 3 节点 gRPC 容错集成测试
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
| **防脑裂与随机选主** | `internal/raft/raft.go` — `startElectionLocked` / `HandleRequestVote` | 多数派（3 节点至少 2 票）+ 每任期单票落盘 + `300–600ms` 随机超时防平票死循环 |
| **过期日志拒票 (§5.4.1)** | `internal/raft/raft.go` — `HandleRequestVote` (`upToDate` 判断) | 比较 `LastLogTerm` 与 `LastLogIndex`，旧 Leader 复活无法抢走新主权 |
| **日志冲突回退 & 只提交本任期** | `internal/raft/raft.go` — `HandleAppendEntries` / `advanceCommitIndexLocked` | 冲突按 `ConflictTerm/ConflictIndex` 快速回退，且仅当 `termAt(idx) == currentTerm` 时推进 `commitIndex` |
| **崩溃恢复与原子 WAL** | `internal/raft/storage.go` — `SaveState` / `atomicWriteFile` | 响应任何 RPC 前先写 `.tmp` → `f.Sync()` 刷盘 → 原子 `Rename`，重启完整恢复 Term/VotedFor/Log |
| **日志压缩与快照传输** | `internal/raft/raft.go` — `tryCompactLog` / `HandleInstallSnapshot` | 日志超阈值自动截断并落盘快照，落后节点通过 `InstallSnapshot` 追平 |
| **租约摘除与防双主晋升** | `internal/server/lease_monitor.go` + `internal/statemachine/sm.go` | Leader 检测心跳超时后经 Raft 提交 `CmdExpireNodes`，全集群确定性提拔最高 `last_seq` 副本为 `PRIMARY`；旧主复活强制降级为 `REPLICA` 并下发新主 `peer_addr` |
