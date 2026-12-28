# KV 分片主从复制修复说明

2026 年 12 月 28 日 · 成员 3 · `feat/kv-shard` · 基于 `110898c`

本次改动仅涉及 `services/kv-shard/`，沿用 [KV 接口](../../proto/kv.proto) 和 [Meta 接口](../../proto/meta.proto)，不需要更新生成代码或 Docker Compose 配置。

## 1. 副本跳过日志后无法追平

副本离线时，主节点写入 A（序号 1）。副本恢复后，先收到 B（序号 2）。旧实现直接应用 B 并把 `last_seq` 更新为 2。此后 `SyncFromSeq(2)` 只能返回序号大于 2 的日志，A 一直缺失。此时两个节点序号相同，文档内容却不同。

修复后，同一场景按以下顺序处理。

| 步骤 | 节点行为 | 副本进度 |
| --- | --- | --- |
| 1 | 副本收到 B，发现应当先收到序号 1，拒绝整批并返回 `ok=false, applied_seq=0` | 0 |
| 2 | 主节点从本地 WAL 读取序号大于 0 的日志，按顺序补发 A 和 B | 0 |
| 3 | 副本校验序号连续后写入 WAL 和存储，返回 `ok=true, applied_seq=2` | 2 |
| 4 | 主节点检查确认序号已覆盖 B，向同步写入方返回 `replicated=true` | 2 |

[存储层](internal/storage/storage.go) 的 `ApplyWalEntries` 先排序、跳过重复序号，再校验所有新增序号。存在缺口时，整批都不会追加到 WAL。[复制管理器](internal/replication/replication.go) 的 `sendBatch` 每批最多补发 64 条，沿用本次复制 RPC 的截止时间。同步写入已在本地提交但未获得足够确认时，返回 `ok=true, replicated=false`。

如果最后一批异步推送失败，此后没有新写入，副本仍可主动拉取。每轮检查结束后约 500 ms 再检查一次。已经追平时，主节点直接返回空结果，避免反复扫描 WAL。实际恢复时间还取决于积压量和网络状况。

**旧数据限制**　如果旧版本已经跳过 A 并保存了进度 2，升级后仍无法仅靠增量拉取找回 A。排查时应核对文档 ID 和内容。确认存在历史缺口后，先备份，再从可信数据源重建副本。

## 2. 切换 ASYNC 后，默认写入仍然等待同步确认

旧版 `Put` 和 `Delete` 直接使用请求中的 `replication_mode`。现有 proto3 枚举把 `REPL_SYNC` 定义为 0，服务端无法区分未传字段和显式传 0。现在两个接口统一由 `Manager.Write` 选择复制模式。

| 节点配置 | 未传模式 | 请求传 `REPL_SYNC` | 请求传 `REPL_ASYNC` |
| --- | --- | --- | --- |
| SYNC | 同步 | 同步 | 异步 |
| ASYNC | 异步 | 异步 | 异步 |

节点处于 ASYNC 时，需要先调用 `SetConfig` 将节点切回 SYNC，确认成功后再要求同步写入。该切换会影响节点上的其他默认写入。异步响应中的 `replicated=false` 表示返回时没有等待副本确认，可通过副本的 `Get` 核对最终内容。

## 3. 从节点可以直接写入并反向复制

旧版客户端直接请求 REPLICA 的 `Put` 时，从节点会生成本地序号，甚至把新日志推回主节点。现在 [gRPC 服务](internal/server/server.go) 和复制管理器按本地角色限制写入方向。

| 操作 | PRIMARY | REPLICA |
| --- | --- | --- |
| 客户端 `Put`、`Delete` | 允许本地提交 | 返回 `ok=false`，不推进序号 |
| 接收 `ReplicateEntries` | 拒绝应用 | 校验序号后应用 |
| 主动拉取并应用对端 WAL | 跳过 | 定期执行 |

本地提交期间，角色变更必须等待提交结束。提交完成后先释放锁，再调用对端 RPC，避免网络等待阻塞角色切换。副本拉取日志后、实际应用前还会检查角色，防止已晋升的节点继续应用旧请求。如果连接建立前发现对端地址已更新，也会放弃旧地址。

## 4. 旧主重启后延迟获取新角色

注册响应提供租约，只有心跳响应携带 `assigned_role` 和 `peer_addr`。旧主以环境变量中的 PRIMARY 启动时，原先要在注册后再等一个心跳周期（默认 1 秒）才知道自己已降级。

[Meta 客户端](internal/meta/client.go) 启动时立即调用 `HeartbeatOnce`。缺少租约时，该方法先注册，读取新租约后在同一次调用中发送心跳。若控制面拒绝现有租约，客户端清空租约，在下一次重试中完成注册和心跳。

这消除了注册成功后额外等待的一个周期。gRPC 服务仍可能在首次心跳成功前接受请求，因此不能保证固定的恢复时延，也不能仅靠此改动排除双主风险。

## 5. 验证记录与复测方法

| 回归用例 | 核对内容 |
| --- | --- |
| [存储测试](internal/storage/storage_test.go) · `TestStoreApplyWalEntriesIdempotentAndSync` | 同批收到序号 1、3 时整批拒绝，文档数和序号保持为 0，重复条目可幂等回放 |
| [服务测试](internal/server/server_test.go) · `TestGapRepairAndIdleCatchUp` | 跳号后主节点补发，空闲时副本主动拉取遗漏的尾部日志 |
| [服务测试](internal/server/server_test.go) · `TestRoleAndModeSwitch` | 从节点拒写、主节点拒绝反向复制、默认写入跟随模式切换、角色升降后的写入权限 |
| [Meta 测试](internal/meta/client_test.go) | 无租约时首次心跳晋升、旧主在首次定时触发前降级、租约被拒后重新注册并更新对端地址 |

首次心跳修改前，20 个测试连续三轮通过。Windows 竞态检测进程启动时报错 `0xc0000139`，改在 Linux 容器中运行 `CGO_ENABLED=1 go test -race -count=1 ./...` 通过。加入心跳修改后，Meta 测试连续十轮通过，全模块 22 个测试、静态检查和编译通过。

从仓库根目录运行以下 PowerShell 命令可复测模块并构建镜像。

```powershell
Push-Location services/kv-shard
try {
    go vet ./...
    go test -count=3 ./...
    go build ./...
} finally {
    Pop-Location
}
docker build -f services/kv-shard/Dockerfile -t veckv-kv-shard:review .
```

**Docker 双容器验证**　首次心跳修改前，两个节点的 `/health` 均返回正常，副本拒绝了直接写入。按下表执行后从副本读取三条文档，正文均为预期的 `ok`。

| 操作 | 主节点响应 | 最终从副本读到的记录 |
| --- | --- | --- |
| 正常同步写入 | `ok=true, replicated=true` | `sync`，序号 1 |
| 停止副本后写入 | `ok=true, replicated=false` | `down`，序号 2 |
| 重启副本，切到 ASYNC 后省略请求模式写入 | `ok=true, replicated=false` | `async`，序号 3 |

本次 Docker 测试使用独立的一主一从，未接入真实 Gateway、Meta-Raft 和 Chaos Agent。全集群联调时还需检查网关切换配置后的实际写入模式，以及旧主重新上线后的角色、路由与数据一致性。
