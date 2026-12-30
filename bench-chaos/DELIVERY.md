# 成员 6 交付说明：契约维护 + Chaos 控台 + 压测出图

范围：`infra/chaos-agent/`、`bench-chaos/`、`proto/`、`scripts/`、`docker-compose.yml`（AGENTS.md 第 1 节划给成员 6 的全部目录）。
没有修改任何其他成员的目录；冻结的 `proto/*.proto`、根 `docker-compose.yml` 的服务名/端口/环境变量**一字未改**；没有改动 `AGENTS.md`。
全部联调在 L20 服务器（64 核 / 126 GB，Docker 28.1.1）上用 `main`（6ccd5ad）构建的 15 个容器完成。

## 1. 交付内容

| 模块 | 内容 |
| :--- | :--- |
| 契约维护 | 生成并提交 `gen/python/`（grpcio-tools 1.71.0，与成员 4 锁定版本一致，此前仓库缺失）；用 protoc 29.3 + protoc-gen-go 1.36.5 + protoc-gen-go-grpc 1.5.1 重新生成 Go 桩并确认与仓库中的 `gen/go` **逐字节一致**；`scripts/gen_proto.{sh,ps1}` 支持只生成 Go 或 Python 并检查工具；新增 `scripts/check_contracts.py`（compose 冻结端口表、gen/python 同步、gen/go 覆盖全部 message/rpc） |
| `infra/chaos-agent` | FastAPI + Docker SDK：`/health`、`containers`、`kill`（含 `raft-leader` 双重确认）、`restart`（含 `all`，等待健康）、`delay`（tc netem；镜像没有 tc 时自动用辅助容器加入目标网络命名空间），以及扩展的 `leader`、`events` 与 `kv-primary:shard-1` 类别名；只能操作本 compose 项目内 `veckv-*` 容器 |
| `bench-chaos` | 1852 篇真实中英文文档数据集 + 一键导入；4 场景自动化容错验收（JSON/Markdown 报告）；4 张 300 DPI 中文图表与数据表；压测专用 4 分片 compose 扩展；运行镜像 |

## 2. 自测记录

| 检查 | 命令 | 结果 |
| :--- | :--- | :--- |
| chaos-agent 单元测试 | `infra/chaos-agent/scripts/test.sh --docker` | 26 passed（Docker/HTTP 对端全部为内存假对象） |
| chaos-agent 真实 Docker 冒烟 | `infra/chaos-agent/scripts/smoke_docker.sh` | 全部通过：exec 与辅助容器两种 netem 注入后 RTT 0.003 s → 0.402 s，清除后恢复；kill/restart/all/保护规则 |
| bench-chaos 单元测试 | `./run_in_docker.sh python -m pytest` | 12 passed（数据集契约、哈希环与真实 Gateway 80 条路由逐一一致、统计、HTTP 传输、报告、compose 扩展文件） |
| 契约检查 | `python scripts/check_contracts.py` | 3 项全部 OK |
| 镜像构建 | `docker compose build` | 16 个镜像全部构建成功（含 chaos-agent） |
| 一键导入 | `python seed_dataset.py` | 1852 篇全部写入（约 107 篇/s），两分片 905/947，抽样 20 篇 × STRONG/EVENTUAL 读 0 处不一致 |

## 3. 关键结果（定稿图表与报告在 `bench-chaos/report/`）

**容错验收（`report/chaos_report.md`，全新集群上的正式一轮：4/4 通过）**

| 场景 | 结果 |
| :--- | :--- |
| 1 连续 5 次杀 Raft Leader | 5/5 选出新主，选主 RTO 平均 638 ms、最大 808 ms（均 < 1 s）；5 个 Meta-KV 标记键经线性一致读全部找回；路由表不变；旧主 0.3–0.5 s 内以 Follower 回归 |
| 2 同时杀 shard-1 KV 主与向量主 | 故障后 6207 次检索成功率 100%，其中 1980 次由副本服务（`failover: true`），与故障前 Top-10 一致率 0.9926；租约 4.7–5.8 s 到期后副本晋升 |
| 3 故障期间写入 → 重启 → 追平比对 | 两层 last_seq 相同、WAL 逐条一致，233 条已确认写入零缺失 |
| 4 副本 +100 ms 延迟 | SYNC 平均写延迟 +111.8 ms，ASYNC +0.5 ms |

**四张图（`report/benchmark_report.md` 为全部数据表）**

| 图 | 结论 |
| :--- | :--- |
| 01 水平扩展性 | 经 Gateway 的端到端检索约 425–465 QPS（P99 91–104 ms）、写入约 103–111 篇/s，与分片数基本无关——单独压测单实例 Embedder 正好是短查询 421–439 次/s、整篇文档 100–106 篇/s，它是端到端瓶颈。绕过 Embedder 的数据面写入 256 → 523 → 1157 篇/s（1/2/4 分片，P99 171 → 135 → 74 ms），分片存储层近线性扩展；数据面检索需扇出全部分片，约 395–413 QPS 基本持平 |
| 02 SYNC vs ASYNC | 副本延迟 0 → 200 ms：SYNC 写吞吐 63 → 19 写/s、P50 123 → 413 ms，`replicated=true` 100%；ASYNC 稳定在约 66 写/s、P50 约 114 ms，`replicated=false` |
| 03 FLAT vs HNSW | 单分片 1k → 20k 向量：FLAT P50 1.13 → 5.13 ms 线性增长，HNSW 1.84 → 2.94 ms 亚线性，约 1 万条处交叉；HNSW Recall@10 99.85–100%；真实语料端到端 Recall@10 99.17% |
| 04 RTO | 10 次 Raft 选主 372–994 ms（中位 638 ms）；3 次分片主节点故障的副本晋升 4.7–5.8 s（受 5 s 租约 TTL 约束），期间检索成功率 100%；写入恢复 12.6–25.8 s，见 §5.1 |


## 4. 关于测量方法的两处修正（已体现在定稿数据里）

1. **压测客户端曾是瓶颈**：最初用 `httpx.AsyncClient` 测到端到端检索约 170 QPS、P99 约 1 s。逐级排查（Gateway 空接口 `/health` 也只有约 160 req/s）后确认是客户端：改为标准库 `http.client` 线程池，吞吐上限类测量再用 4 进程 × 8 线程驱动（`/health` 可达 7400 req/s），客户端观测延迟与 Gateway 自报的 `total_latency_ms` 只差约 2 ms。旧数据已全部作废重测。
2. **Raft RTO 的起点**：Docker 的 kill 调用要等容器拆除完才返回（约 0.4 s），最初在调用返回后取 `killed_at_ms`，使选主 RTO 被少算、甚至出现 7 ms 这种不可能的值。现在 chaos-agent 在发出 SIGKILL 前取时间戳（另返回 `docker_call_ms`），定稿的 372–994 ms 与 300–600 ms 随机选举超时 + Pre-Vote 相符。

## 5. 联调中发现、需要其他成员处理的问题

### 5.1 kv-shard（成员 3）：主节点故障后 SYNC 写入长时间不可用
- 现象：同时杀 shard-1 主节点后，副本约 5 s 即晋升、检索不受影响，但写入要 12.6–25.8 s 才恢复（`report/04_failover_rto.png` 右下）；Gateway 返回 `gateway backend is unavailable`。
- 根因：新主的 SYNC 复制仍发往已宕机的旧主（Meta 在没有存活对端时回退返回旧地址）。旧主 IP 已不存在，连接既不报错也不返回，`Replicate` 一直阻塞到调用方 1500 ms 截止时间，于是 Gateway 判定写入失败并补偿回滚。直到邻居表把该 IP 标记为不可达或旧主重启，写入才恢复。kv-s1-r 日志：`sync replication degraded ... err="... context canceled"` 每 1.5–2 s 一条。
- 建议：SYNC 等待设置独立且小于调用方截止时间的上限（vector-shard 用的是 1.25 s），或在对端未存活时直接降级为 `replicated=false`。`feat/kv-shard`（b208183）没有改动这一点。

### 5.2 kv-shard（成员 3）：副本 WAL 缺口不会被修复
- 现象 A（第 1 次验收）：旧主重启后只追平到 seq 1952，新主已到 1984，32 条已确认写入在旧主上缺失且不再补齐——新主向旧主复制时一直连旧 IP（gRPC DNS 重解析至少 30 s），复制失败的条目被丢弃，而追平只在重启/降级时执行一次。
- 现象 B（第 2 次验收）：此前 ASYNC + 100 ms 延迟下的一个异步批次丢失，副本接着应用了更大序号的条目，WAL 出现缺口（last_seq 3800 但只有 3798 条）；该副本晋升为主后，两条已删除的文档重新出现（1086 vs 1084）。
- 复现：先做一轮带延迟的 ASYNC 写入（`run_benchmarks.py --only consistency`），再跑 `run_chaos_suite.py --only 2,3`。对比验证见 §6：`main` 复现失败，`feat/kv-shard` 通过。

### 5.3 Gateway / web-console（成员 2、5）：任一 Meta 宕机时大屏整体报错
- 已在集群上实测：kill `meta-3` 后 `GET /api/v1/cluster/status` 返回 `{"node_id":"meta-3","alive":false,"role":"UNKNOWN"}`；`web-console/src/api.ts:60` 的 `normalizeStatus` 只接受 `leader/candidate/follower`，遇到 `unknown` 直接抛出“未知的 Raft 角色”，整份状态被丢弃。也就是说在大屏上点“杀 Raft Leader”后，直到旧主重启前拓扑都无法刷新（成员 2 的 DELIVERY.md 已提示）。建议前端把 `unknown` 显示为离线节点。

### 5.4 其他提示
- 单实例 Embedder 是端到端吞吐上限（§3 图 1）。它是无状态服务，后续可多副本 + Gateway 端负载均衡；这属于架构优化，不是缺陷。
- web-console 镜像默认 `VITE_DATA_SOURCE=mock`，答辩时需在右上角切到“真实集群”。

## 6. kv-shard 修复分支对比（成员 3 的 `feat/kv-shard` b208183，尚未合入 `main`）

用 `git archive` 把该分支导出到仓库外的临时目录构建 kv-shard 镜像（未改动任何人的代码），在全新集群上执行完全相同的序列：
导入 1852 篇 → `run_benchmarks.py --only consistency`（0–200 ms 延迟下的 SYNC/ASYNC 写入）→ `run_chaos_suite.py --only 2,3`。各跑 1 次：

| kv-shard 版本 | 场景 3 | KV WAL | 已确认写入缺失 | 写入恢复 |
| :--- | :---: | :--- | :---: | ---: |
| `main`（6ccd5ad） | ❌ | last_seq 3591/3591，但条目 3589/3590，第一处差异是 ASYNC 阶段的一条 DELETE | 1 / 235 | 26.0 s |
| `feat/kv-shard`（b208183） | ✅ | 逐条一致 | 0 / 182 | 8.8 s |

结论：该分支修复了 §5.2 的 WAL 缺口问题，建议尽快合入；§5.1 的写入不可用窗口仍存在（晋升约 4.8 s 后写入还要约 4 s 才恢复）。
两份报告见 `report/kvshard-comparison/`。对比结束后已用 `main` 重新构建 kv 镜像并恢复集群。

## 7. 在 L20 上复现时的环境说明（未提交到仓库）
- 服务器访问不了 `proxy.golang.org` 与 `huggingface.co`：gateway（未设置 GOPROXY）与 embedder（构建期下载模型）两个镜像是临时用一个**不入库**的 compose 覆盖文件给 `build.args` 传 `HTTPS_PROXY` 构建的；仓库里的 Dockerfile 与 compose 均未改动。
- 测试结束后集群已恢复为默认 2 分片并重新导入 1852 篇演示数据。
