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

> **定稿结果**：4 张图、数据表与验收报告在 [`report/`](report/)；交付说明与联调中发现的问题见 [`DELIVERY.md`](DELIVERY.md)。

## 快速开始

```bash
# 0. 在仓库根目录启动集群（14 个服务 + chaos-agent）
docker compose up -d --build

# 1. 安装依赖（Windows/macOS/Linux 任选：本地 Python 3.11 虚拟环境）
cd bench-chaos
python -m pip install -r requirements.txt

# 2. 一键导入 1852 篇真实文档（幂等，可重复执行）
python seed_dataset.py

# 3. 自动化容错验收 → results/chaos_report.md / .json
python run_chaos_suite.py

# 4. 压测出图 → results/01~04_*.png + results/benchmark_report.md
python run_benchmarks.py --allow-reset           # scalability 会重建集群，需显式确认
python run_benchmarks.py --only consistency      # 也可以只跑某一项
python run_benchmarks.py --replot                # 用 results/raw/ 的数据重画
```

Linux 服务器上可以不装 Python，直接用自带的运行镜像（Python 3.11 + 中文字体 + docker CLI）：
`./run_in_docker.sh python seed_dataset.py`，其余命令同理。默认访问宿主机端口（`localhost:8080/8090/5001…`），
在 compose 网络内运行时设 `ADDRESS_MODE=network`；地址也可以用 `--gateway/--chaos` 或 `GATEWAY_URL/CHAOS_URL` 覆盖。

## 目录

```text
bench-chaos/
├── seed_dataset.py            # 一键导入 + 分片分布、STRONG/EVENTUAL 抽样读、示例检索核对
├── run_chaos_suite.py         # 4 大容错场景 → results/chaos_report.{md,json} + results/raw/chaos_shard_*.json
├── run_benchmarks.py          # 4 组实验 → results/0X_*.png + results/benchmark_report.md + results/raw/bench_*.json
├── dataset/                   # corpus.jsonl（1852 篇）、queries.json（66 条）、build_dataset.py、来源与许可说明
├── compose/docker-compose.scale.yml   # 仅压测用：shard-3/4 数据节点（不改冻结的根 compose）
├── veckv_bench/               # 公共库：HTTP/gRPC 客户端、闭环压测、故障演练、报告、绘图
├── tests/                     # 单元测试（数据集契约、哈希环、统计、报告、绘图、压测器）
├── Dockerfile, run_in_docker.sh
└── results/                   # 运行输出（已在 .gitignore 中忽略）；report/ 保存提交用的定稿图表与报告
```

## 容错验收怎么做（`run_chaos_suite.py`）

所有故障都通过 chaos-agent 的 HTTP 接口注入，即大屏按钮走的同一条路径。

| 场景 | 做法 | 判定 |
| :---: | :--- | :--- |
| 1 | 每轮先经 gRPC `MetaPut` 写一个标记键；`kill raft-leader`；20 ms 轮询 3 个 Meta 的 `/health` 记录更高 Term 新主出现的时刻，同时不断尝试 `MetaPut` 记录首次提交；经新 Leader 线性一致读 `MetaGet` 校验此前全部标记键、比对路由表；重启旧主并等待其以 Follower 重新加入 | 每轮都选出新主、标记键零丢失、路由表不变、旧主全部回归 |
| 2 | 8 并发检索 + 4 并发写入（doc_id 用与 Gateway 相同的一致性哈希生成，全部落在 shard-1，并用返回的 `shard_id` 交叉校验）持续运行；同时 kill shard-1 的 KV 主与向量主；100 ms 读一次 Meta 路由表记录租约摘除与晋升时刻；故障期间不断比较检索结果与故障前的 Top-10 | 故障后检索成功率 ≥ 99%、两侧副本都晋升、写入恢复、结果一致率 ≥ 0.9 |
| 3 | 场景 2 的写入持续进行；重启被杀节点；等两侧 `last_seq` 相同后经 gRPC `SyncFromSeq(0)` 拉取两侧完整 WAL 逐条比较（KV 比较 seq/op/doc_id/正文/元数据，向量比较 seq/op/doc_id/向量摘要），并用 `BatchGet` 核对每一条已确认写入 | 已追平、两层 WAL 逐条一致、已确认写入零缺失 |
| 4 | 对全部副本注入 100 ms `tc netem` 延迟前后，各用请求级 `replication_mode` 写入 200 条 | SYNC 平均写延迟上升 ≥ 注入值的 80%，ASYNC 变化 < 30% |

测试写入的文档在结束时自动删除（`--keep-data` 可保留）。

## 压测怎么做（`run_benchmarks.py`）

| 图 | 实验 |
| :--- | :--- |
| 01 | 对 1/2/4 分片分别 `docker compose down -v` 后重建全新集群，按 600/1200/1852 篇分批导入（固定种子打乱，中英混合），每个规模点 32 并发闭环检索 20 秒，记录 QPS、P50、P99；同时记录批量写入吞吐。结束后恢复默认 2 分片并重新导入演示数据 |
| 02 | 副本注入 0/20/50/100/200 ms 延迟，SYNC 与 ASYNC 各以 8 并发写 240 篇，记录吞吐、P50/P99、`replicated` 比例 |
| 03 | 左、中：用向量分片镜像单独起一个分片（tmpfs 数据目录），写入 1k–20k 条语料句子的真实嵌入，200 条留出句子查询，比较 FLAT/HNSW 服务端延迟与 Recall@10（FLAT 为真值）；右：默认集群上 216 条查询分别用 FLAT、HNSW 经 Gateway 检索 |
| 04 | 10 次杀 Raft Leader + 3 次同时杀分片 KV 主与向量主的 RTO 分布，以及其中一次演练每 0.5 s 的检索/写入成功率 |

图表配色只用一套经色觉障碍校验的分类色（蓝/橙/青，固定顺序），不用双纵轴；每张图的全部数值同时写进 `benchmark_report.md` 的数据表。

### 压测客户端不能成为瓶颈

在 L20 服务器上实测：`httpx.AsyncClient` 32 并发压 Gateway 的空接口 `/health` 只有约 160 req/s（P99≈0.9 s），每线程一个
`httpx.Client` 约 420 req/s，而标准库 `http.client` 每线程一条长连接可达约 1,800 req/s（单进程）/ 7,400 req/s（4 进程）。
因此 `veckv_bench/client.py` 的传输层用标准库 `http.client`（线程池 + keep-alive），吞吐上限类测量
（图 1 的端到端检索、Embedder、数据面）再用 `veckv_bench/mpload.py` 的 **4 进程 × 8 线程** 闭环驱动，避开 Python GIL。
判断依据：客户端观测的平均延迟与 Gateway 自己返回的 `total_latency_ms` 基本一致（差值 ≈ 2 ms），说明测到的是集群而不是客户端。

### 图 1 为什么分两排

端到端检索与写入都要先经过 **单实例、无状态的 Embedder**；单独压测它的上限（短查询约 430 次/s、整篇文档约 110 篇/s）恰好就是
端到端吞吐的上限，所以增加分片并不会提高端到端 QPS。下排用 `veckv_bench/dataplane.py` 以预计算向量执行与 Gateway 相同的
一致性哈希路由、KV+向量 SYNC 双写与 Scatter-Gather + BatchGet，单独衡量分片存储层：写入只落到 key 所在分片，吞吐随分片数近线性增长；
检索每次都要扇出到全部分片，分片越多每个分片的数据越少、但单次检索的 RPC 越多，在本数据规模下吞吐基本持平——这正是“写按 key 分片可扩展、
检索需全分片扇出”的典型权衡。

## 自测

```bash
python -m pip install -r requirements-test.txt
python -m pytest            # 或 ./run_in_docker.sh python -m pytest
python ../scripts/check_contracts.py   # 契约检查：compose 端口表、gen/python 与 proto 同步、gen/go 覆盖全部 rpc
```
