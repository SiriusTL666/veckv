# VecKV 向量分片与本地 Embedder

本模块使用 Python 3.11。Gateway 先调用无状态 Embedder 编码文本，再向目标分片写入向量或并行检索。两个镜像分别安装自己的依赖，共用 [冻结的向量契约](../../proto/vector.proto)、[Meta 契约](../../proto/meta.proto) 和 HTTP/gRPC 生命周期代码。

## 快速验收

在 `services/vector-shard/` 下使用 Python 3.11 虚拟环境。以下是 PowerShell 示例。Linux 可用 `python3.11 -m venv .venv` 和 `source .venv/bin/activate`。

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-test.txt
python -m pytest -q
```

常规测试不下载模型，自动生成桩代码，使用临时目录、回环地址、真实 gRPC 对端和假 Meta。PyPI 的 `hnswlib==0.8.0` 需要 C++ 编译器，Linux 可用 g++，Windows 可用 MSVC Build Tools。没有编译器时也可先在 Python 3.11 的 Conda 环境执行 `conda install -c conda-forge hnswlib=0.8.0 numpy=1.26.4`，再执行上面的 pip 与 pytest 命令。

真实模型验收只在预下载时需要联网。首次使用从 Hugging Face 的 `Qdrant/bge-small-zh-v1.5` 获取 FastEmbed 对应的 ONNX 文件。代码固定默认模型版本和权重 SHA-256，下载后加载并预热。

```powershell
python -m pip install -r requirements-embedder.txt
python generate.py
python -m vec.embedder --prefetch
$env:RUN_MODEL_TESTS = "1"
$env:HF_HUB_OFFLINE = "1"
python -m pytest -q
```

仅运行真实模型相关用例可在设置上述变量后执行 `python -m pytest -q -m model`。若要重新联网预下载，在新终端运行或先取消 `HF_HUB_OFFLINE`。本次 Windows 工作区已经在被忽略的 `.venv/test` 中准备了独立 Python 3.11.9，并缓存了模型。可直接复验，无需重复创建环境。

```powershell
$env:FASTEMBED_CACHE_PATH = (Resolve-Path .venv/models).Path
$env:RUN_MODEL_TESTS = "1"
$env:HF_HUB_OFFLINE = "1"
$env:OMP_NUM_THREADS = "1"
$env:OPENBLAS_NUM_THREADS = "1"
.\.venv\test\Scripts\python.exe -m pytest -q
```

### 本地启动

执行 `python generate.py` 后，在两个已激活环境的终端分别运行以下命令。Embedder 使用预下载时的缓存路径。向量节点默认单机运行，未指定对端时 SYNC 写入的 `replicated` 为 false。

```powershell
$env:DATA_DIR = "data/vec-s1-p"
python -m vec.shard
```

```powershell
python -m vec.embedder
```

使用 `python smoke.py shard` 和 `python smoke.py embedder` 分别检查 HTTP 与 gRPC。两个进程均处理 SIGINT 和 SIGTERM。

### Docker 构建与断网检查

在**仓库根目录**使用 Docker Desktop 自带的 BuildKit。首次构建需能访问基础镜像、软件源和模型仓库。镜像只复制指定源文件和生成结果，排除本机虚拟环境、缓存、测试数据与编译工具。Embedder 构建阶段将权重写入 `/opt/models`，复制到最终镜像后以非 root 用户执行 `RUN --network=none` 加载并预热。

```powershell
docker build -f services/vector-shard/Dockerfile -t veckv-vector:local .
docker build -f services/vector-shard/Dockerfile.embedder -t veckv-embedder:local .

docker run -d --rm --network none --name vec-check veckv-vector:local
docker run -d --rm --network none --name embed-check veckv-embedder:local
Get-Content -Raw services/vector-shard/smoke.py | docker exec -i vec-check python - shard
Get-Content -Raw services/vector-shard/smoke.py | docker exec -i embed-check python - embedder
docker stop vec-check embed-check
```

断网检查在各容器内部访问回环端口。以下 PowerShell 命令用一个全新卷验证持久化。第一次写入两条并删除一条，第二次创建新容器挂载同一个卷，检查序号、活跃数量和两个索引。只在一次性测试卷上使用 `seed`。

```powershell
$smoke = Get-Content -Raw -Encoding UTF8 services/vector-shard/smoke.py
$volume = docker volume create --label veckv.m4=smoke
if ($LASTEXITCODE -ne 0) { throw "volume create failed" }
try {
    foreach ($action in @("seed", "verify")) {
        $id = docker run -d --rm --network none --mount "type=volume,source=$volume,target=/data" veckv-vector:local
        if ($LASTEXITCODE -ne 0) { throw "container start failed" }
        try {
            $smoke | docker exec -i $id python - shard $action
            if ($LASTEXITCODE -ne 0) { throw "shard $action failed" }
        } finally {
            docker stop $id
        }
    }
} finally {
    docker volume rm $volume
}
```

若要从宿主机访问，可使用以下独立启动示例。与 Compose 共用宿主机端口，须避免同时启动。已有卷或绑定目录应允许 UID/GID 65534 写入，且每个节点独占一个卷。

```powershell
docker run -d --rm --name vec-local -p 7001:7000 -p 7101:7100 -v vec_local_data:/data veckv-vector:local
docker run -d --rm --name embed-local -p 7200:7200 -p 7201:7201 veckv-embedder:local
```

## 源码与配置

| 文件 | 职责 |
| --- | --- |
| `generate.py`、`requirements-build.txt` | 仓库尚无 `gen/python/`。用固定版本 grpcio-tools 将两份 proto 映射到私有 `vec/`，生成 `*_pb2.py` 和 `*_pb2_grpc.py`。pytest 启动和两个镜像构建都会生成，产物不进 Git。成员 6 更新共享契约后重新生成即可。 |
| `vec/embedder.py` | 本地 FastEmbed、ONNX Runtime CPU 推理、离线预热与 Embed RPC |
| `vec/shard.py`、`vec/runtime.py` | 七个向量 RPC、独立 HTTP 健康服务、信号与关闭流程 |
| `vec/config.py`、`vec/state.py` | 环境检查、持久化配置、角色与数据的一致视图 |
| `vec/index.py`、`vec/wal.py` | 双索引、候选预过滤、持久化与崩溃恢复 |
| `vec/replication.py`、`vec/meta.py` | 后台复制、对账、分叉修复、租约与角色分配 |

| 变量 | 独立运行默认值 | 含义 |
| --- | --- | --- |
| `GRPC_ADDR`、`HTTP_ADDR` | 分片 `0.0.0.0:7000`、`0.0.0.0:7100`，Embedder `0.0.0.0:7200`、`0.0.0.0:7201` | 监听地址，端口范围 1–65535 |
| `MODEL_NAME` | `BAAI/bge-small-zh-v1.5` | 镜像内预置此模型，切换需事先准备相应 512 维模型 |
| `FASTEMBED_CACHE_PATH` | 本地 `data/models`，镜像 `/opt/models` | 服务入口显式指定本地模型目录，缺失或预热失败则启动失败 |
| `NODE_ID`、`SHARD_ID` | `vec-s1-p`、`shard-1` | 节点与分片标识 |
| `ROLE` | `PRIMARY` | 初始角色，可用 `REPLICA` |
| `ADVERTISE_ADDR` | `NODE_ID` 加 gRPC 监听端口 | 注册给 Meta 的可达地址。HTTP 广告地址用同一主机和实际 HTTP 端口 |
| `PEER_ADDR` | 空 | 同分片对端的 gRPC 地址。复制前校验主节点 ID、角色、分片和维度 |
| `META_ADDRS` | 空 | 逗号分隔，Compose 提供三个 Meta。留空表示单机或手工指定主从，不执行租约保护 |
| `INDEX_TYPE`、`REPLICATION_MODE` | `HNSW`、`SYNC` | 另一组选项为 `FLAT`、`ASYNC` |
| `VECTOR_DIM` | `512` | 限 1–65536，与本 Embedder 联调时必须为 512 |
| `DATA_DIR` | `/data` | 持久目录，禁止不同节点共用或多个进程同时打开 |

两端就绪时，`GET /health` 返回 HTTP 200 和 JSON，含 `status=ok`、`node_id`、`role`。标准 `grpc.health.v1.Health/Check` 同时支持空服务名和对应的 `veckv.vector.EmbedderService` 或 `veckv.vector.VectorService`，就绪时返回 SERVING。Embedder 预热后才监听，节点和角色皆为 `embedder`。向量节点报告当前 `PRIMARY` 或 `REPLICA`，Meta 或对端不可达时仍报告进程存活。健康检查不承诺当前可写。

## RPC 语义

| RPC | 行为 |
| --- | --- |
| `Embed` | 空输入返回空列表。每条文本独立推理，保持批内顺序，输出 512 维有限、非零、L2 归一化的 float32。模型输出异常返回 INTERNAL。服务端消息上限 8 MiB，单批超过 4,084 条时在推理前返回 RESOURCE_EXHAUSTED，客户端应分批请求。 |
| `UpsertVector`、`DeleteVector` | 仅主节点接受。相同 ID 覆盖，删除不存在的 ID 也写一条 WAL。业务错误返回 `ok=false` 和原因。 |
| `SearchTopK` | 按请求选择索引，非空候选列表先去重、筛掉未知和已删 ID，再仅对候选精确算分。空列表表示无限制。余弦降序，同分按 ID 升序，K 为 0 返回空，K 过大返回全部活跃项。非法查询返回 INVALID_ARGUMENT。 |
| `ReplicateVectors` | 副本校验来源和整批连续性，完全相同的重叠前缀可重发，缺口、冲突或非法条目整批拒绝。确认 `applied_seq` 前已落盘并更新两套索引。 |
| `SyncFromSeq` | 仅返回 `seq > from_seq` 的连续记录。每页最多 512 条且最多约 3 MiB，`latest_seq` 始终为本地最高序号。用本页末条序号继续请求直至追平，从 0 开始可读取全部历史。 |
| `GetStats` | 返回节点、分片、当前角色、活跃文档数、维度、序号及两项配置枚举。 |
| `SetConfig` | 原子校验并保存两个枚举及可选的角色和对端。角色和地址传空字符串保持原值，非法参数整次拒绝。 |

proto3 的零值就是 `INDEX_HNSW` 和 `REPL_SYNC`，与省略字段不可区分。Gateway 每次显式传递模式和索引。本模块按请求字段执行，切换默认配置不会重建或删除另一套索引。

FLAT 使用 FAISS `IndexIDMap2(IndexFlatIP)`。HNSW 使用 hnswlib 的 IP 图，M=24、ef_construction=200、ef=160。写入和查询都先校验再归一化，拒绝零向量、NaN/Inf、维度错误及空白或超过 4096 字节的 ID。HNSW 取近邻后用对应的单位向量重新计算内积并限制在 [-1,1]。边界同分时扩大近邻集合，图不连通导致无法取足 K 个时回退到活跃行精确打分。

## 持久化、故障切换与限制

- `DATA_DIR/vectors.wal` 每批一帧。16 字节大端头依次为 `VKV1`、负载长度、负载 CRC32、头部前 12 字节 CRC32，负载为省略 primary_id 的 `ReplicateVectorsRequest`。每帧上限 64 MiB。记录保存原始 float32，序号从 1 连续递增。先校验整批，追加、flush、fsync 后在同一把锁内更新两套索引。重启重放全部历史，只截断未写完的尾帧，完整帧损坏会阻止启动。
- `DATA_DIR/state.json` 独立原子替换，保存节点标识、分片、维度、最后角色、对端和配置。重启优先恢复该文件，防止静态 ROLE 覆盖晋升结果。维度或身份冲突、已有非空 WAL 却缺少身份文件，都会拒绝启动。备份和恢复时应保留同一节点的两个文件。
- 写请求在等待锁时已经取消或超时，节点会在追加前停止。若已开始落盘，节点将完成本地提交，客户端超时后需核实结果。索引更新与即时重建都失败时，节点会暂停数据读写，HTTP 健康检查返回 503，后台重试重放 WAL，恢复完整索引后再提供服务。
- 主节点只在本地持久提交后返回 `ok=true`。SYNC 最多等待约 1.25 秒并预留调用方响应时间，只有对端持久确认当前序号才返回 `replicated=true`。超时、拒绝、无对端或路由改变时返回 false 并记录降级。ASYNC 提交后立即返回 false。每节点一个复制线程，按 WAL 位置重发，网络调用不持有本地状态锁。**未确认的写入在主节点失效后可能丢失**，Gateway 需同时检查两个标志。
- 副本启动及运行中约每 750 ms 拉取一次，落后时连续分页补齐。节点通过 gRPC 元数据 `veckv-prefix-bin` 交换截至游标的 WAL 链式摘要，保持 proto 不变。旧主日志更长或前缀不同（含同序号不同内容）时，先在锁外拉取并构建新索引，再检查角色和对端是否变化，最后原子替换 WAL 并发布新索引。副本核验已有日志期间检索返回 UNAVAILABLE。
- 向 Meta 注册为 SERVICE_VECTOR，TTL 5 秒，约每秒发送序号和文档数。按地址轮换重试，租约被拒或过期后重注册。注册响应只有租约，实际角色由成功心跳下发，ROLE_UNKNOWN 不覆盖当前角色，空地址保留已知对端。配置 Meta 时，首次确认前或超过 4.5 秒未续租的主节点拒绝写入，检索返回 UNAVAILABLE。副本也要等有效的角色确认后才能接收复制或从对端改写 WAL，避免沿用过期地址覆盖本地数据。晋升后从当前序号继续写，降级后拒写并对账。
- 面向课程内网，每分片一主一副。协议未提供 TLS 身份认证或写入任期令牌，依赖可信网络和 Meta 的唯一主节点分配。当前 WAL 保留全部历史和内存副本，启动耗时、内存与磁盘占用随日志增长。长期运行应增加有复制游标的快照与安全截断，不能手工删除日志前缀。

## 验收记录

在 Windows x64、Python 3.11.9 下使用真实 FAISS 1.10.0 和 conda-forge 的 hnswlib 0.8.0。常规测试 **65 项通过，3 项按设计跳过**。启用已缓存的真实模型、`HF_HUB_OFFLINE=1` 并拦截 requests 联网后，**68 项全部通过**。本地两个 Python 入口的健康检查、gRPC 和 SIGTERM 退出均通过。

| 单独复验命令 | 启用模型后的结果 |
| --- | --- |
| `python -m pytest -q tests/test_embedder.py` | 5 项，含中英文、批次与顺序、过大批次、缺失缓存、模型到真实分片的写入检索 |
| `python -m pytest -q tests/test_index.py` | 7 项，含 NumPy 基准、更新删除、预过滤、同分与非法输入 |
| `python -m pytest -q tests/test_wal.py` | 21 项，含 fsync 失败、短读、半帧、完整损坏、重复应用和原子替换 |
| `python -m pytest -q tests/test_service.py` | 31 项，含全部七个 RPC、并发、超时取消、身份检查、掉线、分页、换主与索引恢复 |
| `python -m pytest -q tests/test_meta.py` | 4 项，含不可达、角色切换、续租失败、旧主重启和过期对端保护 |

用 `python -m pytest -q -s tests/test_index.py::test_recall_at_10` 可重新测量。固定随机种子 2026，2,048 条 512 维向量、40 个独立查询，按 NumPy float64 穷举结果计算 Recall@10。下表为一次全套测试中的进程内耗时，排除模型、RPC 与预热。这个规模下 FLAT 更快，延迟随负载变化。

| 索引 | Recall@10 | P50 | P95 |
| --- | ---: | ---: | ---: |
| FLAT | 100% | 0.417 ms | 0.628 ms |
| HNSW | 99.25% | 0.763 ms | 1.202 ms |

### Docker 实测

在 Docker Desktop 4.103.0、Engine 29.10.2、Linux amd64 上，从仓库根目录构建了 `veckv-vector:local` 和 `veckv-embedder:local`。两个镜像的默认入口均以 UID/GID 65534 启动，容器内 `pip check` 通过。

| 检查 | 实测结果 |
| --- | --- |
| 分片容器与持久卷 | Linux 下成功编译 hnswlib。断网容器可以写入 `/data`，更换容器后从原卷恢复 `last_seq=3`、`vector_count=1`。FLAT 和 HNSW 都只返回保留的文档，已删文档未恢复。 |
| Embedder 断网推理 | `--network none` 且无任何挂载，已从镜像预热模型，HTTP 200，真实 gRPC 中英文推理返回 3 条 512 维单位向量。重复文本结果一致，镜像内 ONNX 权重 SHA-256 与预下载校验值相符。 |
| 模块内联调 | 用 Compose 里的环境变量在隔离网络启动一个 Embedder 和两对向量主从。五个容器的 HTTP 与标准 gRPC 健康检查、四个分片节点的注册和心跳、两分片的主从写入限制、同步确认、异步追平、双索引与白名单、切换配置和删除均通过。 |
| 模拟 Meta 换主 | 分片 1 换主后旧主拒绝写入，新主从序号 4 继续写入并反向复制成功，分片 2 保持序号 3。 |

上述容器测试不映射宿主机端口。五容器联调用一个模拟 Meta gRPC 服务下发角色，未验证真实 Raft 选主、Gateway、KV 或全量 Compose。小组联调时建议额外验证副本已被 Meta 晋升、尚未收到心跳结果就重启的场景，检查重新注册后是否仍有唯一可写主节点。
