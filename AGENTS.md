# AGENTS.md — VecKV 6 人 Vibe Coding 协作规范（AI 开局必读）

本仓库由 6 位同学并行通过 AI Vibe Coding 开发。**每次启动新的编码会话，请严格遵守以下硬性规则，避免接口漂移、端口冲突和合并冲突。**

> 提示：若本地工作区存在 `AGENTS.local.md`（已被 `.gitignore` 忽略），请一并阅读其中的当前个人/维护者进度上下文。

---

## 1. 目录边界（严禁越界修改他人目录）

| 角色 | 独占工作目录 | 允许读取的共享目录 | 锁定语言/版本 |
| :--- | :--- | :--- | :--- |
| 成员 1（控制面） | `services/meta-raft/` | `proto/`, `gen/go/`, `docs/` | Go 1.23 |
| 成员 2（网关） | `services/gateway/` | `proto/`, `gen/go/`, `docs/` | Go 1.23 |
| 成员 3（KV 分片） | `services/kv-shard/` | `proto/`, `gen/go/`, `docs/` | Go 1.23 |
| 成员 4（向量分片 + Embedder） | `services/vector-shard/` | `proto/`, `gen/python/`, `docs/` | Python 3.11 |
| 成员 5（前端大屏） | `web-console/` | `docs/` | TypeScript + React 18 + Vite |
| 成员 6（契约 + 混沌 + 压测） | `infra/chaos-agent/`, `bench-chaos/`, `proto/`, `scripts/`, `docker-compose.yml` | 全仓库 | Python 3.11 |

- **铁律 1（契约冻结）**：除成员 6 外，任何人/AI **禁止私自修改 `proto/*.proto` 和 `docker-compose.yml` 中的服务名、端口号、环境变量名**。如确需增改字段，由成员 6 统一更新并重新生成 `gen/go` 与 `gen/python`。
- **铁律 2（Git 分支隔离）**：每人只在 `feat/<模块名>` 分支开发（如 `feat/meta-raft`、`feat/kv-shard`），测试通过后再合入 `main`。

---

## 2. 统一网络、服务名与端口约定（Docker 网络：`veckv-net`）

| 服务名 | 角色 | 内部端口 | 宿主机映射 | 健康检查端点 |
| :--- | :--- | :--- | :--- | :--- |
| `meta-1`, `meta-2`, `meta-3` | Raft-KV 控制面（3 节点） | gRPC `:5000`, HTTP `:5100` | `5001-5003`, `5101-5103` | `GET http://<host>:5100/health` |
| `gateway` | 分布式网关与协调器 | HTTP `:8080` | `8080` | `GET http://gateway:8080/health` |
| `kv-s1-p`, `kv-s1-r`, `kv-s2-p`, `kv-s2-r` | KV 存储分片（2 分片×2 副本） | gRPC `:6000`, HTTP `:6100` | `6001-6004`, `6101-6104` | `GET http://<host>:6100/health` |
| `vec-s1-p`, `vec-s1-r`, `vec-s2-p`, `vec-s2-r` | 向量检索分片（2 分片×2 副本） | gRPC `:7000`, HTTP `:7100` | `7001-7004`, `7101-7104` | `GET http://<host>:7100/health` |
| `embedder` | 轻量本地 ONNX 向量化服务 | gRPC `:7200`, HTTP `:7201` | `7200`, `7201` | `GET http://embedder:7201/health` |
| `chaos-agent` | Docker 故障演练控制面 | HTTP `:8090` | `8090` | `GET http://chaos-agent:8090/health` |
| `web-console` | React 运维大屏 + 检索台 | HTTP `:80` | `3000` | `GET http://web-console:80/` |

- **所有 `/health` 接口必须返回 HTTP 200 及 JSON**：`{"status":"ok","node_id":"...","role":"..."}`。

---

## 3. Gateway 对外 REST API 契约（成员 2 提供，成员 5/6 消费）

所有接口均以 `/api/v1` 为前缀，开启 CORS（允许 `http://localhost:3000` 及 `*`）：

1. `POST /api/v1/docs` — 写入/更新文档（若未传 `doc_id`，由 Gateway 内置 **Snowflake 雪花算法** 自动生成）
   - Request: `{"doc_id":"opt-id","text":"文档正文","metadata":{"author":"张三","year":2026,"category":"raft"},"replication_mode":"SYNC"}`
   - Response: `{"ok":true,"doc_id":"...","shard_id":"shard-1","kv_node":"kv-s1-p","vec_node":"vec-s1-p","replicated":true,"latency_ms":14.2}`
2. `POST /api/v1/docs/batch` — 批量写入文档（供演示导入与压测）
   - Request: `{"docs":[...],"replication_mode":"SYNC"}`
3. `GET /api/v1/docs/:doc_id?read_mode=STRONG|EVENTUAL` — KV 精确读取
   - Response: `{"found":true,"doc":{"doc_id":"...","text":"...","metadata":{...},"seq":12},"shard_id":"shard-1","served_by":"kv-s1-p","latency_ms":2.1}`
4. `DELETE /api/v1/docs/:doc_id` — 联合删除 KV 与向量
5. `POST /api/v1/search` — 向量语义 + KV 属性混合检索
   - Request: `{"query":"Raft 如何防止脑裂","top_k":5,"index_type":"HNSW","filter":[{"field":"year","op":"gte","value":"2024"}]}`
   - Response:
     ```json
     {
       "query": "Raft 如何防止脑裂",
       "index_type": "HNSW",
       "total_latency_ms": 18.6,
       "embed_latency_ms": 6.2,
       "shard_traces": [
         {"shard_id": "shard-1", "vec_node": "vec-s1-p", "latency_ms": 4.1, "failover": false},
         {"shard_id": "shard-2", "vec_node": "vec-s2-r", "latency_ms": 5.3, "failover": true}
       ],
       "hits": [
         {"doc_id": "...", "score": 0.892, "shard_id": "shard-1", "text": "...", "metadata": {...}}
       ]
     }
     ```
6. `GET /api/v1/cluster/status` — 聚合集群完整状态（大屏每秒轮询一次）
   - Response 必须包含：`raft_nodes[]`（每节点 `node_id, alive, role, term, leader_id, commit_index, log_length`）、`shards[]`（每个分片的 KV 主从与 Vector 主从节点状态、`doc_count/vector_count`、`last_seq`）、`config`（当前 `replication_mode`、`index_type`）、`metrics`（最近 60 秒 `qps`、`avg_latency_ms`、`p99_latency_ms`、`error_rate`）。
7. `POST /api/v1/cluster/config` — 运行时动态切换配置
   - Request: `{"replication_mode":"SYNC|ASYNC","index_type":"HNSW|FLAT"}`

---

## 4. Chaos 演练控制接口契约（成员 6 提供，成员 5 前端按钮调用）

服务地址 `http://localhost:8090`（开启 CORS）：
- `GET /api/v1/chaos/containers` — 列出所有 `veckv-*` 容器当前状态（`running / exited / paused`）与网络延迟配置
- `POST /api/v1/chaos/kill` — `{"target":"meta-1"}`（或 `{"target":"raft-leader"}` 自动查当前 Raft Leader 并强制 kill）
- `POST /api/v1/chaos/restart` — `{"target":"meta-1"}` 重启已杀容器并等待上线
- `POST /api/v1/chaos/delay` — `{"target":"kv-s1-r","delay_ms":150,"loss_pct":0}`（清除传 `delay_ms: 0`）

---

## 5. 各模块交付最低验收清单

在提 PR 合并到 `main` 前，每个模块必须满足：
1. **可独立构建**：根目录或本模块目录执行 `docker build` 零报错，镜像体积精简（Go 使用多阶段构建，Python `embedder` 预缓存 ONNX 模型确保断网可启动）。
2. **可独立自测**：目录内自带 `test` 脚本或单元测试，不依赖其他队友服务即可证明全部 gRPC/HTTP 接口跑通。
3. **容错与日志**：严禁因为某个对端节点连不上就进程崩溃退出；所有节点必须支持优雅重试、超时控制（默认 RPC 超时 `1500ms`）与结构化 JSON/清晰文本日志。
4. **自研底线**：`meta-raft` 的 Raft 选举、心跳、日志复制必须手写核心逻辑（不得直接塞入现成 `etcd`/`hashicorp/raft` 黑盒充数）；`gateway` 的一致性哈希和 Scatter-Gather 必须手写。
