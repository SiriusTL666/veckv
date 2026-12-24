# 成员 4：向量分片检索引擎 + 本地 Embedder (`services/vector-shard`)

- **锁定技术栈**：Python 3.11 + `grpcio` + `faiss-cpu` + `hnswlib` + `fastembed`（ONNX Runtime，免 PyTorch）
- **实现契约**：`proto/vector.proto` 中的 `EmbedderService` 与 `VectorService`；消费 `proto/meta.proto` 上报心跳
- **务必先读**：根目录 [AGENTS.md](../../AGENTS.md)

## 核心交付要求

本目录交付 **2 个镜像**（共用一套 Python 依赖与 `gen/python` 桩代码）：

### 1. 无状态本地向量化服务 (`embedder`, `Dockerfile.embedder`)
- 实现 `EmbedderService.Embed`（gRPC `:7200`）与 `GET /health`（HTTP `:7201`）；
- 使用 `fastembed` 加载轻量中文/多语言模型 `BAAI/bge-small-zh-v1.5`（输出 512 维归一化向量，内积即余弦相似度）；
- **构建镜像时在 Dockerfile 里预下载模型权重缓存**，确保答辩现场断网也能秒级启动和推理。

### 2. 向量分片检索节点 (`vector-shard`, `Dockerfile`)
- 实现 `VectorService` 全部 RPC（gRPC `:7000`）与 `GET /health`（HTTP `:7100`）；
- **双索引引擎支持**：同一份分片向量数据同时支持 **FLAT（`faiss.IndexFlatIP` 暴力精确基准）** 与 **HNSW（`hnswlib` 近似高速索引）**，每次 `SearchTopK` 按请求 `index_type` 路由，方便实验直接对比 Recall@10 与延迟；
- **候选集预过滤**：当 `candidate_doc_ids` 非空时，只在候选文档集合内计算余弦相似度并返回 Top-K；
- **持久化 WAL + 主从同步 + 重启追平**：写入落盘 WAL（`DATA_DIR`）支持重启重建内存索引；支持 `REPL_SYNC` / `REPL_ASYNC` 同步到 `PEER_ADDR`；重启后自动调 `SyncFromSeq` 补齐缺失向量；定时向 `META_ADDRS` 发心跳租约。
- 提供独立 pytest 测试验证 Embedder 推理、Flat vs HNSW 召回一致性、主从复制与重启恢复。
