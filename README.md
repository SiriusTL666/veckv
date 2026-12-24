# VecKV：分布式 KV 与向量混合检索集群

> 西安交通大学软件学院《分布式系统原理与应用》课程实践大作业  
> 融合 Slide 11「分布式 KV 存储系统」与「分布式向量检索集群」，采用 **Go 1.23 + Python 3.11 + React/TS** 异构微服务架构与 Docker Compose 全集群编排。

## 快速导航

- **项目与 6 人分工说明书**：[docs/项目说明书.md](docs/项目说明书.md)
- **AI Vibe Coding 协作铁律（开局必读）**：[AGENTS.md](AGENTS.md)
- **冻结接口契约**：[proto/meta.proto](proto/meta.proto) · [proto/kv.proto](proto/kv.proto) · [proto/vector.proto](proto/vector.proto)
- **集群一键编排**：[docker-compose.yml](docker-compose.yml)

## 目录与 6 人分工

| 成员 | 目录 | 模块 | 锁定技术栈 |
| :---: | :--- | :--- | :--- |
| 1 | `services/meta-raft/` | 自研 3 节点 Raft-KV 控制面 | Go 1.23 + gRPC + WAL/bbolt |
| 2 | `services/gateway/` | 分布式网关与路由协调器 | Go 1.23 + Gin + gRPC |
| 3 | `services/kv-shard/` | KV 分片存储与主从复制引擎 | Go 1.23 + gRPC + bbolt + WAL |
| 4 | `services/vector-shard/` | 向量分片检索引擎 + 本地 Embedder | Python 3.11 + gRPC + Faiss/HNSW + fastembed |
| 5 | `web-console/` | 可视化运维大屏 + 故障演练 + 检索台 | TypeScript + React 18 + Vite + Tailwind + ECharts |
| 6 | `infra/chaos-agent/` & `bench-chaos/` | 契约维护 + Chaos 控台 + 压测出图 | Python 3.11 + FastAPI + Docker SDK + matplotlib |

## 常用命令

```bash
# 1. 根据 proto/*.proto 生成 Go 与 Python gRPC 桩代码
./scripts/gen_proto.sh       # Linux / macOS
.\scripts\gen_proto.ps1      # Windows PowerShell

# 2. 启动完整 14 节点容器集群
docker compose up --build -d

# 3. 查看集群状态与打开控制台
# Web 运维大屏 + 检索台: http://localhost:3000
# Gateway REST API:     http://localhost:8080/api/v1/cluster/status
# Chaos 演练控制接口:    http://localhost:8090/health
```
