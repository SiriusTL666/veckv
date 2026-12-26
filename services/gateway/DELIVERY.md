# VecKV Gateway 模块交付说明

## 范围

本说明记录成员 2 负责的 `services/gateway/` 模块实现与独立验证情况。实现遵循仓库根目录 `AGENTS.md`、本目录 `README.md` 以及 `proto/` 和 `gen/go/` 中的现有契约。本次交付没有修改共享 Proto、`docker-compose.yml` 或其他成员目录。

## 已实现内容

- 提供七个 REST 接口，包括文档写入、批量写入、查询、删除、向量搜索、集群状态和运行时配置更新，并提供 `/health`。
- 使用 Meta gRPC 获取拓扑和 Raft 状态，后台按秒刷新拓扑，并在 Meta 地址间尝试恢复连接。
- 实现 Snowflake ID 生成、一致性哈希分片路由、写入补偿、EVENTUAL 读取副本选择、搜索 Scatter-Gather 与 Top-K 汇总。
- 聚合 KV、Vector 节点统计和 Gateway 请求指标，支持配置广播。
- 提供独立 Gateway Dockerfile、七条 HTTP 路由测试，以及 Mock gRPC 测试覆盖 Gateway 使用的 Meta、Embedder、KV 和 Vector RPC。

## 独立验证

以下命令在仓库状态 `e4aa6d5` 的工作树上执行通过：

```powershell
cd D:\FenBu_Project\veckv\services\gateway
go test ./...
go vet ./...
go build ./...
```

此外，使用临时 `golang:1.23-alpine` 容器安装 GCC 运行 `go test -race ./...`，全部通过。Windows 本机没有 GCC，因此 race 检查在 Linux 容器内完成。

Docker 镜像从仓库根目录按以下方式构建通过：

```powershell
cd D:\FenBu_Project\veckv
docker build -f services/gateway/Dockerfile -t veckv-gateway:verification .
```

使用该镜像单独启动 Gateway 后，`GET http://127.0.0.1:18080/health` 返回 HTTP 200 和 `{"node_id":"gateway","role":"gateway","status":"ok"}`。验证容器已清理。此项验证覆盖独立镜像构建和健康检查，不代表完整集群联调。

## 验收边界与待集成确认

按 `AGENTS.md` 的模块分工，成员 2 的交付边界是 `services/gateway/`。Gateway 的编译、单元测试、Mock gRPC API 路径验证和独立容器启动不依赖其他成员服务。完整 Compose 集群联调属于项目集成阶段，需等相关服务模块可用后开展，不应作为 Gateway 独立开发完成的前置条件。

有一个故障场景需在前后端集成时确认：Meta 节点状态 RPC 失败时，Gateway 会将该节点标记为 `alive: false`、角色 `UNKNOWN`。当前 `web-console/src/api.ts` 的状态解析只接受 `leader`、`candidate`、`follower`，因此前端在该场景可能拒绝整份状态响应。建议保留 Gateway 的 `UNKNOWN` 如实状态，由前端接受 `unknown` 并显示为未知角色，同时继续以 `alive: false` 表示节点不可用。不要把不可用节点伪装成 follower。该前端改动属于成员 5 的目录职责，需由成员 5/组长确认后处理。此项不影响当前 Go 构建及测试通过。

## Git 交付范围

Gateway 实现、测试和本说明属于同一个 `services/gateway/` 模块交付，提交到 `feat/gateway` 分支供组长审核。提交范围不包含共享 Proto、Compose 文件或其他成员目录。
