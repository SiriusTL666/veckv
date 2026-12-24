# 成员 6（其一）：Chaos 演练控制服务 (`infra/chaos-agent`)

- **锁定技术栈**：Python 3.11 + `fastapi` + `uvicorn` + `docker` SDK + `httpx`
- **暴露端口**：HTTP `:8090`（宿主机 `:8090`），挂载 `/var/run/docker.sock`
- **契约详见**：根目录 [AGENTS.md](../../AGENTS.md) 第 4 节

## 核心交付要求

1. 开启 CORS，供 `web-console` 前端大屏按钮直接调用；
2. `GET /health` 返回 `{"status":"ok","node_id":"chaos-agent","role":"controller"}`；
3. `GET /api/v1/chaos/containers`：扫描所有 `veckv-*` 容器，返回容器名、状态（`running/exited`）与当前延迟配置；
4. `POST /api/v1/chaos/kill`：
   - 支持传具体服务名（如 `kv-s1-p`）执行 `container.kill()`；
   - **支持传 `"raft-leader"`**：自动请求 `GATEWAY_URL/api/v1/cluster/status` 找到当前 Raft Leader 容器并精准 `kill`，同时返回被杀的 `node_id` 与耗时戳；
5. `POST /api/v1/chaos/restart`：重启指定容器（或传 `"all"` 恢复所有已退出的 `veckv-*` 容器）；
6. `POST /api/v1/chaos/delay`：在目标容器内执行 `tc qdisc replace dev eth0 root netem delay <ms>ms loss <pct>%`（传 `0` 时清除规则），用于演示高延迟下 `SYNC` vs `ASYNC` 复制差异。
