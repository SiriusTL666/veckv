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

## 实现说明

```text
infra/chaos-agent/
├── Dockerfile                 # python:3.11-slim + iproute2(tc)；同一镜像兼作 netem 辅助容器
├── requirements.txt           # fastapi / uvicorn / docker / httpx / pydantic（全部锁版本）
├── chaos_agent/
│   ├── __main__.py            # 入口：读取 HTTP_ADDR 等环境变量，结构化 JSON 日志
│   ├── app.py                 # 全部路由、CORS、错误格式、事件记录
│   ├── docker_ops.py          # 只允许操作本项目容器的 Docker SDK 封装
│   ├── netem.py               # tc netem 延迟/丢包注入（容器内 exec，缺 tc 时用辅助容器）
│   ├── cluster.py             # 经 Gateway 与 Meta /health 查找 Raft Leader、分片主节点、等待健康
│   ├── config.py / errors.py
├── tests/                     # 26 个单元测试：Docker 与 HTTP 对端全部用内存假对象
└── scripts/
    ├── test.sh                # 单元测试（本地 venv 或 --docker）
    └── smoke_docker.sh        # 真实 Docker 冒烟：只用临时 veckvsmoke-* 容器，不依赖队友服务
```

| 接口 | 请求 | 关键返回字段 |
| :--- | :--- | :--- |
| `GET /health` | — | `status, node_id, role`（契约字段）+ `docker: connected/unavailable` |
| `GET /api/v1/chaos/containers` | — | `containers[]`：`name, node_id, service, status, health, delay_ms, loss_pct, jitter_ms` |
| `POST /api/v1/chaos/kill` | `{"target":"kv-s1-p"}` / `{"target":"raft-leader"}` | `node_id, container, previous_status, killed_at_ms`（发出 SIGKILL 的时刻）`, docker_call_ms, elapsed_ms`；Leader 时另含 `resolved_by, verified, raft{leader_id, term}` |
| `POST /api/v1/chaos/restart` | `{"target":"meta-1"}` / `{"target":"all"}`，可选 `wait_timeout_s` | `ready, ready_ms, status, previous_status`；`all` 时 `results[]` |
| `POST /api/v1/chaos/delay` | `{"target":"kv-s1-r","delay_ms":150,"loss_pct":0}`，可选 `jitter_ms` | `method: exec/sidecar, command, cleared` |
| `GET /api/v1/chaos/leader` | — | 当前 Leader 的 `node_id, term, source, verified`（扩展，便于脚本与排查） |
| `GET /api/v1/chaos/events?limit=100` | — | 最近 500 次演练操作（时间戳、目标、成败、耗时） |

另外支持别名目标 `kv-primary:shard-1`、`vec-primary:shard-1`、`kv-replica:shard-2` 等（扩展），经 Gateway 拓扑解析为当前主/从节点，故障切换后依然指向正确的容器。

### 设计要点

- **只碰本项目容器**：目标名必须匹配 `[A-Za-z0-9][A-Za-z0-9_.-]*`，再拼上 `CONTAINER_PREFIX`；Docker 的 name 过滤是子串匹配，所以代码里再做一次前缀校验；如果 Agent 运行在 compose 中，还要求目标与自身属于同一 compose 项目。Agent 自身（`chaos-agent`）不可被 kill / 注入延迟。在多人共用的服务器上也不会误伤别人的容器。
- **raft-leader 双重确认**：按契约先读 Gateway 的 `cluster/status`；该视图最多滞后 1 秒，因此再请求该节点自己的 `http://meta-x:5100/health` 确认仍是 `LEADER`。不一致（或 Gateway 不可用）时直接询问 3 个 Meta 节点，取 Term 最高的 Leader；找不到则返回 409，不会误杀 Follower。
- **延迟注入适配所有镜像**：meta-raft 与 kv-shard 镜像自带 `tc`，直接 `docker exec`（root + privileged）执行；vector-shard、embedder、gateway 镜像没有 `tc` 且以非 root 运行，Agent 会启动一个一次性辅助容器（复用本镜像）加入目标容器的网络命名空间（`--network container:<id> --cap-add NET_ADMIN`）执行同一条命令，**不需要修改任何队友的镜像**。缺少 `tc` 的报错绝不会被当成“已清除”。
- **延迟状态如实上报**：规则存在于容器网络命名空间里，容器停止或重启后自然失效；Agent 记录注入时容器的 `StartedAt`，发现容器被重启（包括在 Agent 之外 `docker compose restart`）就不再上报旧延迟。
- **restart 等待上线**：已退出的容器 `start`，运行中的 `restart`，暂停的 `unpause`；随后轮询 Docker 状态与该服务的 `/health`（端口取自 AGENTS.md 端口表），默认最多等 12 秒（前端超时 15 秒），超时返回 `ready:false` 而不是报错。`all` 先按 Meta → Embedder → KV/Vector → Gateway → Web 的顺序启动，再并行等待。
- **耗时戳取发出 SIGKILL 的时刻**：Docker 的 kill 调用要等容器拆除完才返回（实测约 0.4 s），进程本身在信号送达后即退出；若在调用返回后取时间，RTO 会被少算约 0.4 s。因此 `killed_at_ms` 在调用前取，另返回 `docker_call_ms` 供参考。
- **不崩溃**：Docker socket 不可用时 `/health` 仍返回 200（`docker: unavailable`），其余接口返回 503；所有错误统一为 `{"ok": false, "error": "...", "detail": "..."}`，正好被前端的 `data.error || data.detail` 读取。

### 环境变量

| 变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `HTTP_ADDR` | `0.0.0.0:8090` | 监听地址（compose 已设置） |
| `GATEWAY_URL` | `http://gateway:8080` | 查询集群状态（compose 已设置） |
| `CONTAINER_PREFIX` | `veckv-` | 可操作容器的名字前缀（compose 已设置） |
| `META_HTTP_ADDRS` | `meta-1:5100,meta-2:5100,meta-3:5100` | 直接确认 Leader 用 |
| `NETEM_INTERFACE` / `NETEM_MODE` | `eth0` / `auto` | `auto`=先 exec 后辅助容器；可强制 `exec` 或 `sidecar` |
| `NETEM_HELPER_IMAGE` | 自身镜像 | 辅助容器镜像（需含 `tc`） |
| `PROTECTED_TARGETS` | `chaos-agent` | 禁止 kill/延迟的目标 |
| `RESTART_WAIT_S` / `HTTP_TIMEOUT_S` | `12` / `1.5` | restart 等待上线时长 / 对 Gateway、Meta 的超时 |

## 自测

```bash
cd infra/chaos-agent
./scripts/test.sh --docker        # 26 个单元测试（无需 Docker 守护进程以外的任何服务）
./scripts/smoke_docker.sh         # 真实 Docker：列表、kill、restart、exec 与辅助容器两种 netem（用 curl 测到延迟真实生效）
docker build -t veckv-chaos-agent .
```

联调：`docker compose up -d` 后，`curl localhost:8090/api/v1/chaos/leader`；完整的自动化容错验收见 [`bench-chaos/run_chaos_suite.py`](../../bench-chaos/README.md)。
