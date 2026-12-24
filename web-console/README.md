# 成员 5：可视化运维大屏 + 检索业务台 (`web-console`)

- **锁定技术栈**：TypeScript + React 18 + Vite + Tailwind CSS + ECharts（打包后由 Nginx 提供静态服务，内部端口 `:80`，宿主机 `:3000`）
- **调用后端**：
  - Gateway (`VITE_GATEWAY_URL`, 默认 `http://localhost:8080`) — 见 [AGENTS.md](../../AGENTS.md) 第 3 节
  - Chaos Agent (`VITE_CHAOS_URL`, 默认 `http://localhost:8090`) — 见 [AGENTS.md](../../AGENTS.md) 第 4 节

## 核心交付要求（针对腾讯会议线上验收优化视觉冲击力）

设计一套现代暗色科技风格单页应用，包含 **2 个核心 Tab（或分屏视图）**：

### Tab 1：集群实时拓扑与故障演练大屏（答辩最吸睛）
1. **实时集群拓扑图（每秒刷新 `/api/v1/cluster/status`）**：
   - 清晰分三层展示：**Raft 控制面（`meta-1/2/3`，高亮 Leader 皇冠标识、Term 任期、CommitIndex）** → **Gateway 协调器** → **数据分片层（Shard-1 / Shard-2 的 KV 与 Vector 主从节点状态、`doc_count/vector_count`、`last_seq`）**；
   - 节点存活显示绿色脉冲，宕机立刻变红闪烁，发生主从切换/Failover 时弹窗提示并写入右侧**实时事件时间线日志**。
2. **一键故障演练控制台（调 `chaos-agent` 接口）**：
   - 快捷按钮：**「一键杀 Raft Leader」**、**「杀 Shard-1 KV 主节点」**、**「杀 Shard-1 向量主节点」**、**「全部恢复上线」**；
   - 任意单节点支持单独点击 Kill / Restart / 注入网络延迟（如 150ms）；
   - 顶部一键切换开关：**复制模式 `SYNC 强一致 / ASYNC 最终一致`**、**默认索引 `HNSW / FLAT`**（调 `POST /api/v1/cluster/config`）。
3. **实时性能监控图表（ECharts）**：
   - 实时 QPS 折线图 + 平均/P99 延迟双折线图（配合压测脚本跑起来，杀节点时曲线波动与秒级恢复一目了然）。

### Tab 2：语义 + KV 混合检索业务台
1. **文档写入与精确 KV 查询**：支持录入单条文档（含 JSON 元数据标签）、按 `doc_id` 精确查/删（可切 `STRONG / EVENTUAL` 读模式）。
2. **自然语言混合检索**：输入中文/英文查询 + 添加元数据过滤条件（如 `year >= 2024`、`category = raft`）+ 选 `HNSW / FLAT` → 展示 Top-K 命中结果、相似度分数条、以及**本次检索链路追踪条（Embed 耗时 + 各分片命中节点 + 是否触发 Failover）**。
3. **独立自测**：支持 Mock 数据模式，不启动后端也能本地预览全部界面和交互。
