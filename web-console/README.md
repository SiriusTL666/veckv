# 成员 5：可视化运维大屏 + 检索业务台 (`web-console`)

- **锁定技术栈**：TypeScript + React 18 + Vite + Tailwind CSS + ECharts（打包后由 Nginx 提供静态服务，内部端口 `:80`，宿主机 `:3000`）
- **调用后端**：
  - Gateway (`VITE_GATEWAY_URL`, 默认 `http://localhost:8080`) — 见 [AGENTS.md](../AGENTS.md) 第 3 节
  - Chaos Agent (`VITE_CHAOS_URL`, 默认 `http://localhost:8090`) — 见 [AGENTS.md](../AGENTS.md) 第 4 节

## 独立运行

在 `web-console/` 下使用 Node.js 22.12+ 和 npm。首次安装依赖后无需启动其他服务。

```sh
npm ci
npm run dev
```

浏览器打开 [http://localhost:3000](http://localhost:3000)。右上角标明数据源，默认进入**模拟数据**模式。可点击时钟旁的全屏按钮。点击节点查看详情并操作，点击 QPS 或延迟卡片展开最近一分钟的曲线。

- 模拟模式内置 16 篇中英文文档。故障、复制进度、流量和耗时为本地演示数据。搜索以词语重合与主题匹配模拟排序，不能用于评价真实向量召回率、选举耗时或复制保证。
- 刷新页面或切换数据源会重置演练状态、文档改动和事件。真实模式不会自动回退到模拟数据。故障指令、删除和按指定 ID 覆盖写入均需确认。切换复制模式和索引会直接调用集群配置接口。
- 在线数统计拓扑中的 3 个 Raft 节点、1 个网关和 8 个分片节点。节点管理还可操作 Embedder，不操作 Web 和 Chaos 容器。全部恢复会重启已知离线节点、清除已知延迟，保留选举和晋升后的角色。

## 交互与读数

- 在线节点的短条与拓扑节点一一对应。悬停或聚焦后按左右方向键查看节点，单击打开节点管理。
- 在任一性能曲线上移动指针，三个指标会定位到同一秒。点开趋势后，实线显示最近 60 秒，打开对比开关可叠加前 60 秒的虚线。对比百分比按相隔 60 秒的两个采样点计算，缺测或基数为零时显示「—」。故障和切换用竖虚线标注。
- 在混合检索页按 `Ctrl+K`（macOS 用 `⌘+K`）定位搜索框。用上下方向键选择建议，回车检索，`Esc` 收起建议。最近查询只保留在当前页面内存中。
- 链路追踪按总耗时绘制，分片并发执行。其余耗时为总耗时扣除向量化时间和最慢分片时间后的差值。分片命中条表示返回结果中各分片的占比。

交互参考 Lucian UX/UI Prompt 的 [节点状态条](https://lucianlabs.dev/uxui-prompt/#238)、[同步准星](https://lucianlabs.dev/uxui-prompt/#400)、[选项切换](https://lucianlabs.dev/uxui-prompt/#416) 和 [查询建议](https://lucianlabs.dev/uxui-prompt/#429)。组件已移植到 React，样式和脚本随应用打包，运行时不依赖外部目录。见 [MIT 许可](public/lucian-license.txt)。

## 本地演练

1. 在检索工作台选择示例查询，添加 `year ≥ 2024`，观察返回的文档、元数据和分片耗时。点击命中的 ID 进入精确查询。
2. 在监控页终止 Raft Leader。观察旧节点变红、皇冠迁移、Term 递增和事件记录，然后恢复节点。
3. 终止 Shard-1 向量主节点。等待副本晋升，再做一次相同查询，查看 `vec-s1-r` 的 Failover 标志。模拟模式返回检索页时会自动刷新上次查询。
4. 终止 Shard-1 KV 主节点，等待角色切换。在文档管理中填入示例，将 ID 设为 `doc-001` 并写入。恢复旧节点，观察两侧 Seq 追平。用两种读模式核对正文与服务节点。该文档的分片归属只适用于模拟数据。

## 真实联调

点击右上角的数据源按钮切换到真实集群。也可设置 `VITE_DATA_SOURCE=live` 作为启动默认值。开发时可将变量放在 `.env.local`，修改后重启 Vite。URL 需要从**浏览器**可达，使用服务根地址，客户端自动拼接 `/api/v1`。

- [src/api.ts](src/api.ts) 集中处理 REST 契约以及待联调的嵌套字段。状态和容器每秒轮询，失败自动重试。保留旧拓扑时提示最后同步时间，写操作不会自动重放。
- 预期 `metrics` 中 QPS、平均延迟、P99 和错误率为标量，错误率按 0～1 处理。分片使用 `shard_id`、`doc_count`、`vector_count`、`kv`、`vector`。后两项支持节点数组或 `{primary, replica}` 对象，节点含 `node_id`、`alive`、`role`、`last_seq`。容器接口支持数组或 `{containers: [...]}`，每项含 `name` 或 `node_id`、`status` 和可选的 `delay_ms`。
- 确认 Gateway 和 Chaos 均放行页面来源的 CORS。真实检索的得分、分片轨迹和切流标志直接取自 Gateway。前端轮询给出观测时刻，精确 RTO 以自动化故障测试为准。

## 构建与测试

```sh
npm run check
npm run build
# 浏览器测试使用独立端口 3105，真实模式请求由 Playwright 拦截
npx playwright install chromium
npm run test:e2e
```

安装了 Edge 时可跳过下载 Chromium，在 PowerShell 运行 `$env:PW_CHANNEL="msedge"` 后执行浏览器测试。

```sh
docker build -t veckv-web-console .
docker run --rm -p 3000:80 veckv-web-console
```

Docker 与 Vite 使用同一个宿主机端口，运行前先关闭占用该端口的服务。Nginx 启动时将上述三个环境变量写入 `runtime-config.js`，可通过 `docker run -e` 覆盖。访问 `/` 检查首页，`/health` 返回 JSON。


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
