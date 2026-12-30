# 演示数据集（`corpus.jsonl` · `queries.json`）

`corpus.jsonl` 共 **1852 篇真实文档**（中文 691 / 英文 1161，约 2.4 MB），每行一个可以直接 `POST /api/v1/docs` 的对象：

```json
{"doc_id": "zhwiki-6001111-03",
 "text": "Raft（领袖选举）：在起始算法或领袖死机、断线的时候，就需要选举出新的领袖……",
 "metadata": {"author": "维基百科贡献者", "year": 2026, "category": "raft", "chapter": 7,
              "chapter_name": "第7章 一致性与复制", "title": "Raft", "section": "领袖选举", "lang": "zh",
              "source": "Wikipedia", "url": "https://zh.wikipedia.org/wiki/Raft", "license": "CC BY-SA 4.0"}}
```

## 来源与许可

| 语言 | 来源 | 数量 | 说明 | 许可 |
| :---: | :--- | ---: | :--- | :--- |
| 英文 | arXiv 论文摘要 | 1161 | 按 27 组课程主题检索（Raft、Paxos、拜占庭容错、复制、一致性、2PC、KV 存储、ANN/HNSW、一致性哈希、时钟、选举、互斥、死锁、故障检测与脑裂、恢复、负载均衡、调度、RPC、消息队列、Gossip、分布式文件系统、MapReduce、微服务、分片、云计算），`text` = 标题 + 摘要；1998–2026 年，1020 位不同第一作者 | arXiv 元数据 CC0 1.0 |
| 中文 | 中文维基百科条目段落 | 691 | 86 个课程相关条目（简体），按章节切分为 60–600 字段落，`text` 前缀“条目（章节）：” | CC BY-SA 4.0，`url` 字段指向原条目 |

`metadata.author`：arXiv 为第一作者（多作者时加 “et al.”），维基百科为“维基百科贡献者”；`year`：arXiv 为首次提交年份，维基百科为抓取时最近修订年份。

## 元数据与课程章节

`category` 是检索主题，`chapter` 是它对应的课程章节（整数，便于 `gte/lte` 过滤），映射写在 `build_dataset.py` 的 `CATEGORY_CHAPTER`：

| chapter | 章节 | 文档数 | category |
| :---: | :--- | ---: | :--- |
| 1 | 概述 | 118 | overview, cloud |
| 2 | 体系结构 | 425 | architecture, p2p, microservices, mapreduce, dfs, storage, vector-search |
| 3 | 进程 | 196 | process, virtualization, scheduling, load-balancing |
| 4 | 通信 | 178 | rpc, messaging, gossip |
| 5 | 命名 | 138 | naming, dht, consistent-hashing, sharding |
| 6 | 同步 | 241 | clock, election, mutex, deadlock |
| 7 | 一致性与复制 | 273 | consistency, replication, raft, paxos, consensus |
| 8 | 容错 | 283 | fault-tolerance, byzantine, transaction, recovery |

过滤示例（`POST /api/v1/search` 的 `filter`）：`[{"field":"lang","op":"eq","value":"zh"}]`、`[{"field":"year","op":"gte","value":"2024"}]`、`[{"field":"chapter","op":"eq","value":"7"}]`、`[{"field":"category","op":"eq","value":"raft"}]`。

## `queries.json`

66 条课程问题（中文 40 / 英文 26），标注预期主题；`demo: true` 的 7 条用于答辩演示（部分带过滤条件）。`run_benchmarks.py` 的 Recall@10 评测用这些问题加上 150 个按固定种子抽样的文档标题。

## 重新生成

```bash
python build_dataset.py --proxy http://127.0.0.1:7897   # 只用标准库；中国大陆访问维基百科需要代理
```

脚本遵守 arXiv API 每 3 秒一次请求的约定，对维基百科使用带联系方式的 User-Agent、1.5 s 间隔和 Retry-After 退避，原始响应缓存在 `~/.cache/veckv-dataset`。导入集群不需要联网：`python ../seed_dataset.py`。
