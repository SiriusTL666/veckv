"""Pass/fail criteria and the Markdown report of the chaos acceptance suite."""

from __future__ import annotations

import statistics
from typing import Any


def _ms(value: float | None) -> str:
    return "—" if value is None else f"{value:,.0f}"


def _pct(value: float | None) -> str:
    return "—" if value is None else f"{value:.2%}"


def verdicts(report: dict[str, Any]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    scenarios = report.get("scenarios", {})
    if "1" in scenarios:
        s = scenarios["1"]
        rto = s["election_rto_ms"]
        ok = bool(rto) and s["markers_lost"] == 0 and s["topology_unchanged"] and s["all_rejoined"]
        out["1"] = {"pass": ok, "summary": (
            f"{len(rto)}/{len(s['rounds'])} 次选出新 Leader，选主 RTO 平均 {statistics.mean(rto):.0f} ms、"
            f"最大 {max(rto):.0f} ms；元数据丢失 {s['markers_lost']} 条；路由表{'不变' if s['topology_unchanged'] else '发生变化'}")}
    if "2" in scenarios:
        s = scenarios["2"]
        search = s["search"]
        recall = search["recall_vs_baseline"]
        ok = (search["after_kill"]["success_rate"] or 0) >= 0.99 and all(v is not None for v in s["promotion_ms"].values()) \
            and s["write_rto_ms"] is not None and (recall is None or recall >= 0.9) and s["write"]["misrouted"] == 0
        out["2"] = {"pass": ok, "summary": (
            f"故障后检索成功率 {_pct(search['after_kill']['success_rate'])}，failover 轨迹 {search['failover_traces']} 次，"
            f"与故障前 Top-10 一致率 {recall if recall is not None else '—'}；副本晋升后写入在 {_ms(s['write_rto_ms'])} ms 恢复")}
    if "3" in scenarios:
        s = scenarios["3"]
        c = s["consistency"]
        missing = sum(len(v) for layer in ("kv", "vec") for v in c[layer]["acked_missing"].values())
        ok = s["catch_up"]["caught_up"] and c["kv"]["wal_identical"] and c["vec"]["wal_identical"] \
            and missing == 0 and not c["kv"]["acked_mismatch"]
        kv_seq = "/".join(str(n["last_seq"]) for n in s["catch_up"]["kv"])
        vec_seq = "/".join(str(n["last_seq"]) for n in s["catch_up"]["vec"])
        out["3"] = {"pass": ok, "summary": (
            f"{'已追平' if s['catch_up']['caught_up'] else '未追平'}（{s['catch_up']['seconds']} s）；"
            f"KV last_seq {kv_seq}、WAL 逐条{'一致' if c['kv']['wal_identical'] else '不一致'}；"
            f"向量 last_seq {vec_seq}、WAL 逐条{'一致' if c['vec']['wal_identical'] else '不一致'}；"
            f"{s['acked_writes']} 条已确认写入缺失 {missing} 条")}
    if "4" in scenarios:
        s = scenarios["4"]
        ok = s["sync_delta_ms"] >= 0.8 * s["delay_ms"] and abs(s["async_delta_ms"]) < 0.3 * s["delay_ms"]
        out["4"] = {"pass": ok, "summary": (
            f"注入 {s['delay_ms']:g} ms 后 SYNC 平均写延迟 +{s['sync_delta_ms']:.1f} ms，"
            f"ASYNC {s['async_delta_ms']:+.1f} ms")}
    return out


def chaos_markdown(report: dict[str, Any]) -> str:
    lines = ["# VecKV 自动化 Chaos 容错验收报告", "",
             f"- 运行编号：`{report['run_id']}`，开始 {report['started']}，结束 {report.get('finished', '—')}",
             f"- Gateway：`{report['gateway']}`，Chaos Agent：`{report['chaos']}`"]
    cluster = report.get("cluster")
    if cluster:
        lines.append(f"- 集群：{cluster['shards']} 分片 × 2 副本，文档 {cluster['docs']} 条，"
                     f"复制模式 {cluster['config']['replication_mode']}，索引 {cluster['config']['index_type']}")
    if report.get("error"):
        lines += ["", f"> **执行中止**：{report['error']}"]
    names = {"1": "连续杀 Raft Leader", "2": "杀 shard-1 主节点期间检索不中断",
             "3": "故障期间写入 → 重启追平 → 主从逐条比对", "4": "副本注入网络延迟：SYNC vs ASYNC"}
    lines += ["", "## 结论总览", "", "| 场景 | 内容 | 结论 | 关键结果 |", "| :---: | :--- | :---: | :--- |"]
    for key, verdict in report.get("verdicts", {}).items():
        lines.append(f"| {key} | {names[key]} | {'✅ 通过' if verdict['pass'] else '❌ 未通过'} | {verdict['summary']} |")
    scenarios = report.get("scenarios", {})

    if "1" in scenarios:
        s = scenarios["1"]
        lines += ["", "## 场景 1：连续杀 Raft Leader", "",
                  "做法：每轮先经 gRPC `MetaPut` 写入一个标记键，然后调用 `POST /api/v1/chaos/kill {\"target\":\"raft-leader\"}`，"
                  "以 20 ms 间隔轮询 3 个 Meta 节点的 `/health`，记录出现更高 Term 新 Leader 的时刻（选主 RTO）与第一次 `MetaPut` "
                  "成功提交的时刻；随后经新 Leader 的线性一致读 `MetaGet` 校验此前全部标记键，并比对路由表；最后重启旧主并等待其以 "
                  "Follower 身份重新加入。", "",
                  "| 轮次 | 被杀节点 | 旧 Term | 新 Leader | 新 Term | 选主 RTO (ms) | 首次提交 (ms) | 标记键校验 | 路由表 | 旧主重新加入 (s) |",
                  "| :---: | :---: | :---: | :---: | :---: | ---: | ---: | :---: | :---: | ---: |"]
        for r in s["rounds"]:
            lines.append(f"| {r['round']} | {r['killed']} | {r['old_term']} | {r['new_leader']} | {r['new_term']} | "
                         f"{_ms(r['election_rto_ms'])} | {_ms(r['write_rto_ms'])} | "
                         f"{r['markers_checked'] - len(r['markers_lost'])}/{r['markers_checked']} | "
                         f"{'不变' if r['topology_unchanged'] else '变化'} | {r['rejoin_s'] if r['rejoin_s'] is not None else '—'} |")
        rto = s["election_rto_ms"]
        writes = [w for w in s["write_rto_ms"] if w is not None]
        lines += ["", f"选主 RTO：平均 {statistics.mean(rto):.0f} ms，中位数 {statistics.median(rto):.0f} ms，"
                      f"最大 {max(rto):.0f} ms" + (f"；首次提交平均 {statistics.mean(writes):.0f} ms。" if writes else "。")]

    if "2" in scenarios:
        s = scenarios["2"]
        search, write = s["search"], s["write"]
        lines += ["", "## 场景 2：杀 shard-1 主节点期间检索不中断", "",
                  f"做法：8 个并发检索 + 4 个并发写入（写入的 doc_id 全部路由到 {s['shard']}）持续运行，"
                  f"第 {s['t_kill_s']:.1f} s 同时 kill `{s['killed'][0]}` 与 `{s['killed'][1]}`；以 100 ms 间隔读取 Meta 路由表。", "",
                  "| 指标 | 结果 |", "| :--- | :--- |",
                  f"| 租约超时摘除 | " + "，".join(f"{n} {_ms(v)} ms" for n, v in s["lease_expiry_ms"].items()) + " |",
                  f"| 副本晋升为 PRIMARY | " + "，".join(f"{n} {_ms(v)} ms" for n, v in s["promotion_ms"].items()) + " |",
                  f"| 写入恢复（写入 RTO） | {_ms(s['write_rto_ms'])} ms |",
                  f"| 检索成功率：全程 / 故障后 / 故障窗口 | {_pct(search['all']['success_rate'])} / "
                  f"{_pct(search['after_kill']['success_rate'])} / {_pct(search['fault_window']['success_rate'])} |",
                  f"| 检索请求数（故障后） | {search['after_kill']['requests']} |",
                  f"| 带 `failover: true` 的检索 | {search['failover_traces']} |",
                  f"| 故障期间 Top-10 与故障前一致率 | {search['recall_vs_baseline'] if search['recall_vs_baseline'] is not None else '—'}"
                  f"（{search['recall_samples']} 次采样） |",
                  f"| 检索延迟 P99：全程 / 故障窗口 | {_ms(search['all']['p99'])} / {_ms(search['fault_window']['p99_ms'])} ms |",
                  f"| 写入：已确认 / 故障后成功率 | {write['acked']} / {_pct(write['after_kill']['success_rate'])} |"]
        for label, errors in (("写入", write.get("errors_after_kill")), ("检索", search.get("errors_after_kill"))):
            if errors:
                lines.append("")
                lines.append(f"故障后{label}失败的主要错误（Gateway 返回）：" + "；".join(f"`{e or '空'}` × {n}" for e, n in errors))

    if "3" in scenarios:
        s = scenarios["3"]
        c, catch = s["consistency"], s["catch_up"]
        lines += ["", "## 场景 3：重启追平与主从逐条比对", "",
                  "做法：场景 2 的故障期间写入持续进行；重启被杀节点后，它们以 REPLICA 身份重新注册并通过 `SyncFromSeq` 追平。"
                  "随后经 gRPC 直连两侧节点：比较 `GetStats.last_seq`，用 `SyncFromSeq(from_seq=0)` 拉取完整 WAL 逐条比对"
                  "（KV 比较 seq/op/doc_id/正文/元数据，向量比较 seq/op/doc_id/向量摘要），并用 `BatchGet` 核对每一条已确认写入。", "",
                  f"追平：{'是' if catch['caught_up'] else '否'}，等待 {catch['seconds']} s。", "",
                  "| 层 | 节点（新主 / 旧主） | last_seq | 文档/向量数 | WAL 条目数 | WAL 逐条一致 | 已确认写入缺失 |",
                  "| :---: | :--- | :--- | :--- | :--- | :---: | :--- |"]
        for layer, stats_key, count_key in (("kv", "kv", "doc_count"), ("vec", "vec", "vector_count")):
            nodes = c[layer]["nodes"]
            stats = catch[stats_key]
            missing = "，".join(f"{n}: {len(v)}" for n, v in c[layer]["acked_missing"].items())
            lines.append(f"| {'KV' if layer == 'kv' else '向量'} | {' / '.join(nodes)} | "
                         f"{' / '.join(str(x['last_seq']) for x in stats)} | {' / '.join(str(x[count_key]) for x in stats)} | "
                         f"{' / '.join(map(str, c[layer]['wal_entries']))} | {'是' if c[layer]['wal_identical'] else '否'} | {missing} |")
        for layer in ("kv", "vec"):
            if c[layer]["first_diff"]:
                lines.append(f"\n{'KV' if layer == 'kv' else '向量'} WAL 第一处差异：`{c[layer]['first_diff']}`")
        if c["kv"]["acked_mismatch"]:
            lines.append(f"\nKV 两侧内容不一致的已确认文档：{len(c['kv']['acked_mismatch'])} 条，例如 `{c['kv']['acked_mismatch'][:3]}`")

    if "4" in scenarios:
        s = scenarios["4"]
        lines += ["", f"## 场景 4：副本注入 {s['delay_ms']:g} ms 网络延迟，SYNC vs ASYNC", "",
                  f"做法：经 `POST /api/v1/chaos/delay` 对全部副本（{', '.join(s['targets'])}）注入 `tc netem delay`，"
                  f"每种情形以 {s['concurrency']} 并发写入 {s['writes_per_case']} 条（请求级 `replication_mode`）。", "",
                  "| 情形 | 模式 | 平均 (ms) | P50 | P99 | 吞吐 (写/s) | 成功率 | replicated=true 比例 |",
                  "| :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
        delayed = f"+{s['delay_ms']:g} ms"
        for key, row in s["results"].items():
            label, mode = key.split("/")
            lines.append(f"| {'无延迟' if label == 'baseline' else delayed} | {mode} | {row['mean']:.1f} | "
                         f"{row['p50']:.1f} | {row['p99']:.1f} | {row['throughput_rps']:.1f} | {_pct(row['success_rate'])} | "
                         f"{_pct(row['replicated_ratio'])} |")
        lines += ["", f"SYNC 平均写延迟变化 {s['sync_delta_ms']:+.1f} ms，ASYNC 变化 {s['async_delta_ms']:+.1f} ms："
                      "同步复制必须等副本确认，延迟随副本网络时延上升；异步复制本地提交即返回，代价是 `replicated=false`、"
                      "主节点宕机时可能丢失尚未复制的写入（第 7 章一致性与性能权衡）。"]
    return "\n".join(lines) + "\n"


# ============================== benchmark report ==============================
def benchmark_markdown(raws: dict[str, Any], env: dict[str, Any], charts: dict[str, str], font: str) -> str:
    lines = ["# VecKV 性能压测报告（图表的数据表）", "",
             f"- 环境：Docker {env.get('docker', '?')}（{env.get('os', '?')}），{env.get('cpus')} 核，"
             f"{env.get('mem_gb', '?')} GB 内存，全部容器同机部署；生成日期 {env.get('date')}；图表字体 {font}",
             "- 每张图都由 `python run_benchmarks.py` 自动生成（300 DPI），原始数据在 `results/raw/bench_*.json`，"
             "可用 `--replot` 重画。下表即图中的全部数值。", ""]
    if "scalability" in raws:
        s = raws["scalability"]
        lines += [f"## 图 1 水平扩展性（`{charts['scalability']}`）", "",
                  f"做法：每种分片数都 `docker compose down -v` 后重建全新集群（每分片 1 主 1 从、SYNC 复制），"
                  f"按累计规模 {', '.join(map(str, s['stages']))} 篇分批导入真实语料；每个规模点用 {s['concurrency']} 并发闭环"
                  f"压测 `POST /api/v1/search`（HNSW、Top-{s['top_k']}、{s['queries']} 条查询轮换）{s['duration_s']:g} 秒。", "",
                  "| 分片数 | 文档规模 | 检索 QPS | P50 (ms) | P99 (ms) | 成功率 | 本批写入 (docs/s) | 平均耗时拆解：客户端 / Gateway / 向量化 / 最慢分片 (ms) |",
                  "| :---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |"]
        for shards, cfg in sorted(s["configs"].items(), key=lambda kv: int(kv[0])):
            for row in cfg["stages"]:
                q, b = row["search"], row.get("breakdown") or {}
                split = (f"{b['client_ms']:.1f} / {b['gateway_ms']:.1f} / {b['embed_ms']:.1f} / {b['shard_ms']:.2f}" if b else "—")
                lines.append(f"| {shards} | {row['docs']:,} | {q['throughput_rps']:,.1f} | {q['p50']:.1f} | {q['p99']:.1f} | "
                             f"{_pct(q['success_rate'])} | {row['write_docs_per_s']:,.1f} | {split} |")
        lines += ["", "下表“数据面”一列：用同一套一致性哈希路由与 KV+向量双写（SYNC）、Scatter-Gather + BatchGet，"
                      "以预计算向量直连各分片主节点（绕过单实例 Embedder），衡量分片存储层本身；“Embedder”为单独对向量化服务做同样并发压测。", "",
                  "| 分片数 | 经 Gateway 写入 (docs/s) | 数据面写入 (docs/s) | 数据面写入 P99 (ms) | 数据面检索 QPS | 数据面检索 P99 (ms) | Embedder 单独：查询 / 文档 (次/s) |",
                  "| :---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
        for k, v in sorted(s["configs"].items(), key=lambda kv: int(kv[0])):
            plane, embed, embed_docs = v.get("dataplane"), v.get("embedder"), v.get("embedder_docs")
            if plane and embed:
                docs_rate = f"{embed_docs['throughput_rps']:,.1f}" if embed_docs else "—"
                lines.append(f"| {k} | {v['write_docs_per_s']:,.1f} | {plane['write']['throughput_rps']:,.1f} | {plane['write']['p99']:.1f} | "
                             f"{plane['search']['throughput_rps']:,.1f} | {plane['search']['p99']:.1f} | {embed['throughput_rps']:,.1f} / {docs_rate} |")
            else:
                lines.append(f"| {k} | {v['write_docs_per_s']:,.1f} | — | — | — | — | — |")
    if "consistency" in raws:
        s = raws["consistency"]
        lines += ["", f"## 图 2 一致性与性能权衡（`{charts['consistency']}`）", "",
                  f"做法：经 chaos-agent 对全部副本注入 `tc netem` 单向延迟（{', '.join(f'{d:g}' for d in s['delays'])} ms），"
                  f"每种情形以 {s['concurrency']} 并发写入 {s['writes']} 篇文档，请求级 `replication_mode` 分别为 SYNC 与 ASYNC。", "",
                  "| 注入延迟 (ms) | 模式 | 写吞吐 (写/s) | 平均 (ms) | P50 | P99 | 成功率 | replicated=true |",
                  "| ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
        for i, delay in enumerate(s["delays"]):
            for mode in ("SYNC", "ASYNC"):
                r = s["rows"][mode][i]
                lines.append(f"| {delay:g} | {mode} | {r['throughput_rps']:.1f} | {r['mean']:.1f} | {r['p50']:.1f} | {r['p99']:.1f} | "
                             f"{_pct(r['success_rate'])} | {_pct(r['replicated_ratio'])} |")
    if "index" in raws:
        s = raws["index"]
        e = s["engine"]
        lines += ["", f"## 图 3 索引精度与速度权衡（`{charts['index']}`）", "",
                  f"做法（左、中）：用成员 4 的向量分片镜像单独起一个无副本的分片（数据目录挂 tmpfs，排除磁盘干扰），"
                  f"写入语料句子的真实嵌入（共 {s['chunks_available']} 条可用句子），在每个规模点用 {e['queries']} 条留出句子"
                  f"作查询，取服务端返回的 `latency_ms`；Recall@10 以同一引擎的 FLAT 结果为真值。", "",
                  "| 向量数 | FLAT P50 (ms) | FLAT P99 | HNSW P50 (ms) | HNSW P99 | HNSW Recall@10 |",
                  "| ---: | ---: | ---: | ---: | ---: | ---: |"]
        for i, size in enumerate(e["sizes"]):
            lines.append(f"| {size:,} | {e['FLAT'][i]['p50']:.3f} | {e['FLAT'][i]['p99']:.3f} | {e['HNSW'][i]['p50']:.3f} | "
                         f"{e['HNSW'][i]['p99']:.3f} | {e['recall'][i]:.2%} |")
        x = s["e2e"]
        lines += ["", f"做法（右）：在 {x['docs']} 篇文档的默认 2 分片集群上，{x['queries']} 条查询分别指定 `index_type` 为 FLAT 与 HNSW 经 Gateway 检索。", "",
                  "| 索引 | 端到端 P50 (ms) | 端到端 P99 | 最慢分片检索 P50 (ms) | Recall@10 |", "| :---: | ---: | ---: | ---: | ---: |",
                  f"| FLAT | {x['FLAT']['p50']:.1f} | {x['FLAT']['p99']:.1f} | {x['FLAT_shard']['p50']:.3f} | 100%（真值） |",
                  f"| HNSW | {x['HNSW']['p50']:.1f} | {x['HNSW']['p99']:.1f} | {x['HNSW_shard']['p50']:.3f} | {x['recall']:.2%} |"]
    if "failover" in raws:
        s = raws["failover"]
        lines += ["", f"## 图 4 容错恢复耗时（`{charts['failover']}`）", "",
                  "| 轮次 | 被杀 Leader | 新 Leader | 选主 RTO (ms) | 首次提交 (ms) | 元数据丢失 |", "| :---: | :---: | :---: | ---: | ---: | :---: |"]
        for r in s["raft"]:
            lines.append(f"| {r['round']} | {r['killed']} | {r['new_leader']} | {_ms(r['election_rto_ms'])} | {_ms(r['write_rto_ms'])} | "
                         f"{len(r['markers_lost'])}/{r['markers_checked']} |")
        rto = [r["election_rto_ms"] for r in s["raft"]]
        lines += ["", f"选主 RTO 平均 {statistics.mean(rto):.0f} ms、中位 {statistics.median(rto):.0f} ms、最大 {max(rto):.0f} ms。", "",
                  "| 轮次 | 分片 | 被杀节点 | KV 晋升 (ms) | 向量晋升 (ms) | 写入恢复 (ms) | 故障后检索成功率 | failover 检索数 |",
                  "| :---: | :---: | :--- | ---: | ---: | ---: | ---: | ---: |"]
        for i, r in enumerate(s["shards"], 1):
            lines.append(f"| {i} | {r['shard']} | {', '.join(r['killed'])} | {_ms(r['promotion_ms'][r['promoted'][0]])} | "
                         f"{_ms(r['promotion_ms'][r['promoted'][1]])} | {_ms(r['write_rto_ms'])} | "
                         f"{_pct(r['search']['after_kill']['success_rate'])} | {r['search']['failover_traces']} |")
        lines += ["", "说明：Raft 选主由 300–600 ms 随机选举超时决定；数据节点主备切换受 5 s 租约 TTL 约束（租约到期后由 Leader "
                      "经 Raft 提交摘除并晋升最高 last_seq 的副本）。检索在租约到期前就会因为主节点不可达而自动改走副本，所以不中断。"
                      "写入恢复列为“故障后第一次成功写入”的时刻，与演练中何时重启旧主有关，详见 chaos_report.md 场景 2 的分析。"]
    return "\n".join(lines) + "\n"
