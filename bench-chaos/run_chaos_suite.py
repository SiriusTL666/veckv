"""自动化 Chaos 容错验收：依次执行 4 大场景并输出 results/chaos_report.{json,md}。

  场景 1  连续 N 次（默认 5）杀 Raft Leader：测量每次选主耗时（RTO），校验 Meta-KV 元数据零丢失、路由表不变
  场景 2  同时杀 shard-1 的 KV 主与向量主：持续检索不中断（成功率 / failover 标记 / 结果与故障前一致）
  场景 3  故障期间持续写入 → 重启被杀节点 → 等待追平 → 逐条比对主从 WAL 与 last_seq，核对已确认写入零丢失
  场景 4  向所有副本注入 100ms 网络延迟：对比 SYNC 与 ASYNC 写延迟变化

前置：集群与 chaos-agent 已启动且已导入数据（python seed_dataset.py）。
    python run_chaos_suite.py                    # 全部场景
    python run_chaos_suite.py --only 1,4 --rounds 3
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any

from veckv_bench import drills
from veckv_bench.client import Api
from veckv_bench.cluster import wait_ready
from veckv_bench.config import RESULTS_DIR, Endpoints
from veckv_bench.dataset import load_corpus, load_queries
from veckv_bench.drills import Ctx, log
from veckv_bench.nodes import Nodes
from veckv_bench.report import chaos_markdown, verdicts


async def scenario_1(ctx: Ctx, rounds: int) -> dict[str, Any]:
    log(f"场景 1：连续 {rounds} 次杀 Raft Leader")
    markers: dict[str, bytes] = {}
    results = [await drills.raft_round(ctx, i, markers) for i in range(rounds)]
    rto = [r["election_rto_ms"] for r in results]
    return {"rounds": results, "election_rto_ms": rto,
            "write_rto_ms": [r["write_rto_ms"] for r in results],
            "markers_lost": sum(len(r["markers_lost"]) for r in results),
            "topology_unchanged": all(r["topology_unchanged"] for r in results),
            "all_rejoined": all(r["rejoin_s"] is not None for r in results)}


async def scenario_4(ctx: Ctx, delay_ms: float, writes: int, concurrency: int) -> dict[str, Any]:
    log(f"场景 4：副本注入 {delay_ms:g}ms 延迟，对比 SYNC / ASYNC 写延迟")
    rows: dict[str, dict[str, Any]] = {}
    for label, delay in (("baseline", 0.0), ("delayed", delay_ms)):
        targets = await drills.set_replica_delay(ctx, delay) if delay else []
        try:
            for mode in ("SYNC", "ASYNC"):
                result = await drills.write_latency(ctx, mode, writes, concurrency, f"d{int(delay)}")
                result.pop("latencies_ms")
                rows[f"{label}/{mode}"] = result
                log(f"  {label:<8} {mode:<5} 平均 {result['mean']:.1f} ms  P50 {result['p50']:.1f}  "
                    f"P99 {result['p99']:.1f}  吞吐 {result['throughput_rps']:.1f}/s  replicated={result['replicated_ratio']:.0%}")
        finally:
            if targets:
                await drills.set_replica_delay(ctx, 0)
    return {"delay_ms": delay_ms, "targets": targets, "writes_per_case": writes, "concurrency": concurrency,
            "results": rows,
            "sync_delta_ms": rows["delayed/SYNC"]["mean"] - rows["baseline/SYNC"]["mean"],
            "async_delta_ms": rows["delayed/ASYNC"]["mean"] - rows["baseline/ASYNC"]["mean"]}


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--gateway")
    parser.add_argument("--chaos")
    parser.add_argument("--only", default="1,2,3,4", help="要执行的场景编号（2 与 3 共用一次故障）")
    parser.add_argument("--rounds", type=int, default=5, help="场景 1 杀 Leader 次数")
    parser.add_argument("--delay-ms", type=float, default=100)
    parser.add_argument("--writes", type=int, default=200, help="场景 4 每种情形写入条数")
    parser.add_argument("--keep-data", action="store_true", help="保留测试写入的文档（默认结束后删除）")
    parser.add_argument("--out", type=Path, default=RESULTS_DIR)
    args = parser.parse_args()
    selected = {int(x) for x in args.only.split(",") if x.strip()}

    endpoints = Endpoints.from_env(args.gateway, args.chaos)
    api = Api(endpoints.gateway, endpoints.chaos, timeout=15)
    ctx = Ctx(api, Nodes(endpoints), endpoints, time.strftime("%m%d%H%M%S"), load_corpus(),
              [q["query"] for q in load_queries()])
    report: dict[str, Any] = {"run_id": ctx.run_id, "started": time.strftime("%Y-%m-%d %H:%M:%S"),
                              "gateway": endpoints.gateway, "chaos": endpoints.chaos, "scenarios": {}}
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "raw").mkdir(exist_ok=True)
    try:
        health = await api.call("GET", endpoints.chaos + "/health")
        if not health.ok:
            raise RuntimeError(f"chaos-agent 不可用：{health.error}")
        status = await wait_ready(api, timeout_s=120)
        report["cluster"] = {"shards": len(status["shards"]),
                             "docs": sum(s["doc_count"] for s in status["shards"]),
                             "config": status["config"]}
        log(f"集群就绪：{report['cluster']}")
        if 1 in selected:
            report["scenarios"]["1"] = await scenario_1(ctx, args.rounds)
            await wait_ready(api, timeout_s=120, quiet=True)
        if selected & {2, 3}:
            log("场景 2+3：shard-1 主节点故障切换、持续写入、重启追平与主从一致性比对")
            failover = await drills.shard_failover(ctx, verify=3 in selected)
            (args.out / "raw" / f"chaos_shard_{ctx.run_id}.json").write_text(
                json.dumps(failover, ensure_ascii=False, indent=1), encoding="utf-8")
            report["scenarios"]["2"] = {k: v for k, v in failover.items() if k not in ("catch_up", "consistency", "timeline")}
            if 3 in selected:
                report["scenarios"]["3"] = {"catch_up": failover["catch_up"], "consistency": failover["consistency"],
                                            "acked_writes": failover["write"]["acked"]}
            await wait_ready(api, timeout_s=120, quiet=True)
        if 4 in selected:
            report["scenarios"]["4"] = await scenario_4(ctx, args.delay_ms, args.writes, concurrency=4)
    except Exception as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        log(f"中止：{report['error']}")
    finally:
        if not args.keep_data and ctx.written:
            log(f"清理 {len(set(ctx.written))} 条测试文档：已删除 {await drills.cleanup(ctx)} 条")
        await api.close()

    report["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
    report["verdicts"] = verdicts(report)
    (args.out / "chaos_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    (args.out / "chaos_report.md").write_text(chaos_markdown(report), encoding="utf-8")
    log(f"报告：{args.out / 'chaos_report.md'}")
    for key, verdict in report["verdicts"].items():
        log(f"  场景 {key}: {'通过' if verdict['pass'] else '未通过'} — {verdict['summary']}")
    return 0 if report["verdicts"] and all(v["pass"] for v in report["verdicts"].values()) and "error" not in report else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
