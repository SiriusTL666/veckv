"""多维度性能压测与自动出图：在 results/ 下生成 4 张 300 DPI 中文图表 + benchmark_report.{md,json}。

  scalability  01_scalability_shards.png        1 / 2 / 4 分片在不同文档规模下的检索 QPS、P99 与写入吞吐
               （会用 docker compose 重建集群：需要 --allow-reset，结束后恢复默认 2 分片并重新导入数据）
  consistency  02_consistency_sync_vs_async.png  副本注入 0–200 ms 延迟时 SYNC / ASYNC 的写吞吐与写延迟
  index        03_index_hnsw_vs_flat.png         独立向量分片 1k–20k 向量的 FLAT/HNSW 延迟与 Recall@10 + 端到端对比
  failover     04_failover_rto.png               多次杀 Raft Leader 与分片主节点的 RTO 分布 + 故障期间成功率曲线

    python run_benchmarks.py --allow-reset            # 全部 4 项
    python run_benchmarks.py --only consistency,index # 只跑部分
    python run_benchmarks.py --replot                 # 仅用 results/raw/ 里已有数据重画图和报告
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import grpc

from veckv_bench import drills, mpload, plotting
from veckv_bench.client import Api
from veckv_bench.cluster import CONTROL, compose, shard_services, wait_ready
from veckv_bench.config import RESULTS_DIR, Endpoints
from veckv_bench.dataplane import routes_from_status
from veckv_bench.dataset import eval_queries, load_corpus, load_queries
from veckv_bench.drills import Ctx, log
from veckv_bench.nodes import Nodes, vector_pb2, vector_pb2_grpc
from veckv_bench.report import benchmark_markdown
from veckv_bench.seeding import write_all
from veckv_bench.stats import recall_at_k, summarize

EXPERIMENTS = ("scalability", "consistency", "index", "failover")
CHARTS = {"scalability": "01_scalability_shards.png", "consistency": "02_consistency_sync_vs_async.png",
          "index": "03_index_hnsw_vs_flat.png", "failover": "04_failover_rto.png"}
BENCH_VEC = "veckvbench-vec"  # throwaway standalone vector shard (outside the chaos agent's veckv- scope)


def environment() -> dict[str, Any]:
    env = {"cpus": os.cpu_count(), "date": time.strftime("%Y-%m-%d")}
    try:
        out = subprocess.run(["docker", "info", "--format", "{{.ServerVersion}}|{{.NCPU}}|{{.MemTotal}}|{{.OperatingSystem}}"],
                             capture_output=True, text=True, timeout=20, check=True).stdout.strip().split("|")
        env.update(docker=out[0], cpus=int(out[1]), mem_gb=round(int(out[2]) / 2**30), os=out[3])
    except Exception:
        pass
    return env


def footnote(env: dict[str, Any]) -> str:
    memory = f"、{env['mem_gb']} GB 内存" if env.get("mem_gb") else ""
    return (f"测试环境：单机 Docker {env.get('docker', '?')}（{env.get('os', '?')}），{env.get('cpus')} 核{memory}；"
            f"全部容器同机部署，绝对值随硬件变化，重点看相对趋势。{env['date']} 由 bench-chaos/run_benchmarks.py 自动生成。")


# ============================== experiments ==============================
async def embed_all(ctx: Ctx, texts: list[str], batch: int = 128, parallel: int = 4) -> list[list[float]]:
    batches = [texts[i:i + batch] for i in range(0, len(texts), batch)]
    vectors: list[list[float]] = []
    for group in range(0, len(batches), parallel):
        for part in await asyncio.gather(*(asyncio.to_thread(ctx.nodes.embed, b) for b in batches[group:group + parallel])):
            vectors += part
    return vectors


def capacity(task: str, params: dict[str, Any], args, seconds: float | None = None) -> dict[str, Any]:
    """Closed loop of `--procs` x `--threads` (default 4 x 8 = 32 in flight), see mpload.py."""
    return mpload.run(task, params, processes=args.procs, threads=args.threads,
                      seconds=seconds if seconds is not None else args.tier_duration)


async def measure_tiers(ctx: Ctx, shards: int, corpus: list[dict[str, Any]], vectors: dict[str, list[list[float]]],
                        args) -> dict[str, Any]:
    """Embedder capacity on its own, then the storage tier without the embedder (see dataplane.py)."""
    queries = eval_queries(ctx.corpus)
    address = ctx.endpoints.grpc("embedder")
    embed = await asyncio.to_thread(capacity, "embed", {"address": address, "texts": queries}, args)
    embed_docs = await asyncio.to_thread(capacity, "embed", {"address": address, "texts": [d["text"] for d in corpus]}, args)
    routes = routes_from_status(ctx.endpoints, (await ctx.api.status()).data)
    write = await asyncio.to_thread(capacity, "dp_write", {
        "routes": routes, "docs": [(d["text"], d["metadata"]) for d in corpus], "vectors": vectors["docs"],
        "prefix": f"dp-{shards}-"}, args)
    search = await asyncio.to_thread(capacity, "dp_search", {"routes": routes, "vectors": vectors["queries"],
                                                             "top_k": args.top_k}, args)
    log(f"   {shards} 分片：Embedder 单独（查询 {embed['throughput_rps']:.0f}/s，文档 {embed_docs['throughput_rps']:.0f}/s）；"
        f"数据面写入 {write['throughput_rps']:.0f}/s (P99 {write['p99']:.0f} ms)，数据面检索 {search['throughput_rps']:.0f} QPS "
        f"(P99 {search['p99']:.1f} ms)")
    return {"embedder": embed, "embedder_docs": embed_docs, "dataplane": {"write": write, "search": search}}


async def exp_scalability(ctx: Ctx, args) -> dict[str, Any]:
    if not args.allow_reset:
        raise SystemExit("scalability 会执行 docker compose down -v 重建集群（清空数据），请加 --allow-reset 确认")
    stages = [int(x) for x in args.stages.split(",")]
    # Shuffled once (fixed seed) so every stage mixes Chinese and English documents.
    corpus = random.Random(2026).sample(ctx.corpus, len(ctx.corpus))[:max(stages)]
    queries = eval_queries(ctx.corpus)
    configs: dict[str, Any] = {}
    vectors: dict[str, list[list[float]]] | None = None
    for shards in [int(x) for x in args.shards.split(",")]:
        log(f"== {shards} 分片：重建集群")
        compose("down", "-v", "--remove-orphans")
        compose("up", "-d", "--no-build", *CONTROL, *shard_services(shards))
        await wait_ready(ctx.api, shards=shards, timeout_s=300, quiet=True)
        await asyncio.sleep(3)
        rows, written_total, seconds_total, previous = [], 0, 0.0, 0
        for target in stages:
            started = time.perf_counter()
            written, failed = await write_all(ctx.api, corpus[previous:target], 64, 4, None, True, progress=False)
            seconds = time.perf_counter() - started
            written_total, seconds_total, previous = written_total + len(written), seconds_total + seconds, target
            await asyncio.sleep(2)
            search = await asyncio.to_thread(capacity, "http_search", {
                "url": f"{ctx.api.gateway}/api/v1/search", "queries": queries, "top_k": args.top_k,
                "index_type": "HNSW"}, args, args.duration)
            row = {"docs": target, "write_docs_per_s": len(written) / seconds, "write_failed": len(failed),
                   "search": search, "breakdown": search.get("breakdown", {})}
            rows.append(row)
            b = row["breakdown"]
            log(f"   {shards} 分片 {target} 篇：写入 {row['write_docs_per_s']:.0f} docs/s，检索 "
                f"{row['search']['throughput_rps']:.0f} QPS，P50 {row['search']['p50']:.1f} ms，P99 {row['search']['p99']:.1f} ms，"
                f"成功率 {row['search']['success_rate']:.2%}；耗时拆解 客户端 {b.get('client_ms', 0):.1f} / Gateway "
                f"{b.get('gateway_ms', 0):.1f} / 向量化 {b.get('embed_ms', 0):.1f} / 最慢分片 {b.get('shard_ms', 0):.1f} ms")
        if vectors is None:  # embed once, reuse for every shard count
            vectors = {"docs": await embed_all(ctx, [d["text"] for d in corpus]), "queries": await embed_all(ctx, queries)}
        extra = await measure_tiers(ctx, shards, corpus, vectors, args)
        configs[str(shards)] = {"stages": rows, "write_docs_per_s": written_total / seconds_total, **extra}
    log("== 恢复默认 2 分片集群并重新导入演示数据")
    compose("down", "-v", "--remove-orphans")
    compose("up", "-d", "--no-build", scale=False)  # the frozen default topology only
    await wait_ready(ctx.api, shards=2, timeout_s=300, quiet=True)
    await write_all(ctx.api, ctx.corpus, 64, 2, None, True, progress=False)
    return {"configs": configs, "stages": stages, "concurrency": args.procs * args.threads, "duration_s": args.duration,
            "top_k": args.top_k, "queries": len(queries), "client": f"{args.procs} 进程 × {args.threads} 线程"}


async def exp_consistency(ctx: Ctx, args) -> dict[str, Any]:
    delays = [float(x) for x in args.delays.split(",")]
    rows: dict[str, list[dict[str, Any]]] = {"SYNC": [], "ASYNC": []}
    for delay in delays:
        targets = await drills.set_replica_delay(ctx, delay) if delay else []
        try:
            for mode in ("SYNC", "ASYNC"):
                result = await drills.write_latency(ctx, mode, args.writes, args.write_concurrency, f"b{int(delay)}")
                result.pop("latencies_ms")
                result["delay_ms"] = delay
                rows[mode].append(result)
                log(f"   延迟 {delay:>5g} ms {mode:<5}：{result['throughput_rps']:6.1f} 写/s，P50 {result['p50']:6.1f} ms，"
                    f"P99 {result['p99']:6.1f} ms，replicated {result['replicated_ratio']:.0%}")
        finally:
            if targets:
                await drills.set_replica_delay(ctx, 0)
    await drills.cleanup(ctx)
    mean = lambda rs: sum(r["replicated_ratio"] or 0 for r in rs) / len(rs)  # noqa: E731
    return {"delays": delays, "rows": rows, "writes": args.writes, "concurrency": args.write_concurrency,
            "targets": targets, "sync_replicated": mean(rows["SYNC"]), "async_replicated": mean(rows["ASYNC"])}


def sentence_chunks(corpus: list[dict[str, Any]]) -> list[str]:
    """Real sentences (and adjacent pairs) of the corpus, deduplicated, for engine-scale vectors."""
    seen: set[str] = set()
    chunks: list[str] = []
    for doc in corpus:
        parts = [p.strip() for p in re.split(r"(?<=[。！？；])|(?<=[.!?])\s+", doc["text"]) if p and p.strip()]
        parts = [p for p in parts if len(p) >= (12 if doc["metadata"]["lang"] == "zh" else 30)]
        for item in parts + [a + " " + b for a, b in zip(parts, parts[1:])]:
            if item not in seen:
                seen.add(item)
                chunks.append(item)
    return chunks


def _docker(*args: str, check: bool = True) -> str:
    return subprocess.run(["docker", *args], check=check, capture_output=True, text=True).stdout.strip()


async def ready_vector_stub(address: str, timeout_s: float = 90) -> vector_pb2_grpc.VectorServiceStub:
    """A channel opened while the container is still starting can stay in reconnect backoff behind
    docker-proxy, so probe with a fresh channel each time and keep the first one that answers."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        probe = grpc.insecure_channel(address, options=[("grpc.enable_http_proxy", 0)])
        stub = vector_pb2_grpc.VectorServiceStub(probe)
        try:
            stub.GetStats(vector_pb2.VectorStatsRequest(), timeout=1)
            return stub
        except grpc.RpcError:
            probe.close()
            await asyncio.sleep(0.5)
    raise RuntimeError(f"standalone vector shard at {address} did not become ready")


async def exp_index(ctx: Ctx, args) -> dict[str, Any]:
    sizes = [int(x) for x in args.sizes.split(",")]
    chunks = sentence_chunks(ctx.corpus)
    random.Random(2026).shuffle(chunks)
    need = max(sizes) + args.index_queries
    if len(chunks) < need:
        raise RuntimeError(f"语料句子不足：需要 {need} 条，只有 {len(chunks)} 条")
    log(f"   嵌入 {need} 条语料句子（embedder，批大小 128，4 路并发）")
    batches = [chunks[start:min(start + 128, need)] for start in range(0, need, 128)]
    vectors: list[list[float]] = []
    for group in range(0, len(batches), 4):
        for part in await asyncio.gather(*(asyncio.to_thread(ctx.nodes.embed, b) for b in batches[group:group + 4])):
            vectors += part
    queries, data = vectors[:args.index_queries], vectors[args.index_queries:]

    image = _docker("inspect", "--format", "{{.Config.Image}}", "veckv-vec-s1-p") or "veckv-vec-s1-p"
    _docker("rm", "-f", BENCH_VEC, check=False)
    _docker("run", "-d", "--name", BENCH_VEC, "--tmpfs", "/data:uid=65534,gid=65534,mode=0755",
            "-p", f"127.0.0.1:{args.bench_vec_port}:7000", "-e", "NODE_ID=bench-vec", "-e", "SHARD_ID=bench",
            "-e", "VECTOR_DIM=512", image)
    try:
        stub = await ready_vector_stub(f"{ctx.endpoints.host}:{args.bench_vec_port}")
        engine: dict[str, Any] = {"sizes": sizes, "FLAT": [], "HNSW": [], "recall": [], "queries": len(queries)}
        loaded = 0
        pool = ThreadPoolExecutor(max_workers=16)
        for size in sizes:
            def upsert(i: int) -> bool:
                return stub.UpsertVector(vector_pb2.UpsertVectorRequest(doc_id=f"c{i:06d}", vector=data[i]), timeout=30).ok
            ok = list(pool.map(upsert, range(loaded, size)))
            if not all(ok):
                raise RuntimeError("standalone vector shard rejected an upsert")
            loaded = size
            results: dict[str, list[list[str]]] = {}
            for index_name, index_type in (("FLAT", vector_pb2.INDEX_FLAT), ("HNSW", vector_pb2.INDEX_HNSW)):
                latencies, hits = [], []
                for query in queries:
                    request = vector_pb2.SearchTopKRequest(query_vector=query, top_k=10, index_type=index_type)
                    stub.SearchTopK(request, timeout=10)  # warm
                    reply = stub.SearchTopK(request, timeout=10)
                    latencies.append(reply.latency_ms)
                    hits.append([h.doc_id for h in reply.hits])
                engine[index_name].append(summarize(latencies))
                results[index_name] = hits
            recall = sum(recall_at_k(a, b, 10) for a, b in zip(results["HNSW"], results["FLAT"])) / len(queries)
            engine["recall"].append(recall)
            log(f"   {size:>6} 向量：FLAT P50 {engine['FLAT'][-1]['p50']:.3f} ms，HNSW P50 {engine['HNSW'][-1]['p50']:.3f} ms，"
                f"HNSW Recall@10 {recall:.2%}")
        pool.shutdown()
    finally:
        _docker("rm", "-f", BENCH_VEC, check=False)

    log("   端到端：经 Gateway 用 FLAT 与 HNSW 各检索一遍评测查询")
    status = (await ctx.api.status()).data
    eval_set = eval_queries(ctx.corpus)
    for query in eval_set[:20]:  # warm-up
        await ctx.api.search(query, 10, "HNSW")
    e2e: dict[str, Any] = {"docs": sum(s["doc_count"] for s in status["shards"]), "queries": len(eval_set)}
    hits: dict[str, list[list[str]]] = {}
    for index_type in ("FLAT", "HNSW"):
        latencies, shard_latencies, found = [], [], []
        for query in eval_set:
            call = await ctx.api.search(query, 10, index_type)
            if not call.ok:
                raise RuntimeError(f"search failed: {call.error}")
            latencies.append(call.latency_ms)
            shard_latencies.append(max(t["latency_ms"] for t in call.data["shard_traces"]))
            found.append([h["doc_id"] for h in call.data["hits"]])
        e2e[index_type] = summarize(latencies)
        e2e[index_type + "_shard"] = summarize(shard_latencies)
        hits[index_type] = found
    e2e["recall"] = sum(recall_at_k(a, b, 10) for a, b in zip(hits["HNSW"], hits["FLAT"])) / len(eval_set)
    log(f"   端到端 Recall@10 {e2e['recall']:.2%}，P50 FLAT {e2e['FLAT']['p50']:.1f} / HNSW {e2e['HNSW']['p50']:.1f} ms")
    return {"engine": engine, "e2e": e2e, "chunks_available": len(chunks)}


async def exp_failover(ctx: Ctx, args) -> dict[str, Any]:
    markers: dict[str, bytes] = {}
    log(f"   {args.raft_rounds} 次杀 Raft Leader")
    raft = [await drills.raft_round(ctx, i, markers) for i in range(args.raft_rounds)]
    shards = []
    for i in range(args.shard_rounds):
        shard = "shard-1" if i % 2 == 0 else "shard-2"
        await wait_ready(ctx.api, timeout_s=180, quiet=True)
        log(f"   第 {i + 1}/{args.shard_rounds} 次分片主节点故障（{shard}）")
        shards.append(await drills.shard_failover(ctx, shard=shard, verify=False))
    await wait_ready(ctx.api, timeout_s=180, quiet=True)
    await drills.cleanup(ctx)
    return {"raft": raft, "shards": shards}


# ============================== charts ==============================
def failover_chart_data(raw: dict[str, Any]) -> dict[str, Any]:
    shards = raw["shards"]
    rto = {
        "Raft 选主": [r["election_rto_ms"] / 1000 for r in raw["raft"]],
        "Raft 首次提交": [r["write_rto_ms"] / 1000 for r in raw["raft"] if r["write_rto_ms"]],
        "KV 主节点晋升": [s["promotion_ms"][s["promoted"][0]] / 1000 for s in shards if s["promotion_ms"][s["promoted"][0]]],
        "向量主节点晋升": [s["promotion_ms"][s["promoted"][1]] / 1000 for s in shards if s["promotion_ms"][s["promoted"][1]]],
    }
    run = shards[0]
    t0 = run["t_kill_s"]
    shift = lambda rows: [dict(r, t=round(r["t"] - t0, 2)) for r in rows]  # noqa: E731
    promoted = max(v for v in run["promotion_ms"].values() if v is not None) / 1000
    events = [(0.0, "kill 主节点"), (promoted, "副本晋升"), (run["t_restart_s"] - t0, "重启旧主")]
    search_ok = sum(s["search"]["after_kill"]["ok"] for s in shards) / max(1, sum(s["search"]["after_kill"]["requests"] for s in shards))
    return {"rto_s": rto, "timeline": {"search": shift(run["timeline"]["search"]), "write": shift(run["timeline"]["write"]),
                                       "events": events},
            "subtitle": f"左：{len(raw['raft'])} 次杀 Raft Leader、{len(shards)} 次同时杀分片 KV 主与向量主（租约 TTL 5 s）；"
                        f"右：{run['shard']} 故障演练，8 并发检索 + 4 并发 SYNC 写入，故障后检索成功率 {search_ok:.2%}。\n"
                        f"写入在副本晋升后仍中断：kv-shard 的 SYNC 复制会一直等待已宕机的旧主直到请求超时（见 chaos_report.md 场景 2 与 DELIVERY.md）"}


def draw(name: str, raw: dict[str, Any], out: Path, note: str) -> Path:
    path = out / CHARTS[name]
    if name == "scalability":
        return plotting.plot_scalability(raw, path, note)
    if name == "consistency":
        return plotting.plot_consistency(raw, path, note)
    if name == "index":
        return plotting.plot_index(raw, path, note)
    return plotting.plot_failover(failover_chart_data(raw), path, note)


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--gateway")
    parser.add_argument("--chaos")
    parser.add_argument("--only", default=",".join(EXPERIMENTS))
    parser.add_argument("--replot", action="store_true", help="只根据 results/raw/bench_*.json 重画")
    parser.add_argument("--allow-reset", action="store_true", help="允许 scalability 重建集群")
    parser.add_argument("--out", type=Path, default=RESULTS_DIR)
    g = parser.add_argument_group("scalability")
    g.add_argument("--shards", default="1,2,4")
    g.add_argument("--stages", default="600,1200,1852", help="累计文档规模")
    g.add_argument("--procs", type=int, default=4, help="压测客户端进程数（避免 Python GIL 限制客户端）")
    g.add_argument("--threads", type=int, default=8, help="每个进程的并发线程数，总并发 = procs × threads")
    g.add_argument("--duration", type=float, default=20)
    g.add_argument("--top-k", type=int, default=10)
    g.add_argument("--tier-duration", type=float, default=15, help="Embedder / 数据面单项压测秒数")
    g = parser.add_argument_group("consistency")
    g.add_argument("--delays", default="0,20,50,100,200")
    g.add_argument("--writes", type=int, default=240)
    g.add_argument("--write-concurrency", type=int, default=8)
    g = parser.add_argument_group("index")
    g.add_argument("--sizes", default="1000,2000,5000,10000,20000")
    g.add_argument("--index-queries", type=int, default=200)
    g.add_argument("--bench-vec-port", type=int, default=17000)
    g = parser.add_argument_group("failover")
    g.add_argument("--raft-rounds", type=int, default=10)
    g.add_argument("--shard-rounds", type=int, default=3)
    args = parser.parse_args()
    selected = [x.strip() for x in args.only.split(",") if x.strip()]
    unknown = set(selected) - set(EXPERIMENTS)
    if unknown:
        parser.error(f"unknown experiments: {unknown}")

    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=128))
    out, raw_dir = args.out, args.out / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    font = plotting.setup()
    env_path = raw_dir / "bench_environment.json"
    if not args.replot:
        endpoints = Endpoints.from_env(args.gateway, args.chaos)
        api = Api(endpoints.gateway, endpoints.chaos, timeout=30)
        ctx = Ctx(api, Nodes(endpoints), endpoints, time.strftime("%m%d%H%M%S"), load_corpus(),
                  [q["query"] for q in load_queries()])
        env = environment()
        env_path.write_text(json.dumps(env, ensure_ascii=False, indent=2), encoding="utf-8")
        try:
            if any(x != "scalability" for x in selected):
                await wait_ready(api, timeout_s=180)
            runners = {"scalability": exp_scalability, "consistency": exp_consistency,
                       "index": exp_index, "failover": exp_failover}
            for name in EXPERIMENTS:
                if name not in selected:
                    continue
                log(f"实验 {name}")
                result = await runners[name](ctx, args)
                result["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
                (raw_dir / f"bench_{name}.json").write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")
                log(f"   图表：{draw(name, result, out, footnote(env))}")
        finally:
            if ctx.written:
                await drills.cleanup(ctx)
            await api.close()
    env = json.loads(env_path.read_text(encoding="utf-8")) if env_path.exists() else environment()
    raws = {name: json.loads((raw_dir / f"bench_{name}.json").read_text(encoding="utf-8"))
            for name in EXPERIMENTS if (raw_dir / f"bench_{name}.json").exists()}
    if args.replot:
        for name, raw in raws.items():
            log(f"重画 {draw(name, raw, out, footnote(env))}")
    (out / "benchmark_report.md").write_text(benchmark_markdown(raws, env, CHARTS, font), encoding="utf-8")
    log(f"报告：{out / 'benchmark_report.md'}")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
