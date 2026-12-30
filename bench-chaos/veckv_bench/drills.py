"""Fault drills shared by run_chaos_suite.py (acceptance) and run_benchmarks.py (RTO statistics).

All faults go through the chaos agent HTTP API, i.e. exactly what the web console buttons do.
Times are wall-clock on the machine running the drill; the chaos agent reports `killed_at_ms` from
the same host clock, so RTO = first observation of recovery - kill instant.
"""

from __future__ import annotations

import asyncio
import itertools
import random
import time
from dataclasses import dataclass, field
from typing import Any

from veckv_bench.client import Api, primary_of, replicas_of
from veckv_bench.config import META_NODES, Endpoints
from veckv_bench.load import LoadResult, run_load
from veckv_bench.nodes import Nodes
from veckv_bench.ring import HashRing
from veckv_bench.stats import summarize


@dataclass
class Ctx:
    api: Api
    nodes: Nodes
    endpoints: Endpoints
    run_id: str
    corpus: list[dict[str, Any]]
    queries: list[str]
    written: list[str] = field(default_factory=list)  # test documents to clean up afterwards

    def texts(self) -> itertools.cycle:
        return itertools.cycle([d["text"] for d in self.corpus])


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


# ============================== control plane ==============================
async def meta_states(ctx: Ctx, timeout: float = 0.4) -> dict[str, dict[str, Any] | None]:
    async def one(node: str) -> dict[str, Any] | None:
        call = await ctx.api.call("GET", ctx.endpoints.http(node) + "/health", timeout=timeout)
        return call.data if call.ok else None
    return dict(zip(META_NODES, await asyncio.gather(*(one(n) for n in META_NODES))))


async def wait_meta_healthy(ctx: Ctx, timeout_s: float = 60) -> dict[str, dict[str, Any]]:
    """All three Meta nodes up, exactly one leader, everyone agreeing on term and leader."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        states = await meta_states(ctx)
        alive = [s for s in states.values() if s]
        leaders = [s for s in alive if s.get("role") == "LEADER"]
        if len(alive) == len(META_NODES) and len(leaders) == 1 and \
                len({(s["term"], s["leader_id"]) for s in alive}) == 1:
            return states  # type: ignore[return-value]
        await asyncio.sleep(0.2)
    raise TimeoutError(f"Meta quorum not healthy after {timeout_s}s: {states}")


async def meta_put(ctx: Ctx, key: str, value: bytes, exclude: str = "", timeout: float = 0.6) -> bool:
    for node in META_NODES:
        if node == exclude:
            continue
        try:
            if await asyncio.to_thread(ctx.nodes.meta_put, node, key, value, timeout):
                return True
        except Exception:
            continue
    return False


async def raft_round(ctx: Ctx, index: int, markers: dict[str, bytes]) -> dict[str, Any]:
    """Kill the current leader, time the election and the first committed write, verify metadata."""
    states = await wait_meta_healthy(ctx)
    leader = next(n for n, s in states.items() if s["role"] == "LEADER")
    old_term = states[leader]["term"]
    key = f"chaos/{ctx.run_id}/marker-{index:02d}"
    value = f"round={index} t={time.time():.3f}".encode()
    if not await meta_put(ctx, key, value):
        raise RuntimeError("could not write a Meta-KV marker before the fault")
    markers[key] = value
    topology_before = await asyncio.to_thread(ctx.nodes.topology, leader)

    kill = await ctx.api.kill("raft-leader")
    if not kill.ok:
        raise RuntimeError(f"chaos kill raft-leader failed: {kill.error}")
    killed = kill.data["node_id"]
    t_kill = kill.data["killed_at_ms"] / 1000
    deadline = time.time() + 20

    async def watch_election() -> tuple[float, str, int] | None:
        while time.time() < deadline:
            for node, state in (await meta_states(ctx, timeout=0.2)).items():
                if node != killed and state and state.get("role") == "LEADER" and state.get("term", 0) > old_term:
                    return time.time(), node, state["term"]
            await asyncio.sleep(0.02)
        return None

    async def watch_commit() -> float | None:
        while time.time() < deadline:
            if await meta_put(ctx, f"chaos/{ctx.run_id}/probe", str(time.time()).encode(), exclude=killed, timeout=0.3):
                return time.time()
            await asyncio.sleep(0.02)
        return None

    # Two independent watchers so neither observation is delayed by the other.
    election, t_commit = await asyncio.gather(watch_election(), watch_commit())
    if election is None:
        raise RuntimeError(f"no new leader within 20s after killing {killed}")
    t_elect, new_leader, new_term = election

    lost = [k for k, v in markers.items() if await asyncio.to_thread(ctx.nodes.meta_get, new_leader, k, 3.0) != v]
    topology_after = await asyncio.to_thread(ctx.nodes.topology, new_leader)
    restart = await ctx.api.restart(killed, wait_timeout_s=30)
    t_restart = time.time()
    rejoined_s = None
    while time.time() - t_restart < 30:
        state = (await meta_states(ctx)).get(killed)
        if state and state.get("role") == "FOLLOWER" and state.get("term") == new_term:
            rejoined_s = time.time() - t_restart
            break
        await asyncio.sleep(0.1)
    result = {
        "round": index + 1, "killed": killed, "agent_resolved_leader": killed == leader,
        "old_term": old_term, "new_leader": new_leader, "new_term": new_term,
        "election_rto_ms": round((t_elect - t_kill) * 1000, 1),
        "write_rto_ms": round((t_commit - t_kill) * 1000, 1) if t_commit else None,
        "markers_checked": len(markers), "markers_lost": lost,
        "topology_unchanged": topology_before["shards"] == topology_after["shards"],
        "restart_ok": restart.ok, "rejoin_s": round(rejoined_s, 2) if rejoined_s is not None else None,
    }
    log(f"  第 {index + 1} 轮：杀 {killed}(term {old_term}) → 新主 {new_leader}(term {new_term})，"
        f"选主 {result['election_rto_ms']} ms，首次提交 {result['write_rto_ms']} ms，"
        f"元数据丢失 {len(lost)}/{len(markers)}，旧主重新加入 {result['rejoin_s']} s")
    return result


# ============================== data plane ==============================
async def baseline_hits(ctx: Ctx, queries: list[str], index_type: str = "HNSW") -> dict[str, list[str]]:
    hits = {}
    for query in queries:
        call = await ctx.api.search(query, 10, index_type)
        if call.ok:
            hits[query] = [h["doc_id"] for h in call.data.get("hits") or []]
    return hits


async def poll_roles(ctx: Ctx, stop: asyncio.Event, origin: float, out: list[tuple[float, dict]]) -> None:
    while not stop.is_set():
        for node in META_NODES:
            try:
                roles = await asyncio.to_thread(ctx.nodes.roles, node, 0.4)
                out.append((time.perf_counter() - origin, roles))
                break
            except Exception:
                continue
        await asyncio.sleep(0.1)


def first_time(samples: list[tuple[float, dict]], after: float, predicate) -> float | None:
    return next((t for t, roles in samples if t >= after and predicate(roles)), None)


async def wait_caught_up(ctx: Ctx, kv_pair: list[str], vec_pair: list[str], timeout_s: float = 90) -> dict[str, Any]:
    started = time.monotonic()
    kv = vec = []
    while time.monotonic() - started < timeout_s:
        try:
            kv = [await asyncio.to_thread(ctx.nodes.kv_stats, n) for n in kv_pair]
            vec = [await asyncio.to_thread(ctx.nodes.vec_stats, n) for n in vec_pair]
            if len({s["last_seq"] for s in kv}) == 1 and len({s["last_seq"] for s in vec}) == 1:
                return {"caught_up": True, "seconds": round(time.monotonic() - started, 2), "kv": kv, "vec": vec}
        except Exception:
            pass
        await asyncio.sleep(0.5)
    return {"caught_up": False, "seconds": round(time.monotonic() - started, 2), "kv": kv, "vec": vec}


def _first_diff(left: list, right: list) -> dict[str, Any] | None:
    for index, (a, b) in enumerate(itertools.zip_longest(left, right)):
        if a != b:
            return {"index": index, "primary": list(a)[:3] if a else None, "replica": list(b)[:3] if b else None}
    return None


async def compare_replicas(ctx: Ctx, kv_pair: list[str], vec_pair: list[str], acked: list[str]) -> dict[str, Any]:
    """Entry-by-entry WAL comparison plus presence of every acknowledged write on both copies."""
    kv_wals = [await asyncio.to_thread(ctx.nodes.kv_wal, n) for n in kv_pair]
    vec_wals = [await asyncio.to_thread(ctx.nodes.vec_wal, n) for n in vec_pair]
    kv_docs = [await asyncio.to_thread(ctx.nodes.kv_docs, n, acked) for n in kv_pair]

    def live_ids(wal: list[tuple]) -> set[str]:
        latest: dict[str, str] = {}
        for entry in wal:
            latest[entry[2]] = entry[1]
        return {doc for doc, op in latest.items() if op.upper() in ("PUT", "UPSERT")}

    vec_live = [live_ids(w) for w in vec_wals]
    return {
        "kv": {"nodes": kv_pair, "wal_entries": [len(w) for w in kv_wals], "wal_identical": kv_wals[0] == kv_wals[1],
               "first_diff": _first_diff(*kv_wals),
               "acked_missing": {n: [d for d in acked if d not in docs] for n, docs in zip(kv_pair, kv_docs)},
               "acked_mismatch": [d for d in acked if kv_docs[0].get(d) != kv_docs[1].get(d)]},
        "vec": {"nodes": vec_pair, "wal_entries": [len(w) for w in vec_wals],
                "wal_identical": vec_wals[0] == vec_wals[1], "first_diff": _first_diff(*vec_wals),
                "acked_missing": {n: [d for d in acked if d not in live] for n, live in zip(vec_pair, vec_live)}},
    }


async def shard_failover(ctx: Ctx, shard: str = "shard-1", warmup_s: float = 5, settle_s: float = 6,
                         searchers: int = 8, writers: int = 4, verify: bool = True) -> dict[str, Any]:
    """Kill the shard's KV and vector primaries under search+write load, restart them, then verify."""
    status = (await ctx.api.status()).data
    kv_p, vec_p = primary_of(status, shard, "kv"), primary_of(status, shard, "vec")
    if not kv_p or not vec_p:
        raise RuntimeError(f"{shard} has no alive primaries to kill")
    ring = HashRing([s["shard_id"] for s in status["shards"]])
    ids = ring.ids_for(shard, f"chaos-{ctx.run_id}-{shard}-")
    queries = ctx.queries[:20]
    baseline = await baseline_hits(ctx, queries)
    texts = ctx.texts()
    acked: list[str] = []
    acked_at: list[float] = []
    misrouted: list[str] = []
    overlaps: list[float] = []

    async def op_search(i: int):
        return "search", await ctx.api.search(queries[i % len(queries)], 10)

    async def op_write(i: int):
        doc_id = next(ids)
        ctx.written.append(doc_id)
        call = await ctx.api.put_doc({"doc_id": doc_id, "text": next(texts),
                                      "metadata": {"category": "chaos-test", "chaos_run": ctx.run_id}}, "SYNC")
        if call.ok:
            acked.append(doc_id)
            acked_at.append(time.perf_counter() - origin)
            if call.data.get("shard_id") != shard:
                misrouted.append(doc_id)
        return "write", call

    origin = time.perf_counter()
    stop = asyncio.Event()
    roles: list[tuple[float, dict]] = []
    tasks = [asyncio.create_task(run_load(op_search, searchers, stop=stop, started_at=origin)),
             asyncio.create_task(run_load(op_write, writers, stop=stop, started_at=origin)),
             asyncio.create_task(poll_roles(ctx, stop, origin, roles))]
    await asyncio.sleep(warmup_s)

    log(f"  注入故障：同时 kill {kv_p} 与 {vec_p}")
    t_kill = time.perf_counter() - origin
    kills = await asyncio.gather(ctx.api.kill(kv_p), ctx.api.kill(vec_p))
    if not all(k.ok for k in kills):
        stop.set()
        raise RuntimeError("chaos kill failed: " + "; ".join(k.error for k in kills if not k.ok))
    kv_r = next(n["node_id"] for s in status["shards"] if s["shard_id"] == shard for n in s["kv_nodes"] if n["node_id"] != kv_p)
    vec_r = next(n["node_id"] for s in status["shards"] if s["shard_id"] == shard for n in s["vector_nodes"] if n["node_id"] != vec_p)

    # Fault window: until both replicas are promoted and a write has succeeded again (cap 45 s).
    deadline = t_kill + 45
    while time.perf_counter() - origin < deadline:
        promoted = first_time(roles, t_kill, lambda r: r.get(kv_r) == (True, "PRIMARY")) is not None and \
            first_time(roles, t_kill, lambda r: r.get(vec_r) == (True, "PRIMARY")) is not None
        if promoted and acked_at and acked_at[-1] > t_kill:
            break
        sample = random.sample(queries, 3)
        for query, hits in (await baseline_hits(ctx, sample)).items():
            if query in baseline and baseline[query]:
                overlaps.append(len(set(hits) & set(baseline[query])) / len(baseline[query]))
        await asyncio.sleep(0.5)
    await asyncio.sleep(settle_s)

    log(f"  重启被杀节点 {kv_p}、{vec_p}（写入持续进行）")
    t_restart = time.perf_counter() - origin
    restarts = await asyncio.gather(ctx.api.restart(kv_p, 60), ctx.api.restart(vec_p, 60))
    rejoin_deadline = time.perf_counter() + 60
    while time.perf_counter() < rejoin_deadline:
        if roles and roles[-1][1].get(kv_p) == (True, "REPLICA") and roles[-1][1].get(vec_p) == (True, "REPLICA"):
            break
        await asyncio.sleep(0.2)
    t_rejoin = time.perf_counter() - origin
    await asyncio.sleep(5)  # keep writing while the restarted nodes catch up
    stop.set()
    search_result, write_result, _ = await asyncio.gather(*tasks)
    t_end = time.perf_counter() - origin

    writes = [s for s in write_result.samples if s.t >= t_kill]
    first_ok = next((s for s in writes if s.ok), None)
    write_rto = (first_ok.t + first_ok.latency_ms / 1000 - t_kill) if first_ok else None
    window_end = t_kill + (write_rto or 0)
    in_window = [s for s in search_result.samples if t_kill <= s.t <= max(window_end, t_kill + 1)]
    after_kill = [s for s in search_result.samples if s.t >= t_kill]
    promote = {n: first_time(roles, t_kill, lambda r, n=n: r.get(n) == (True, "PRIMARY")) for n in (kv_r, vec_r)}
    dead = {n: first_time(roles, t_kill, lambda r, n=n: r.get(n, (True,))[0] is False) for n in (kv_p, vec_p)}
    result: dict[str, Any] = {
        "shard": shard, "killed": [kv_p, vec_p], "promoted": [kv_r, vec_r],
        "t_kill_s": round(t_kill, 3), "t_restart_s": round(t_restart, 3), "t_rejoin_s": round(t_rejoin, 3),
        "t_end_s": round(t_end, 3),
        "write_rto_ms": round(write_rto * 1000, 1) if write_rto is not None else None,
        "lease_expiry_ms": {n: round((t - t_kill) * 1000, 1) if t is not None else None for n, t in dead.items()},
        "promotion_ms": {n: round((t - t_kill) * 1000, 1) if t is not None else None for n, t in promote.items()},
        "search": {"all": search_result.summary(), "after_kill": _rate(after_kill), "fault_window": _rate(in_window),
                   "failover_traces": sum(1 for s in after_kill if s.ok and s.extra.get("failover")),
                   "recall_vs_baseline": round(sum(overlaps) / len(overlaps), 4) if overlaps else None,
                   "recall_samples": len(overlaps), "errors_after_kill": search_result.errors(t_kill)},
        "write": {"all": write_result.summary(), "after_kill": _rate(writes), "acked": len(acked),
                  "misrouted": len(misrouted), "errors_after_kill": write_result.errors(t_kill)},
        "restart_ok": all(r.ok for r in restarts),
        "timeline": {"search": search_result.timeline(0.5), "write": write_result.timeline(0.5)},
    }
    if verify:
        log("  等待被重启节点追平并逐条比对主从数据")
        result["catch_up"] = await wait_caught_up(ctx, [kv_r, kv_p], [vec_r, vec_p])
        result["consistency"] = await compare_replicas(ctx, [kv_r, kv_p], [vec_r, vec_p], acked)
    log(f"  写入 RTO {result['write_rto_ms']} ms；KV 晋升 {result['promotion_ms'][kv_r]} ms，向量晋升 "
        f"{result['promotion_ms'][vec_r]} ms；故障后检索成功率 {result['search']['after_kill']['success_rate']:.2%}，"
        f"failover 轨迹 {result['search']['failover_traces']} 次")
    return result


def _rate(samples: list) -> dict[str, Any]:
    ok = [s.latency_ms for s in samples if s.ok]
    return {"requests": len(samples), "ok": len(ok), "success_rate": len(ok) / len(samples) if samples else None,
            "p99_ms": summarize(ok)["p99"] if ok else None}


# ============================== replication modes ==============================
async def write_latency(ctx: Ctx, mode: str, total: int, concurrency: int, tag: str) -> dict[str, Any]:
    texts = ctx.texts()
    replicated: list[bool] = []

    async def op(i: int):
        doc_id = f"chaos-{ctx.run_id}-{tag}-{mode.lower()}-{i:05d}"
        ctx.written.append(doc_id)
        call = await ctx.api.put_doc({"doc_id": doc_id, "text": next(texts),
                                      "metadata": {"category": "chaos-test", "chaos_run": ctx.run_id}}, mode)
        if call.ok:
            replicated.append(bool(call.data.get("replicated")))
        return "write", call

    result: LoadResult = await run_load(op, concurrency, total=total)
    return {"mode": mode, **result.summary(),
            "replicated_ratio": sum(replicated) / len(replicated) if replicated else None,
            "latencies_ms": [round(v, 2) for v in result.ok_latencies()]}


async def set_replica_delay(ctx: Ctx, delay_ms: float) -> list[str]:
    status = (await ctx.api.status()).data
    targets = sorted(replicas_of(status))
    calls = await asyncio.gather(*(ctx.api.delay(t, delay_ms) for t in targets))
    failed = [f"{t}: {c.error}" for t, c in zip(targets, calls) if not c.ok]
    if failed:
        raise RuntimeError("delay injection failed: " + "; ".join(failed))
    return targets


async def cleanup(ctx: Ctx) -> int:
    semaphore = asyncio.Semaphore(16)

    async def remove(doc_id: str) -> bool:
        async with semaphore:
            return (await ctx.api.delete_doc(doc_id)).ok
    ids = sorted(set(ctx.written))
    results = await asyncio.gather(*(remove(d) for d in ids))
    ctx.written.clear()
    return sum(results)
