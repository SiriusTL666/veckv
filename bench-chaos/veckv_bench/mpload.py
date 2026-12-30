"""Multi-process closed-loop load for throughput-capacity measurements.

A single Python process tops out around 1,800 HTTP requests/s (and fewer gRPC fan-outs) because of the GIL,
so capacity numbers - end-to-end search, the embedder, the data plane - are driven by N spawned processes x M
threads. Processes start together at a shared wall-clock instant, warm up, then record for `seconds`.
"""

from __future__ import annotations

import itertools
import multiprocessing
import threading
import time
from concurrent.futures import ProcessPoolExecutor
from typing import Any, Callable

from veckv_bench.stats import summarize

Op = Callable[[int], tuple[bool, dict[str, Any]]]


# ---------------- task builders (run inside the child process) ----------------
def _http_search(params: dict[str, Any]) -> Op:
    from veckv_bench.client import request
    local = threading.local()
    queries = params["queries"]

    def op(i: int) -> tuple[bool, dict[str, Any]]:
        call = request(local, "POST", params["url"], {"query": queries[i % len(queries)], "top_k": params["top_k"],
                                                       "index_type": params["index_type"]}, timeout=30)
        if not call.ok:
            return False, {}
        traces = call.data.get("shard_traces") or []
        return True, {"gateway_ms": call.data.get("total_latency_ms") or 0.0,
                      "embed_ms": call.data.get("embed_latency_ms") or 0.0,
                      "shard_ms": max((t.get("latency_ms") or 0.0 for t in traces), default=0.0)}
    return op


def _embed(params: dict[str, Any]) -> Op:
    from veckv_bench.nodes import channel, vector_pb2, vector_pb2_grpc
    stub = vector_pb2_grpc.EmbedderServiceStub(channel(params["address"]))
    texts = params["texts"]

    def op(i: int) -> tuple[bool, dict[str, Any]]:
        return len(stub.Embed(vector_pb2.EmbedRequest(texts=[texts[i % len(texts)]]), timeout=30).embeddings) == 1, {}
    return op


def _dp_write(params: dict[str, Any]) -> Op:
    from veckv_bench.dataplane import DataPlane
    plane = DataPlane(params["routes"])
    docs, vectors, prefix = params["docs"], params["vectors"], params["prefix"]

    def op(i: int) -> tuple[bool, dict[str, Any]]:
        text, metadata = docs[i % len(docs)]
        return plane.write(f"{prefix}{i:08d}", text, metadata, vectors[i % len(vectors)]), {}
    return op


def _dp_search(params: dict[str, Any]) -> Op:
    from veckv_bench.dataplane import DataPlane
    plane = DataPlane(params["routes"])
    vectors = params["vectors"]

    def op(i: int) -> tuple[bool, dict[str, Any]]:
        return len(plane.search(vectors[i % len(vectors)], params["top_k"])) > 0, {}
    return op


TASKS = {"http_search": _http_search, "embed": _embed, "dp_write": _dp_write, "dp_search": _dp_search}


def _child(task: str, params: dict[str, Any], threads: int, start_at: float, warmup: float, seconds: float,
           index: int) -> list[tuple[bool, float, dict[str, Any]]]:
    op = TASKS[task](params)
    counter = itertools.count(index * 100_000_000)
    record_from = start_at + warmup
    stop = record_from + seconds
    lock = threading.Lock()
    samples: list[tuple[bool, float, dict[str, Any]]] = []
    time.sleep(max(0.0, start_at - time.time()))

    def loop() -> None:
        mine = []
        while True:
            begun = time.time()
            if begun >= stop:
                break
            started = time.perf_counter()
            try:
                ok, extra = op(next(counter))
            except Exception:
                ok, extra = False, {}
            if begun >= record_from:
                mine.append((ok, (time.perf_counter() - started) * 1000, extra))
        with lock:
            samples.extend(mine)

    workers = [threading.Thread(target=loop) for _ in range(threads)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
    return samples


def run(task: str, params: dict[str, Any], processes: int = 4, threads: int = 8, seconds: float = 15,
        warmup: float = 3) -> dict[str, Any]:
    """Blocking; call through asyncio.to_thread from async code."""
    context = multiprocessing.get_context("spawn")  # the parent holds gRPC channels: never fork
    start_at = time.time() + 4 + processes * 0.5      # room for the children to import and connect
    with ProcessPoolExecutor(max_workers=processes, mp_context=context) as pool:
        parts = list(pool.map(_child, [task] * processes, [params] * processes, [threads] * processes,
                              [start_at] * processes, [warmup] * processes, [seconds] * processes, range(processes)))
    samples = [s for part in parts for s in part]
    ok = [latency for good, latency, _ in samples if good]
    result: dict[str, Any] = {"requests": len(samples), "ok": len(ok),
                              "success_rate": len(ok) / len(samples) if samples else float("nan"),
                              "throughput_rps": len(ok) / seconds, "concurrency": processes * threads, **summarize(ok)}
    extras = [extra for good, _, extra in samples if good and extra]
    if extras:
        result["breakdown"] = {key: sum(e[key] for e in extras) / len(extras) for key in extras[0]}
        result["breakdown"]["client_ms"] = result["mean"]
    return result
