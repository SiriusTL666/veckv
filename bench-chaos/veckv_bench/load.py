"""Closed-loop async load generator: N workers, each issuing the next request when the last returns."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from veckv_bench.client import Call
from veckv_bench.stats import summarize


@dataclass
class Sample:
    t: float            # seconds since the run started (request start)
    latency_ms: float
    ok: bool
    kind: str = ""
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass
class LoadResult:
    samples: list[Sample]
    wall_s: float

    def ok_latencies(self, kind: str | None = None) -> list[float]:
        return [s.latency_ms for s in self.samples if s.ok and (kind is None or s.kind == kind)]

    def summary(self, kind: str | None = None) -> dict[str, Any]:
        picked = [s for s in self.samples if kind is None or s.kind == kind]
        ok = [s.latency_ms for s in picked if s.ok]
        return {"requests": len(picked), "ok": len(ok), "success_rate": len(ok) / len(picked) if picked else float("nan"),
                "throughput_rps": len(ok) / self.wall_s if self.wall_s else 0.0, **summarize(ok)}

    def breakdown(self) -> dict[str, float]:
        """Mean client / gateway / embed / slowest-shard latency of successful searches."""
        ok = [s for s in self.samples if s.ok and s.kind == "search" and s.extra.get("gateway_ms") is not None]
        if not ok:
            return {}
        mean = lambda key: sum(float(s.extra[key] or 0) for s in ok) / len(ok)  # noqa: E731
        return {"client_ms": sum(s.latency_ms for s in ok) / len(ok), "gateway_ms": mean("gateway_ms"),
                "embed_ms": mean("embed_ms"), "shard_ms": mean("shard_ms")}

    def errors(self, since: float = 0.0, top: int = 3) -> list[tuple[str, int]]:
        counts: dict[str, int] = {}
        for sample in self.samples:
            if not sample.ok and sample.t >= since:
                key = sample.extra.get("error", "")[:120]
                counts[key] = counts.get(key, 0) + 1
        return sorted(counts.items(), key=lambda item: -item[1])[:top]

    def timeline(self, bucket_s: float = 0.5, kind: str | None = None) -> list[dict[str, float]]:
        buckets: dict[int, list[Sample]] = {}
        for sample in self.samples:
            if kind is None or sample.kind == kind:
                buckets.setdefault(int(sample.t // bucket_s), []).append(sample)
        rows = []
        for index in sorted(buckets):
            items = buckets[index]
            ok = [s for s in items if s.ok]
            rows.append({"t": round(index * bucket_s, 3), "requests": len(items), "ok": len(ok),
                         "success_rate": len(ok) / len(items),
                         "p99_ms": summarize([s.latency_ms for s in ok])["p99"] if ok else float("nan")})
        return rows


Op = Callable[[int], Awaitable[tuple[str, Call]]]


async def run_load(op: Op, concurrency: int, duration_s: float | None = None, total: int | None = None,
                   started_at: float | None = None, stop: asyncio.Event | None = None) -> LoadResult:
    """Run until `duration_s` elapses, `total` requests are issued, or `stop` is set."""
    if duration_s is None and total is None and stop is None:
        raise ValueError("need duration_s, total or stop")
    origin = started_at if started_at is not None else time.perf_counter()
    samples: list[Sample] = []
    counter = iter(range(total if total is not None else 1 << 62))

    async def worker() -> None:
        for index in counter:
            now = time.perf_counter()
            if (duration_s is not None and now - origin >= duration_s) or (stop is not None and stop.is_set()):
                return
            kind, call = await op(index)
            extra: dict[str, Any] = {} if call.ok else {"error": call.error[:160]}
            if kind == "search" and call.ok:
                traces = call.data.get("shard_traces") or []
                extra = {"failover": any(t.get("failover") for t in traces),
                         "nodes": [t.get("vec_node") for t in traces],
                         # latency breakdown reported by the gateway itself
                         "gateway_ms": call.data.get("total_latency_ms"), "embed_ms": call.data.get("embed_latency_ms"),
                         "shard_ms": max((t.get("latency_ms") or 0 for t in traces), default=None)}
            samples.append(Sample(now - origin, call.latency_ms, call.ok, kind, extra))

    begin = time.perf_counter()
    await asyncio.gather(*(worker() for _ in range(concurrency)))
    samples.sort(key=lambda s: s.t)
    return LoadResult(samples, time.perf_counter() - begin)
