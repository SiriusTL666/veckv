"""Latency statistics (nearest-rank percentiles, same definition as the gateway metrics window)."""

from __future__ import annotations

import math
from typing import Iterable, Sequence


def percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return float("nan")
    ordered = sorted(values)
    rank = max(1, math.ceil(pct / 100 * len(ordered)))
    return ordered[min(rank, len(ordered)) - 1]


def summarize(latencies_ms: Iterable[float]) -> dict[str, float]:
    values = list(latencies_ms)
    if not values:
        return {"count": 0, "mean": float("nan"), "p50": float("nan"), "p90": float("nan"),
                "p95": float("nan"), "p99": float("nan"), "max": float("nan")}
    return {"count": len(values), "mean": sum(values) / len(values), "p50": percentile(values, 50),
            "p90": percentile(values, 90), "p95": percentile(values, 95), "p99": percentile(values, 99),
            "max": max(values)}


def recall_at_k(approx: Sequence[str], exact: Sequence[str], k: int) -> float:
    truth = list(exact)[:k]
    if not truth:
        return float("nan")
    return len(set(approx[:k]) & set(truth)) / len(truth)
