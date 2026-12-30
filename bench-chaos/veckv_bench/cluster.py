"""Cluster readiness checks and docker compose orchestration for the shard-scaling experiment."""

from __future__ import annotations

import asyncio
import os
import subprocess
import time
from typing import Any

from veckv_bench.client import Api
from veckv_bench.config import BENCH_DIR, REPO_ROOT

SCALE_FILE = BENCH_DIR / "compose" / "docker-compose.scale.yml"
CONTROL = ["meta-1", "meta-2", "meta-3", "embedder", "gateway", "chaos-agent"]


def shard_services(shards: int) -> list[str]:
    return [f"{kind}-s{index}-{role}" for index in range(1, shards + 1) for kind in ("kv", "vec") for role in ("p", "r")]


def compose(*args: str, scale: bool = True, check: bool = True) -> subprocess.CompletedProcess:
    """`docker compose` on the frozen root file, plus the bench-only shard-3/4 file when `scale`."""
    files = ["-f", str(REPO_ROOT / "docker-compose.yml")] + (["-f", str(SCALE_FILE)] if scale else [])
    extra = os.environ.get("COMPOSE_EXTRA_FILES", "")  # e.g. a local build override
    for path in filter(None, extra.split(os.pathsep)):
        files += ["-f", path]
    command = ["docker", "compose", "--project-directory", str(REPO_ROOT), *files, *args]
    print("$", " ".join(command[2:]), flush=True)
    return subprocess.run(command, check=check, cwd=REPO_ROOT, text=True)


def shard_health(status: dict[str, Any]) -> dict[str, bool]:
    """shard -> both a KV primary and a vector primary are alive."""
    healthy = {}
    for shard in status.get("shards") or []:
        def has_primary(nodes):
            return any(n.get("alive") and str(n.get("role", "")).upper() == "PRIMARY" for n in nodes or [])
        healthy[shard["shard_id"]] = has_primary(shard.get("kv_nodes")) and has_primary(shard.get("vector_nodes"))
    return healthy


async def wait_ready(api: Api, shards: int | None = None, timeout_s: float = 180, quiet: bool = False) -> dict[str, Any]:
    """Until a Raft leader exists and every shard has alive KV and vector primaries (and replicas)."""
    deadline = time.monotonic() + timeout_s
    last = ""
    while time.monotonic() < deadline:
        call = await api.status()
        if call.ok:
            status = call.data
            health = shard_health(status)
            leader = any(n.get("alive") and n.get("role") == "leader" for n in status.get("raft_nodes") or [])
            replicas = all(sum(1 for n in s.get(k) or [] if n.get("alive")) >= 2
                           for s in status.get("shards") or [] for k in ("kv_nodes", "vector_nodes"))
            enough = shards is None or len(health) == shards
            if leader and health and all(health.values()) and replicas and enough:
                return status
            last = f"leader={leader} shards={health} replicas_ok={replicas}"
        else:
            last = call.error
        if not quiet:
            print(f"  waiting for cluster: {last}", flush=True)
        await asyncio.sleep(2)
    raise TimeoutError(f"cluster not ready after {timeout_s:.0f}s: {last}")
