"""HTTP clients for the gateway REST API (AGENTS.md section 3) and the chaos agent (section 4).

The transport is the standard library's http.client with one keep-alive connection per worker thread:
measured on the L20 server, an httpx AsyncClient topped out at ~160 req/s on the gateway's trivial
/health (P99 ~0.9 s) and so would have measured itself instead of the cluster; http.client threads reach
~1,800 req/s from one process (~7,400 req/s from four), far above anything VecKV serves.
"""

from __future__ import annotations

import asyncio
import http.client
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

_STALE = (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError)


@dataclass
class Call:
    """Outcome of one request, timed on the client side."""
    ok: bool
    latency_ms: float
    status: int = 0
    data: dict[str, Any] = field(default_factory=dict)
    error: str = ""


def request(local: threading.local, method: str, url: str, body: Any = None, timeout: float = 10.0) -> Call:
    """One JSON request over this thread's keep-alive connection to the URL's host."""
    parts = urlsplit(url)
    key = (parts.hostname, parts.port or 80)
    target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    payload = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    connections = local.__dict__.setdefault("connections", {})
    started = time.perf_counter()
    for attempt in (1, 2):
        connection = connections.get(key)
        reused = connection is not None
        if connection is None:
            connection = connections[key] = http.client.HTTPConnection(*key, timeout=timeout)
        try:
            connection.timeout = timeout
            if connection.sock is not None:
                connection.sock.settimeout(timeout)
            connection.request(method, target, body=payload, headers=headers)
            response = connection.getresponse()
            raw = response.read()
            if response.will_close:
                connection.close()
                connections.pop(key, None)
            break
        except (OSError, http.client.HTTPException) as exc:
            connection.close()
            connections.pop(key, None)
            if reused and attempt == 1 and isinstance(exc, _STALE):
                continue  # the server closed an idle keep-alive connection; the request never reached it
            return Call(False, (time.perf_counter() - started) * 1000, 0, {}, f"{type(exc).__name__}: {exc}")
    latency = (time.perf_counter() - started) * 1000
    try:
        data = json.loads(raw) if raw else {}
    except ValueError:
        data = {}
    data = data if isinstance(data, dict) else {"items": data}
    ok = response.status == 200 and data.get("ok", True) is not False
    error = "" if ok else str(data.get("error") or raw[:200].decode("utf-8", "replace"))
    return Call(ok, latency, response.status, data, error)


class Api:
    def __init__(self, gateway: str, chaos: str, timeout: float = 10.0, max_connections: int = 128):
        self.gateway, self.chaos = gateway.rstrip("/"), chaos.rstrip("/")
        self.timeout = timeout
        self._pool = ThreadPoolExecutor(max_workers=max_connections, thread_name_prefix="http")
        self._local = threading.local()

    async def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)

    async def call(self, method: str, url: str, body: Any = None, timeout: float | None = None) -> Call:
        return await asyncio.get_running_loop().run_in_executor(
            self._pool, request, self._local, method, url, body, timeout if timeout is not None else self.timeout)

    # ---------- gateway ----------
    async def put_doc(self, doc: dict[str, Any], mode: str | None = None) -> Call:
        body = dict(doc, **({"replication_mode": mode} if mode else {}))
        return await self.call("POST", f"{self.gateway}/api/v1/docs", body)

    async def put_batch(self, docs: list[dict[str, Any]], mode: str | None = None) -> Call:
        body = {"docs": docs, **({"replication_mode": mode} if mode else {})}
        return await self.call("POST", f"{self.gateway}/api/v1/docs/batch", body, timeout=300)

    async def get_doc(self, doc_id: str, read_mode: str = "STRONG") -> Call:
        return await self.call("GET", f"{self.gateway}/api/v1/docs/{doc_id}?read_mode={read_mode}")

    async def delete_doc(self, doc_id: str) -> Call:
        return await self.call("DELETE", f"{self.gateway}/api/v1/docs/{doc_id}")

    async def search(self, query: str, top_k: int = 10, index_type: str = "HNSW",
                     filters: list[dict[str, str]] | None = None) -> Call:
        body = {"query": query, "top_k": top_k, "index_type": index_type, "filter": filters or []}
        return await self.call("POST", f"{self.gateway}/api/v1/search", body)

    async def status(self) -> Call:
        return await self.call("GET", f"{self.gateway}/api/v1/cluster/status", timeout=5)

    async def set_config(self, replication_mode: str, index_type: str) -> Call:
        return await self.call("POST", f"{self.gateway}/api/v1/cluster/config",
                               {"replication_mode": replication_mode, "index_type": index_type})

    # ---------- chaos agent ----------
    async def kill(self, target: str) -> Call:
        return await self.call("POST", f"{self.chaos}/api/v1/chaos/kill", {"target": target})

    async def restart(self, target: str, wait_timeout_s: float = 30) -> Call:
        return await self.call("POST", f"{self.chaos}/api/v1/chaos/restart",
                               {"target": target, "wait_timeout_s": wait_timeout_s}, timeout=wait_timeout_s + 30)

    async def delay(self, target: str, delay_ms: float, loss_pct: float = 0) -> Call:
        return await self.call("POST", f"{self.chaos}/api/v1/chaos/delay",
                               {"target": target, "delay_ms": delay_ms, "loss_pct": loss_pct})

    async def containers(self) -> Call:
        return await self.call("GET", f"{self.chaos}/api/v1/chaos/containers")


def role_of(status: dict[str, Any], node_id: str) -> tuple[bool, str]:
    """(alive, ROLE) of a data node in a cluster status payload."""
    for shard in status.get("shards") or []:
        for node in [*(shard.get("kv_nodes") or []), *(shard.get("vector_nodes") or [])]:
            if node.get("node_id") == node_id:
                return bool(node.get("alive")), str(node.get("role", "")).upper()
    return False, ""


def primary_of(status: dict[str, Any], shard_id: str, kind: str) -> str | None:
    key = "kv_nodes" if kind == "kv" else "vector_nodes"
    for shard in status.get("shards") or []:
        if shard.get("shard_id") == shard_id:
            for node in shard.get(key) or []:
                if node.get("alive") and str(node.get("role", "")).upper() == "PRIMARY":
                    return node["node_id"]
    return None


def replicas_of(status: dict[str, Any]) -> list[str]:
    return [node["node_id"] for shard in status.get("shards") or []
            for node in [*(shard.get("kv_nodes") or []), *(shard.get("vector_nodes") or [])]
            if str(node.get("role", "")).upper() == "REPLICA"]
