"""Read-only probes of the gateway REST API and the Meta HTTP endpoints."""

from __future__ import annotations

import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

import httpx

from chaos_agent.config import Settings
from chaos_agent.docker_ops import ContainerManager
from chaos_agent.errors import ChaosError, conflict, not_found, upstream

# Health endpoints from the frozen port table in AGENTS.md (container-internal ports).
_PREFIX_PORTS = (("meta-", 5100), ("kv-", 6100), ("vec-", 7100))
_EXACT_PORTS = {"embedder": 7201, "gateway": 8080, "web-console": 80}
# Extension aliases such as `kv-primary:shard-1`, resolved through the gateway topology.
ALIAS_RE = re.compile(r"(kv|vec)-(primary|replica):([A-Za-z0-9_.-]+)")


def health_url(service: str) -> str | None:
    for prefix, port in _PREFIX_PORTS:
        if service.startswith(prefix):
            return f"http://{service}:{port}/health"
    port = _EXACT_PORTS.get(service)
    return f"http://{service}:{port}/health" if port else None


@dataclass(frozen=True)
class Leader:
    node_id: str
    term: int
    source: str
    verified: bool


class ClusterProbe:
    def __init__(self, settings: Settings, client: httpx.Client | None = None):
        self.settings = settings
        self.http = client or httpx.Client(timeout=settings.http_timeout_s)

    def cluster_status(self) -> dict[str, Any]:
        try:
            response = self.http.get(f"{self.settings.gateway_url}/api/v1/cluster/status")
            response.raise_for_status()
            data = response.json()
        except Exception as exc:
            raise upstream(f"gateway cluster status is unavailable: {exc}") from exc
        if not isinstance(data, dict):
            raise upstream("gateway cluster status is not a JSON object")
        return data

    def meta_health(self, address: str) -> dict[str, Any] | None:
        try:
            response = self.http.get(f"http://{address}/health")
            return response.json() if response.status_code == 200 else None
        except Exception:
            return None

    def _meta_address(self, node_id: str) -> str | None:
        for address in self.settings.meta_http_addrs:
            if address.rpartition(":")[0] == node_id:
                return address
        return None

    def meta_leaders(self) -> list[dict[str, Any]]:
        addresses = self.settings.meta_http_addrs
        with ThreadPoolExecutor(max_workers=len(addresses)) as pool:
            results = list(pool.map(self.meta_health, addresses))
        leaders = [r for r in results if r and str(r.get("role", "")).upper() == "LEADER"]
        return sorted(leaders, key=lambda r: int(r.get("term") or 0), reverse=True)

    def find_leader(self) -> Leader:
        """Ask the gateway (as the contract says), then confirm with the node itself."""
        gateway_error = ""
        try:
            nodes = [n for n in self.cluster_status().get("raft_nodes") or []
                     if isinstance(n, dict) and n.get("alive") and str(n.get("role", "")).lower() == "leader"]
        except ChaosError as exc:
            nodes, gateway_error = [], exc.message
        nodes.sort(key=lambda n: int(n.get("term") or 0), reverse=True)
        if nodes:
            node_id = str(nodes[0].get("node_id") or "")
            address = self._meta_address(node_id)
            if address is None:
                return Leader(node_id, int(nodes[0].get("term") or 0), "gateway", False)
            health = self.meta_health(address)
            if health and str(health.get("role", "")).upper() == "LEADER":
                return Leader(node_id, int(health.get("term") or 0), "gateway", True)
        # The gateway view is up to a second stale; fall back to asking every Meta node.
        leaders = self.meta_leaders()
        if leaders:
            return Leader(str(leaders[0].get("node_id")), int(leaders[0].get("term") or 0), "meta", True)
        suffix = f" (gateway: {gateway_error})" if gateway_error else ""
        raise conflict("no Raft leader is currently elected" + suffix)

    def find_shard_node(self, kind: str, role: str, shard: str) -> str:
        key = "kv_nodes" if kind == "kv" else "vector_nodes"
        for item in self.cluster_status().get("shards") or []:
            if str(item.get("shard_id", "")).lower() != shard.lower():
                continue
            for node in item.get(key) or []:
                if node.get("alive") and str(node.get("role", "")).upper() == role.upper():
                    return str(node["node_id"])
            raise conflict(f"{shard} has no alive {kind} {role.lower()}")
        raise not_found(f"{shard} is not in the cluster topology")

    def wait_ready(self, manager: ContainerManager, container: Any, service: str, timeout_s: float) -> tuple[bool, float]:
        """Running plus (when known) HTTP /health 200, polled every 200 ms."""
        started = time.monotonic()
        url = health_url(service)
        while True:
            ready = manager.reload(container) == "running"
            if ready and url:
                try:
                    ready = self.http.get(url).status_code == 200
                except Exception:
                    ready = False
            elapsed = time.monotonic() - started
            if ready or elapsed >= timeout_s:
                return ready, elapsed * 1000
            time.sleep(0.2)
