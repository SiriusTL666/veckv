"""Where the cluster lives, following the frozen port table in AGENTS.md.

ADDRESS_MODE=host    (default) talk to the published host ports, e.g. kv-s1-p -> localhost:6001
ADDRESS_MODE=network run inside the compose network, e.g. kv-s1-p -> kv-s1-p:6000
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

BENCH_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH_DIR.parent
RESULTS_DIR = BENCH_DIR / "results"
DATASET_DIR = BENCH_DIR / "dataset"

# service -> (internal gRPC port, internal HTTP port, host gRPC port, host HTTP port)
PORTS = {
    "meta-1": (5000, 5100, 5001, 5101), "meta-2": (5000, 5100, 5002, 5102), "meta-3": (5000, 5100, 5003, 5103),
    "kv-s1-p": (6000, 6100, 6001, 6101), "kv-s1-r": (6000, 6100, 6002, 6102),
    "kv-s2-p": (6000, 6100, 6003, 6103), "kv-s2-r": (6000, 6100, 6004, 6104),
    "vec-s1-p": (7000, 7100, 7001, 7101), "vec-s1-r": (7000, 7100, 7002, 7102),
    "vec-s2-p": (7000, 7100, 7003, 7103), "vec-s2-r": (7000, 7100, 7004, 7104),
    "embedder": (7200, 7201, 7200, 7201),
    # bench-only shard-3/4 nodes (compose/docker-compose.scale.yml)
    "kv-s3-p": (6000, 6100, 6005, 6105), "kv-s3-r": (6000, 6100, 6006, 6106),
    "kv-s4-p": (6000, 6100, 6007, 6107), "kv-s4-r": (6000, 6100, 6008, 6108),
    "vec-s3-p": (7000, 7100, 7005, 7105), "vec-s3-r": (7000, 7100, 7006, 7106),
    "vec-s4-p": (7000, 7100, 7007, 7107), "vec-s4-r": (7000, 7100, 7008, 7108),
}
META_NODES = ("meta-1", "meta-2", "meta-3")


@dataclass(frozen=True)
class Endpoints:
    gateway: str = "http://localhost:8080"
    chaos: str = "http://localhost:8090"
    mode: str = "host"
    host: str = "localhost"
    extra: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_env(cls, gateway: str | None = None, chaos: str | None = None) -> "Endpoints":
        mode = os.environ.get("ADDRESS_MODE", "host").strip().lower()
        if mode not in ("host", "network"):
            raise ValueError("ADDRESS_MODE must be host or network")
        default_gw = "http://gateway:8080" if mode == "network" else "http://localhost:8080"
        default_chaos = "http://chaos-agent:8090" if mode == "network" else "http://localhost:8090"
        return cls(
            gateway=(gateway or os.environ.get("GATEWAY_URL") or default_gw).rstrip("/"),
            chaos=(chaos or os.environ.get("CHAOS_URL") or default_chaos).rstrip("/"),
            mode=mode,
            host=os.environ.get("CLUSTER_HOST", "localhost"),
        )

    def grpc(self, service: str) -> str:
        if service in self.extra:
            return self.extra[service]
        internal, _, host_port, _ = PORTS[service]
        return f"{service}:{internal}" if self.mode == "network" else f"{self.host}:{host_port}"

    def http(self, service: str) -> str:
        _, internal, _, host_port = PORTS[service]
        return f"http://{service}:{internal}" if self.mode == "network" else f"http://{self.host}:{host_port}"
