"""In-memory fakes for the Docker SDK and the gateway/Meta HTTP endpoints.

The suite proves every HTTP route without Docker, the gateway, or any teammate service.
"""

from __future__ import annotations

import hashlib
import json
from types import SimpleNamespace

import httpx
import pytest
from docker import errors as docker_errors
from fastapi.testclient import TestClient

from chaos_agent.app import create_app
from chaos_agent.cluster import ClusterProbe
from chaos_agent.config import Settings
from chaos_agent.docker_ops import ContainerManager

NO_TC = b'OCI runtime exec failed: exec failed: unable to start container process: exec: "tc": executable file not found in $PATH: unknown'


class FakeContainer:
    def __init__(self, name: str, status: str = "running", project: str = "veckv", has_tc: bool = True):
        self.name_ = name
        self.id = hashlib.sha1(name.encode()).hexdigest()
        self.state = status
        self.labels = {"com.docker.compose.project": project,
                       "com.docker.compose.service": name.removeprefix("veckv-")} if project else {}
        self.has_tc = has_tc
        self.starts = 1
        self.qdisc: list[str] | None = None
        self.exec_calls: list[list[str]] = []
        self.attrs: dict = {}
        self.reload()

    def reload(self) -> None:
        self.attrs = {"Id": self.id, "Name": "/" + self.name_, "Image": "sha256:" + self.name_,
                      "Config": {"Labels": self.labels},
                      "State": {"Status": self.state, "StartedAt": f"start-{self.starts}"}}

    def summary(self) -> SimpleNamespace:
        return SimpleNamespace(id=self.id, attrs={
            "Id": self.id, "Names": ["/" + self.name_], "Image": "sha256:" + self.name_, "State": self.state,
            "Status": "Up 2 minutes (healthy)" if self.state == "running" else "Exited (137)", "Labels": self.labels})

    def kill(self) -> None:
        self.state, self.qdisc = "exited", None

    def start(self) -> None:
        self.state, self.qdisc = "running", None
        self.starts += 1

    def restart(self, timeout=None) -> None:
        self.start()

    def unpause(self) -> None:
        self.state = "running"

    def apply_tc(self, args: list[str]) -> tuple[int, bytes]:
        if args[1] == "del":
            if self.qdisc is None:
                return 2, b"Error: Cannot delete qdisc with handle of zero."
            self.qdisc = None
            return 0, b""
        self.qdisc = args
        return 0, b""

    def exec_run(self, cmd, user=None, privileged=False):
        self.exec_calls.append(cmd)
        if not self.has_tc:
            return SimpleNamespace(exit_code=127, output=NO_TC)
        code, output = self.apply_tc(cmd[1:])
        return SimpleNamespace(exit_code=code, output=output)


class FakeContainers:
    def __init__(self) -> None:
        self.items: dict[str, FakeContainer] = {}
        self.runs: list[dict] = []

    def add(self, container: FakeContainer) -> FakeContainer:
        self.items[container.name_] = container
        return container

    def list(self, all=False, sparse=False, filters=None):
        sub = (filters or {}).get("name", "")
        return [c.summary() for c in self.items.values() if sub in c.name_ and (all or c.state == "running")]

    def get(self, key: str) -> FakeContainer:
        for container in self.items.values():
            if container.name_ == key or container.id.startswith(key):
                container.reload()  # like a real inspect: always fresh attrs
                return container
        raise docker_errors.NotFound(f"No such container: {key}")

    def run(self, image, command, entrypoint, network_mode, cap_add, user, remove, stdout, stderr, labels):
        self.runs.append({"image": image, "command": command, "entrypoint": entrypoint,
                          "network_mode": network_mode, "cap_add": cap_add})
        target = self.get(network_mode.split(":", 1)[1])
        code, output = target.apply_tc(command)
        if code:
            raise docker_errors.ContainerError(target, code, " ".join(command), image, output)
        return b""


class FakeDocker:
    def __init__(self) -> None:
        self.containers = FakeContainers()
        self.up = True

    def ping(self) -> bool:
        if not self.up:
            raise ConnectionError("socket unavailable")
        return True


class FakeCluster:
    """Mutable gateway status + Meta /health + data-node /health answers."""

    def __init__(self) -> None:
        self.raft = {"meta-1": ("FOLLOWER", 3), "meta-2": ("LEADER", 3), "meta-3": ("FOLLOWER", 3)}
        self.gateway_leader = "meta-2"
        self.gateway_up = True
        self.healthy: set[str] = set()
        self.unhealthy: set[str] = set()
        self.shards = [{
            "shard_id": "shard-1",
            "kv_nodes": [{"node_id": "kv-s1-p", "alive": True, "role": "PRIMARY"},
                         {"node_id": "kv-s1-r", "alive": True, "role": "REPLICA"}],
            "vector_nodes": [{"node_id": "vec-s1-p", "alive": True, "role": "PRIMARY"},
                             {"node_id": "vec-s1-r", "alive": True, "role": "REPLICA"}],
        }]

    def handler(self, request: httpx.Request) -> httpx.Response:
        host, path = request.url.host, request.url.path
        if host == "gateway" and path == "/api/v1/cluster/status":
            if not self.gateway_up:
                return httpx.Response(503, json={"error": "gateway backend is unavailable"})
            nodes = [{"node_id": n, "alive": True, "term": t,
                      "role": "leader" if n == self.gateway_leader else "follower"} for n, (_, t) in self.raft.items()]
            return httpx.Response(200, json={"raft_nodes": nodes, "shards": self.shards})
        if host.startswith("meta-") and path == "/health":
            if host not in self.raft:
                raise httpx.ConnectError("down", request=request)
            role, term = self.raft[host]
            return httpx.Response(200, json={"status": "ok", "node_id": host, "role": role, "term": term})
        if path == "/health":
            return httpx.Response(503 if host in self.unhealthy else 200, json={"status": "ok", "node_id": host})
        return httpx.Response(404)


@pytest.fixture
def docker_client() -> FakeDocker:
    client = FakeDocker()
    for name in ("meta-1", "meta-2", "meta-3", "gateway", "embedder", "kv-s1-p", "kv-s1-r", "web-console"):
        client.containers.add(FakeContainer("veckv-" + name))
    for name in ("vec-s1-p", "vec-s1-r"):
        client.containers.add(FakeContainer("veckv-" + name, has_tc=False))
    client.containers.add(FakeContainer("veckv-chaos-agent"))
    client.containers.add(FakeContainer("veckv-other", project="someone-else"))  # another compose project
    client.containers.add(FakeContainer("redis-prod", project=""))                # unrelated container
    return client


@pytest.fixture
def cluster() -> FakeCluster:
    return FakeCluster()


@pytest.fixture
def make_client(docker_client, cluster):
    def factory(**overrides) -> TestClient:
        settings = Settings(restart_wait_s=1.0, **overrides)
        self_id = docker_client.containers.items["veckv-chaos-agent"].id[:12]
        manager = ContainerManager(settings, lambda: docker_client, self_id=self_id)
        probe = ClusterProbe(settings, httpx.Client(transport=httpx.MockTransport(cluster.handler)))
        return TestClient(create_app(settings, manager=manager, probe=probe))
    return factory


@pytest.fixture
def client(make_client) -> TestClient:
    return make_client()


def body(response: httpx.Response) -> dict:
    return json.loads(response.content)
