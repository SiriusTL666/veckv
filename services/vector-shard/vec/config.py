"""Validate startup settings and keep runtime choices separate from the WAL."""

import json
import os
from dataclasses import asdict, dataclass
from pathlib import Path

from vec import vector_pb2 as pb
from vec.runtime import address
from vec.wal import atomic_write


def role_name(value: str) -> str:
    role = value.strip().upper().removeprefix("ROLE_")
    if role not in ("PRIMARY", "REPLICA"):
        raise ValueError("role must be PRIMARY or REPLICA")
    return role


@dataclass(frozen=True)
class Options:
    role: str = "PRIMARY"
    peer: str = ""
    index_type: int = pb.INDEX_HNSW
    replication_mode: int = pb.REPL_SYNC

    def __post_init__(self):
        if self.role not in ("PRIMARY", "REPLICA"):
            raise ValueError("invalid role")
        if self.peer:
            address(self.peer)
        if self.index_type not in (pb.INDEX_HNSW, pb.INDEX_FLAT):
            raise ValueError("unknown index_type")
        if self.replication_mode not in (pb.REPL_SYNC, pb.REPL_ASYNC):
            raise ValueError("unknown replication_mode")


@dataclass(frozen=True)
class Settings:
    node_id: str
    shard_id: str
    dim: int
    data_dir: Path
    grpc_addr: str
    http_addr: str
    advertise: str
    meta: tuple[str, ...]
    initial: Options

    @classmethod
    def from_env(cls, env=os.environ):
        node = env.get("NODE_ID", "vec-s1-p").strip()
        shard = env.get("SHARD_ID", "shard-1").strip()
        dim = int(env.get("VECTOR_DIM", "512"))
        directory = env.get("DATA_DIR", "/data")
        if not node or not shard or not directory.strip():
            raise ValueError("NODE_ID, SHARD_ID and DATA_DIR must not be blank")
        if not 1 <= dim <= 65536:
            raise ValueError("VECTOR_DIM must be in [1, 65536]")
        grpc = env.get("GRPC_ADDR", "0.0.0.0:7000")
        http = env.get("HTTP_ADDR", "0.0.0.0:7100")
        _, port = address(grpc, bind=True)
        address(http, bind=True)
        advertise = env.get("ADVERTISE_ADDR", f"{node}:{port}")
        address(advertise)
        raw = env.get("META_ADDRS", "").strip()
        meta = tuple(item.strip() for item in raw.split(",")) if raw else ()
        for addr in meta:
            address(addr)
        initial = Options(
            role_name(env.get("ROLE", "PRIMARY")),
            env.get("PEER_ADDR", "").strip(),
            pb.IndexType.Value("INDEX_" + env.get("INDEX_TYPE", "HNSW").upper()),
            pb.ReplicationMode.Value("REPL_" + env.get("REPLICATION_MODE", "SYNC").upper()),
        )
        if initial.peer == advertise:
            raise ValueError("PEER_ADDR points to self")
        return cls(node, shard, dim, Path(directory), grpc, http, advertise, meta, initial)

    @property
    def http_advertise(self):
        host, _ = address(self.advertise)
        _, port = address(self.http_addr, bind=True)
        return f"{host}:{port}"

    @property
    def identity(self):
        return {"node_id": self.node_id, "shard_id": self.shard_id, "dim": self.dim}

    def save(self, options):
        state = dict(self.identity, options=asdict(options))
        atomic_write(self.data_dir / "state.json", json.dumps(state).encode())

    def load(self):
        self.data_dir.mkdir(parents=True, exist_ok=True)
        path = self.data_dir / "state.json"
        if not path.exists():
            wal = self.data_dir / "vectors.wal"
            if wal.exists() and wal.stat().st_size:
                raise ValueError("state.json missing: cannot establish ownership of existing WAL")
            self.save(self.initial)
            return self.initial
        state = json.loads(path.read_bytes())
        if any(state[key] != value for key, value in self.identity.items()):
            raise ValueError("DATA_DIR belongs to another node, shard or dimension")
        values = state["options"]
        values["peer"] = values["peer"] or self.initial.peer
        if values["peer"] == self.advertise:
            raise ValueError("persisted peer points to self")
        return Options(**values)
