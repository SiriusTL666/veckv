"""Direct gRPC access to Meta, KV and Vector nodes through the shared stubs in gen/python.

Used for checks the gateway REST API cannot express: Meta-KV writes during elections and
replica-by-replica data comparison after a failover.
"""

from __future__ import annotations

import hashlib
import struct
import sys
from typing import Any

import grpc

from veckv_bench.config import REPO_ROOT, Endpoints

sys.path.insert(0, str(REPO_ROOT / "gen" / "python"))  # flat imports: `import kv_pb2`
import kv_pb2  # noqa: E402
import kv_pb2_grpc  # noqa: E402
import meta_pb2  # noqa: E402
import meta_pb2_grpc  # noqa: E402
import vector_pb2  # noqa: E402
import vector_pb2_grpc  # noqa: E402

_OPTIONS = [("grpc.max_receive_message_length", 256 << 20), ("grpc.enable_http_proxy", 0)]
_channels: dict[str, grpc.Channel] = {}


def channel(address: str) -> grpc.Channel:
    if address not in _channels:
        _channels[address] = grpc.insecure_channel(address, options=_OPTIONS)
    return _channels[address]


class Nodes:
    def __init__(self, endpoints: Endpoints, timeout: float = 2.0):
        self.endpoints = endpoints
        self.timeout = timeout

    # ---------- Meta ----------
    def meta(self, node: str) -> meta_pb2_grpc.MetaServiceStub:
        return meta_pb2_grpc.MetaServiceStub(channel(self.endpoints.grpc(node)))

    def raft_status(self, node: str) -> dict[str, Any]:
        status = self.meta(node).GetRaftStatus(meta_pb2.GetRaftStatusRequest(), timeout=self.timeout)
        return {"node_id": status.node_id, "role": meta_pb2.RaftRole.Name(status.role).removeprefix("RAFT_"),
                "term": status.term, "leader_id": status.leader_id, "commit_index": status.commit_index,
                "last_applied": status.last_applied, "log_length": status.log_length}

    def meta_put(self, node: str, key: str, value: bytes, timeout: float | None = None) -> bool:
        reply = self.meta(node).MetaPut(meta_pb2.MetaPutRequest(key=key, value=value), timeout=timeout or self.timeout)
        return reply.ok

    def meta_get(self, node: str, key: str, timeout: float | None = None) -> bytes | None:
        reply = self.meta(node).MetaGet(meta_pb2.MetaGetRequest(key=key), timeout=timeout or self.timeout)
        return reply.value if reply.found else None

    def topology(self, node: str) -> dict[str, Any]:
        topo = self.meta(node).GetClusterTopology(meta_pb2.GetTopologyRequest(), timeout=self.timeout)
        return {"version": topo.version, "leader_id": topo.leader_id, "term": topo.term,
                "shards": {s.shard_id: sorted(n.node_id for n in [*s.kv_nodes, *s.vector_nodes]) for s in topo.shards}}

    def roles(self, node: str, timeout: float = 0.5) -> dict[str, tuple[bool, str]]:
        """node_id -> (alive, PRIMARY|REPLICA) straight from the Meta routing table."""
        topo = self.meta(node).GetClusterTopology(meta_pb2.GetTopologyRequest(), timeout=timeout)
        return {n.node_id: (n.alive, meta_pb2.NodeRole.Name(n.role).removeprefix("ROLE_")) for n in topo.all_nodes}

    # ---------- KV ----------
    def kv(self, node: str) -> kv_pb2_grpc.KVServiceStub:
        return kv_pb2_grpc.KVServiceStub(channel(self.endpoints.grpc(node)))

    def kv_stats(self, node: str) -> dict[str, Any]:
        stats = self.kv(node).GetStats(kv_pb2.KVStatsRequest(), timeout=self.timeout)
        return {"node_id": stats.node_id, "role": stats.role, "doc_count": stats.doc_count, "last_seq": stats.last_seq}

    def kv_wal(self, node: str) -> list[tuple]:
        reply = self.kv(node).SyncFromSeq(kv_pb2.SyncFromSeqRequest(requester_id="bench-chaos", from_seq=0),
                                          timeout=30)
        return [(e.seq, e.op, e.doc.doc_id, e.doc.text, e.doc.metadata_json) for e in reply.entries]

    def kv_docs(self, node: str, doc_ids: list[str]) -> dict[str, tuple]:
        docs: dict[str, tuple] = {}
        for start in range(0, len(doc_ids), 500):
            reply = self.kv(node).BatchGet(kv_pb2.BatchGetRequest(doc_ids=doc_ids[start:start + 500]), timeout=30)
            docs.update({d.doc_id: (d.text, d.metadata_json, d.seq) for d in reply.docs})
        return docs

    # ---------- Vector ----------
    def vec(self, node: str) -> vector_pb2_grpc.VectorServiceStub:
        return vector_pb2_grpc.VectorServiceStub(channel(self.endpoints.grpc(node)))

    def vec_stats(self, node: str) -> dict[str, Any]:
        stats = self.vec(node).GetStats(vector_pb2.VectorStatsRequest(), timeout=self.timeout)
        return {"node_id": stats.node_id, "role": stats.role, "vector_count": stats.vector_count,
                "last_seq": stats.last_seq}

    def vec_wal(self, node: str) -> list[tuple]:
        """Whole vector WAL, paged (the server returns at most 512 entries per call)."""
        entries: list[tuple] = []
        cursor = 0
        while True:
            reply = self.vec(node).SyncFromSeq(
                vector_pb2.SyncVectorsRequest(requester_id="bench-chaos", from_seq=cursor), timeout=30)
            for e in reply.entries:
                digest = hashlib.sha1(struct.pack(f"<{len(e.vector)}f", *e.vector)).hexdigest()[:16]
                entries.append((e.seq, e.op, e.doc_id, digest))
            if not reply.entries or reply.entries[-1].seq >= reply.latest_seq:
                return entries
            cursor = reply.entries[-1].seq

    def embed(self, texts: list[str]) -> list[list[float]]:
        stub = vector_pb2_grpc.EmbedderServiceStub(channel(self.endpoints.grpc("embedder")))
        reply = stub.Embed(vector_pb2.EmbedRequest(texts=texts), timeout=120)
        return [list(v.values) for v in reply.embeddings]
