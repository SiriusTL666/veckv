"""The gateway's write fan-out and scatter-gather search, driven from the client with precomputed embeddings.

Purpose: measure how the sharded storage tier (KV + vector shards) scales with the shard count without the
single stateless embedder in the path. Each write goes to the shard chosen by the same consistent-hash ring
as the gateway and writes KV and vector primaries concurrently (SYNC); each search fans out SearchTopK to every
shard primary, merges the global Top-K and fills documents with BatchGet - the gateway pipeline minus `Embed`.
"""

from __future__ import annotations

import json
from typing import Any

from veckv_bench.config import Endpoints
from veckv_bench.nodes import channel, kv_pb2, kv_pb2_grpc, vector_pb2, vector_pb2_grpc
from veckv_bench.ring import HashRing


def routes_from_status(endpoints: Endpoints, status: dict[str, Any]) -> dict[str, tuple[str, str]]:
    """shard -> (KV primary gRPC address, vector primary gRPC address) as seen from this machine."""
    routes = {}
    for shard in status["shards"]:
        kv = next(n["node_id"] for n in shard["kv_nodes"] if n["alive"] and n["role"].upper() == "PRIMARY")
        vec = next(n["node_id"] for n in shard["vector_nodes"] if n["alive"] and n["role"].upper() == "PRIMARY")
        routes[shard["shard_id"]] = (endpoints.grpc(kv), endpoints.grpc(vec))
    return routes


class DataPlane:
    def __init__(self, routes: dict[str, tuple[str, str]], timeout: float = 5.0):
        self.timeout = timeout
        self.routes = {shard: (kv_pb2_grpc.KVServiceStub(channel(kv)), vector_pb2_grpc.VectorServiceStub(channel(vec)))
                       for shard, (kv, vec) in routes.items()}
        self.ring = HashRing(sorted(self.routes))

    def write(self, doc_id: str, text: str, metadata: dict[str, Any], vector: list[float]) -> bool:
        kv, vec = self.routes[self.ring.get(doc_id)]
        put = kv.Put.future(kv_pb2.PutRequest(doc_id=doc_id, text=text, metadata_json=json.dumps(metadata),
                                              replication_mode=kv_pb2.REPL_SYNC), timeout=self.timeout)
        upsert = vec.UpsertVector.future(vector_pb2.UpsertVectorRequest(doc_id=doc_id, vector=vector,
                                                                        replication_mode=vector_pb2.REPL_SYNC),
                                         timeout=self.timeout)
        return put.result().ok and upsert.result().ok

    def search(self, query: list[float], top_k: int = 10) -> list[str]:
        request = vector_pb2.SearchTopKRequest(query_vector=query, top_k=top_k, index_type=vector_pb2.INDEX_HNSW)
        scattered = {shard: vec.SearchTopK.future(request, timeout=self.timeout) for shard, (_, vec) in self.routes.items()}
        hits = sorted(((h.score, h.doc_id, shard) for shard, f in scattered.items() for h in f.result().hits),
                      key=lambda item: (-item[0], item[1]))[:top_k]
        by_shard: dict[str, list[str]] = {}
        for _, doc_id, shard in hits:
            by_shard.setdefault(shard, []).append(doc_id)
        gathered = [self.routes[shard][0].BatchGet.future(kv_pb2.BatchGetRequest(doc_ids=ids), timeout=self.timeout)
                    for shard, ids in by_shard.items()]
        for future in gathered:
            future.result()
        return [doc_id for _, doc_id, _ in hits]
