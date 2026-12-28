"""Pipe to docker exec -i <container> python - <shard|embedder>.

For an isolated, disposable volume, run "shard seed" once on the empty
primary, then "shard verify" after recreating the container with that volume.
"""

import json
import os
import sys
from urllib.request import urlopen

import grpc
import numpy as np
from grpc_health.v1 import health_pb2, health_pb2_grpc

from vec import vector_pb2 as pb
from vec import vector_pb2_grpc as rpc


def localhost(key, default):
    return "127.0.0.1:" + os.getenv(key, default).rsplit(":", 1)[-1]


def check_persistence(client, stats, action):
    vector = [3.0] + [0.0] * (stats.dim - 1)
    if action == "seed":
        if stats.role != "PRIMARY" or stats.last_seq or stats.vector_count:
            raise SystemExit("Seed requires an empty PRIMARY on a disposable volume")
        for seq, doc in enumerate(("smoke-keep", "smoke-delete"), 1):
            result = client.UpsertVector(pb.UpsertVectorRequest(
                doc_id=doc, vector=vector, replication_mode=pb.REPL_ASYNC,
            ), timeout=2)
            assert result.ok and result.seq == seq and not result.replicated, result
        result = client.DeleteVector(pb.DeleteVectorRequest(
            doc_id="smoke-delete", replication_mode=pb.REPL_ASYNC,
        ), timeout=2)
        assert result.ok and result.seq == 3 and not result.replicated, result
        stats = client.GetStats(pb.VectorStatsRequest(), timeout=2)
    assert (stats.last_seq, stats.vector_count) == (3, 1), stats
    for kind in (pb.INDEX_FLAT, pb.INDEX_HNSW):
        result = client.SearchTopK(pb.SearchTopKRequest(
            query_vector=vector, top_k=2, index_type=kind,
        ), timeout=2)
        assert [hit.doc_id for hit in result.hits] == ["smoke-keep"], result
        np.testing.assert_allclose(result.hits[0].score, 1, atol=1e-6)
    print(action, "FLAT and HNSW OK, deleted document absent")
    return stats


def main(kind, action=None):
    if (kind, action) not in {
        ("embedder", None), ("shard", None), ("shard", "seed"), ("shard", "verify"),
    }:
        raise SystemExit("Expected embedder or shard [seed|verify]")
    embed = kind == "embedder"
    addr = localhost("GRPC_ADDR", "7200" if embed else "7000")
    http = localhost("HTTP_ADDR", "7201" if embed else "7100")
    with grpc.insecure_channel(addr) as channel:
        grpc.channel_ready_future(channel).result(timeout=30)
        health_rpc = health_pb2_grpc.HealthStub(channel)
        service = "EmbedderService" if embed else "VectorService"
        for name in ("", pb.DESCRIPTOR.services_by_name[service].full_name):
            probe = health_rpc.Check(health_pb2.HealthCheckRequest(service=name), timeout=2)
            assert probe.status == health_pb2.HealthCheckResponse.SERVING
        print(service, "grpc.health.v1 SERVING")
        with urlopen(f"http://{http}/health", timeout=2) as response:
            health = json.load(response)
            assert response.status == 200 and health["status"] == "ok"
        if embed:
            client = rpc.EmbedderServiceStub(channel)
            chinese = "Raft \u5982\u4f55\u9632\u6b62\u8111\u88c2\uff1f"
            reply = client.Embed(
                pb.EmbedRequest(texts=[chinese, "vector search", chinese]), timeout=5,
            )
            matrix = np.array([item.values for item in reply.embeddings])
            assert matrix.shape == (3, 512) and reply.dim == 512 and reply.latency_ms >= 0
            assert np.isfinite(matrix).all() and matrix[0] @ matrix[1] < 0.999
            np.testing.assert_allclose(matrix[0], matrix[2], atol=1e-6)
            np.testing.assert_allclose(np.linalg.norm(matrix, axis=1), 1, atol=1e-5)
            assert health["node_id"] == health["role"] == "embedder"
            print(health, matrix.shape, reply.latency_ms, "ms")
        else:
            client = rpc.VectorServiceStub(channel)
            stats = client.GetStats(pb.VectorStatsRequest(), timeout=2)
            assert stats.node_id == health["node_id"] and stats.role == health["role"]
            assert stats.dim > 0
            if action:
                stats = check_persistence(client, stats, action)
            print(health, stats)


if __name__ == "__main__":
    main(*sys.argv[1:])
