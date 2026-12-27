import json
import os
from contextlib import contextmanager
from dataclasses import replace
from urllib.request import urlopen

import grpc
import numpy as np
import pytest
from grpc_health.v1 import health_pb2, health_pb2_grpc

from vec import vector_pb2 as pb
from vec import vector_pb2_grpc as rpc
from vec.embedder import MAX_TEXTS, load_model, make_server


@contextmanager
def client(model):
    with make_server(model, "127.0.0.1:0", "127.0.0.1:0") as server:
        with urlopen(f"http://127.0.0.1:{server.http_port}/health", timeout=2) as response:
            assert response.status == 200
            assert json.load(response) == {"status": "ok", "node_id": "embedder", "role": "embedder"}
        with grpc.insecure_channel(f"127.0.0.1:{server.grpc_port}") as channel:
            check = health_pb2_grpc.HealthStub(channel).Check
            for service in ("", "veckv.vector.EmbedderService"):
                status = check(health_pb2.HealthCheckRequest(service=service), timeout=2)
                assert status.status == health_pb2.HealthCheckResponse.SERVING
            yield rpc.EmbedderServiceStub(channel)


def embed(stub, texts):
    reply = stub.Embed(pb.EmbedRequest(texts=texts), timeout=10)
    assert reply.dim == 512 and reply.latency_ms >= 0
    assert len(reply.embeddings) == len(texts)
    if not texts:
        return
    matrix = np.array([item.values for item in reply.embeddings], dtype=np.float32)
    assert matrix.shape == (len(texts), 512)
    assert np.isfinite(matrix).all()
    np.testing.assert_allclose(np.linalg.norm(matrix, axis=1), 1, atol=1e-6)
    return matrix


def test_embed_contract():
    class Model:
        def embed(self, texts, batch_size):
            assert texts
            for text in texts:
                if text == "missing":
                    continue
                row = np.zeros(511 if text == "short" else 512, np.float32)
                row[0] = float(text) if text != "short" else 1
                yield row

    with client(Model()) as stub:
        embed(stub, [])
        rows = embed(stub, ["5", "-1", "2"])
        np.testing.assert_array_equal(rows[:, 0], [1, -1, 1])
        for bad in ("0", "short", "nan", "inf", "missing"):
            with pytest.raises(grpc.RpcError) as error:
                embed(stub, ["1", bad])
            assert error.value.code() == grpc.StatusCode.INTERNAL
        embed(stub, ["42"])


def test_reject_unreturnable_batch_before_inference():
    with client(None) as stub:
        with pytest.raises(grpc.RpcError) as error:
            embed(stub, ["x"] * (MAX_TEXTS + 1))
        assert error.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED


@pytest.fixture
def offline(monkeypatch):
    if os.getenv("RUN_MODEL_TESTS") != "1":
        pytest.skip("Requires prefetched ONNX model")
    import requests

    def no_http(*args, **kwargs):
        pytest.fail("Unexpected network request during local model initialization or inference")

    monkeypatch.setattr(requests.Session, "request", no_http)
    monkeypatch.setenv("HF_HUB_OFFLINE", "1")


@pytest.mark.model
def test_missing_model_fails_offline(offline, tmp_path, monkeypatch):
    monkeypatch.setenv("FASTEMBED_CACHE_PATH", str(tmp_path))
    with pytest.raises(FileNotFoundError, match="Missing model"):
        load_model()


@pytest.mark.model
def test_real_onnx_model(offline):
    texts = [
        "Raft 如何防止脑裂？", "A replica catches up after restart.", "中国", "分布式系统与日志复制" * 80
    ]
    with client(load_model()) as stub:
        embed(stub, [])
        rows = embed(stub, texts)
        singles = np.vstack([embed(stub, [text]) for text in texts])
        np.testing.assert_allclose(rows, singles, atol=1e-6)
        reordered = embed(stub, [texts[1], texts[0], texts[1]])
        np.testing.assert_allclose(reordered, rows[[1, 0, 1]], atol=1e-6)
        cosine = rows @ rows.T
        assert np.abs(cosine).max() <= 1 + 1e-6
        assert cosine[0, 1] < 0.999


@pytest.mark.model
def test_real_embedding_to_shard(offline, tmp_path):
    from vec.config import Settings
    from vec.shard import Node

    settings = replace(
        Settings.from_env({"DATA_DIR": str(tmp_path)}),
        grpc_addr="127.0.0.1:0", http_addr="127.0.0.1:0",
    )
    texts = ["Raft 将日志复制到其他节点", "An apple grows on a tree."]
    with client(load_model()) as encoder, Node(settings) as node:
        with grpc.insecure_channel(f"127.0.0.1:{node.grpc_port}") as channel:
            shard = rpc.VectorServiceStub(channel)
            for doc, row in zip(("raft", "tree"), embed(encoder, texts)):
                result = shard.UpsertVector(
                    pb.UpsertVectorRequest(doc_id=doc, vector=row), timeout=2,
                )
                assert result.ok
            query = embed(encoder, [texts[0]])[0]
            for kind in (pb.INDEX_FLAT, pb.INDEX_HNSW):
                reply = shard.SearchTopK(pb.SearchTopKRequest(
                    query_vector=query, index_type=kind, top_k=1,
                ), timeout=2)
                assert reply.hits[0].doc_id == "raft"
                assert reply.hits[0].score == pytest.approx(1, abs=2e-6)
