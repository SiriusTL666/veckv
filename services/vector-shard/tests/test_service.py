"""Exercise the frozen protocol over real loopback sockets, including restarts."""

import json
import os
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from urllib.request import urlopen

import grpc
import pytest
from grpc_health.v1 import health_pb2, health_pb2_grpc

from vec import vector_pb2 as pb
from vec import vector_pb2_grpc as rpc
from vec.config import Settings
from vec.shard import Node, VectorService


def endpoint():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


@contextmanager
def running(folder, name="p", addr=None, peer="", role="PRIMARY"):
    addr = addr or endpoint()
    http = endpoint()
    settings = Settings.from_env(dict(
        NODE_ID=name, SHARD_ID="test", VECTOR_DIM="2", ROLE=role, GRPC_ADDR=addr,
        ADVERTISE_ADDR=addr, HTTP_ADDR=http, PEER_ADDR=peer, DATA_DIR=str(folder / name),
    ))
    with Node(settings) as node, grpc.insecure_channel(addr) as channel:
        with urlopen(f"http://{http}/health", timeout=2) as response:
            assert response.status == 200
            assert json.load(response) == {
                "status": "ok", "node_id": name, "role": node.state.stats().role,
            }
        stub = rpc.VectorServiceStub(channel)
        yield stub


def eventually(check, timeout=7):
    end = time.monotonic() + timeout
    while not check():
        if time.monotonic() > end:
            pytest.fail("nodes failed to converge")
        time.sleep(0.04)


def stats(client):
    return client.GetStats(pb.VectorStatsRequest(), timeout=2)


def put(client, doc, vector=(3, 4), mode=pb.REPL_SYNC):
    return client.UpsertVector(pb.UpsertVectorRequest(
        doc_id=doc, vector=vector, replication_mode=mode,
    ), timeout=1.5)


def delete(client, doc, mode=pb.REPL_SYNC):
    return client.DeleteVector(pb.DeleteVectorRequest(doc_id=doc, replication_mode=mode), timeout=1.5)


def query(client, kind=pb.INDEX_HNSW, candidates=(), vector=(1, 0), top_k=100):
    result = client.SearchTopK(pb.SearchTopKRequest(
        query_vector=vector, index_type=kind, candidate_doc_ids=candidates, top_k=top_k,
    ), timeout=2)
    assert result.latency_ms >= 0 and result.node_id and result.shard_id == "test"
    return list(result.hits)


def configure(client, **kwargs):
    return client.SetConfig(pb.SetVectorConfigRequest(**kwargs), timeout=2)


def sync(client, cursor=0):
    return client.SyncFromSeq(pb.SyncVectorsRequest(requester_id="reader", from_seq=cursor), timeout=2)


def push(client, entries, primary="p"):
    return client.ReplicateVectors(
        pb.ReplicateVectorsRequest(primary_id=primary, entries=entries), timeout=2,
    )


def test_protocol_validation_and_restart(tmp_path):
    with running(tmp_path) as p:
        assert stats(p) == pb.VectorStatsResponse(
            node_id="p", shard_id="test", dim=2, role="PRIMARY",
            index_type=pb.INDEX_HNSW, replication_mode=pb.REPL_SYNC,
        )
        for bad in ([0, 0], [1], [float("nan"), 0], [0, float("inf")]):
            failure = put(p, "a", bad)
            assert not failure.ok and failure.error
            with pytest.raises(grpc.RpcError) as e:
                query(p, vector=bad)
            assert e.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        for bad in (dict(kind=17), dict(top_k=-1)):
            with pytest.raises(grpc.RpcError) as e:
                query(p, **bad)
            assert e.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        assert not put(p, "a", mode=4).ok
        assert not delete(p, " ").ok
        assert not delete(p, "a", mode=75).ok
        assert not stats(p).last_seq
        writes = [
            put(p, "a"), put(p, "b", (-2, 0)), put(p, "a", (0, -8)), put(p, "c"),
            delete(p, "b"), delete(p, "b"),
        ]
        assert all(r.ok and not r.replicated and r.node_id == "p" for r in writes)
        assert [r.seq for r in writes] == list(range(1, 7))
        assert list(sync(p).entries[0].vector) == [3, 4]
        assert not sync(p, 5).entries[0].vector
        for kind in [pb.INDEX_FLAT, pb.INDEX_HNSW, pb.INDEX_FLAT]:
            assert configure(p, index_type=kind, replication_mode=pb.REPL_ASYNC).ok
            assert stats(p).index_type == kind
            assert query(p, kind, ["a", "a", "b", "unknown"]) == [pb.SearchHit(doc_id="a")]
            assert not query(p, kind, top_k=0)
        before = stats(p)
        assert before.last_seq == 6 and before.vector_count == 2
        assert before.replication_mode == pb.REPL_ASYNC
        expected = [query(p, kind) for kind in (0, 1)]
        for invalid in (dict(index_type=123), dict(replication_mode=2),
                        dict(new_peer_addr="0.0.0.0:123"), dict(new_role="LEADER")):
            res = configure(p, **invalid)
            assert not res.ok and res.error and stats(p) == before
        assert not push(p, sync(p).entries).ok

    with running(tmp_path) as p:
        assert stats(p) == before
        assert [query(p, kind) for kind in (0, 1)] == expected
        assert configure(p, new_role="role_replica").ok
        assert not put(p, "x").ok and not delete(p, "a").ok
    with running(tmp_path) as p:
        assert stats(p).role == "REPLICA"
        assert configure(p, new_role="primary").ok
        assert put(p, "next").seq == 7


def test_sync_async_and_filtered_reads(tmp_path):
    pa, ra = endpoint(), endpoint()
    with running(tmp_path, "p", pa, ra) as p, running(tmp_path, "r", ra, pa, "REPLICA") as r:
        assert configure(p, replication_mode=pb.REPL_ASYNC).ok
        first = put(p, "old")
        assert first.ok and first.replicated
        assert query(r) == query(p)
        assert not put(r, "local").ok and not delete(r, "old").ok
        assert configure(p, replication_mode=pb.REPL_SYNC).ok
        second = put(p, "next", mode=pb.REPL_ASYNC)
        assert second.ok and not second.replicated
        eventually(lambda: stats(r).last_seq == 2)
        deleted = delete(p, "old")
        assert deleted.ok and deleted.replicated and deleted.seq == 3
        for kind in (0, 1):
            assert query(p, kind) == query(r, kind)
            assert not query(r, kind, ["old", "x"])
        whole = sync(r)
        assert [item.seq for item in whole.entries] == [1, 2, 3]
        assert list(sync(p, 1).entries) == list(whole.entries)[1:]
        for cursor in [3, 40]:
            tail = sync(p, cursor)
            assert not tail.entries and tail.latest_seq == 3
        assert push(r, whole.entries).applied_seq == 3
        assert not push(r, [], primary="fake").ok
        assert not push(r, [], primary="").ok
        assert not push(p, [], primary="old").ok
        assert stats(r).vector_count == 1


def test_gap_order_and_batch_atomicity(tmp_path, monkeypatch):
    # Block the background pull so only the explicit replication requests can contribute.
    monkeypatch.setattr("vec.replication._pull", lambda *args: False)
    pa = endpoint()
    with running(tmp_path, "p", pa) as p, running(tmp_path, "r", peer=pa, role="REPLICA") as r:
        put(p, "d")
        put(p, "e")
        delete(p, "d")
        a, b, c = sync(p).entries
        gap = push(r, [b])
        assert not gap.ok and gap.applied_seq == 0 and gap.error
        assert not push(r, [a, c]).ok
        invalid = pb.VectorWalEntry(seq=2, op="UPSERT", doc_id="bad", vector=[0, 0])
        assert not push(r, [a, invalid]).ok
        assert not stats(r).last_seq and not query(r)
        assert push(r, [a, b]).ok
        assert push(r, [a, b]).ok
        assert push(r, [b, c]).applied_seq == 3
        a.doc_id = "conflict"
        assert not push(r, [a]).ok
        assert sync(r) == sync(p)
        assert stats(r).vector_count == 1


def test_restart_passive_pull_without_push(tmp_path):
    pa, ra = endpoint(), endpoint()
    with running(tmp_path, "p", pa) as p:
        put(p, "removed")
        put(p, "changed")
        with running(tmp_path, "r", ra, pa, "REPLICA") as r:
            eventually(lambda: stats(r).last_seq == 2)
        put(p, "changed", (-1, 0))
        delete(p, "removed")
        with running(tmp_path, "r", ra, pa, "REPLICA") as r:
            eventually(lambda: stats(r).last_seq == 4)
            assert sync(r) == sync(p)
            assert query(r) == [pb.SearchHit(doc_id="changed", score=-1)]
            put(p, "periodic")
            eventually(lambda: stats(r).last_seq == 5)


def test_downtime_and_primary_restart_replay_unconfirmed(tmp_path, monkeypatch):
    pa, ra = endpoint(), endpoint()
    with running(tmp_path, "p", pa, ra) as p:
        start = time.monotonic()
        res = put(p, "degraded")
        assert res.ok and not res.replicated
        assert time.monotonic() - start < 1.5
        assert not put(p, "delayed", mode=pb.REPL_ASYNC).replicated
    monkeypatch.setattr("vec.replication._pull", lambda *args: False)
    with running(tmp_path, "r", ra, pa, "REPLICA") as r, running(tmp_path, "p", pa, ra) as p:
        eventually(lambda: stats(r).last_seq == 2)
        assert query(r) == query(p)
        assert delete(p, "delayed").replicated


@pytest.mark.parametrize("new_writes", [0, 1, 2, 3])
def test_demoted_primary_recovers_divergent_suffix(tmp_path, new_writes):
    pa, ra = endpoint(), endpoint()
    with running(tmp_path, "p", pa) as p:
        put(p, "base")
        with running(tmp_path, "r", ra, pa, "REPLICA") as r:
            eventually(lambda: stats(r).last_seq == 1)
        put(p, "old-tail")
        delete(p, "base")
    with running(tmp_path, "r", ra, pa, "REPLICA") as r:
        assert configure(r, new_role="PRIMARY").ok
        for i in range(new_writes):
            assert put(r, f"authoritative-{i}", mode=pb.REPL_ASYNC).seq == 2 + i
        with running(tmp_path, "p", pa) as p:
            assert configure(p, new_role="REPLICA", new_peer_addr=ra).ok
            assert not delete(p, "base").ok
            eventually(lambda: sync(p) == sync(r))
            assert query(p) == query(r)
            assert not query(p, candidates=["old-tail"])
            assert put(r, "after", mode=pb.REPL_ASYNC).ok
            eventually(lambda: sync(p) == sync(r))
        with running(tmp_path, "p", pa) as p:
            assert stats(p).role == "REPLICA"
            eventually(lambda: stats(p).last_seq == stats(r).last_seq)
            assert sync(p) == sync(r)


def test_slow_peer_does_not_block_writes_or_hold_state_lock(tmp_path, monkeypatch):
    pa, ra = endpoint(), endpoint()
    gate = threading.Event()
    entered = threading.Event()

    def slow(self, request, context):
        entered.set()
        gate.wait(3)
        return pb.ReplicateVectorsResponse(ok=False, error="refusing")

    monkeypatch.setattr("vec.shard.VectorService.ReplicateVectors", slow)
    with running(tmp_path, "p", pa, ra) as p, running(tmp_path, "r", ra) as r:
        try:
            begin = time.monotonic()
            result = put(p, "async", mode=pb.REPL_ASYNC)
            assert result.ok and not result.replicated
            assert time.monotonic() - begin < 0.5
            assert entered.wait(2)
            assert stats(p).last_seq == 1 and query(p)
            begin = time.monotonic()
            result = put(p, "sync")
            assert result.ok and not result.replicated and time.monotonic() - begin < 1.5
        finally:
            gate.set()
        assert stats(r).last_seq == 0


def test_paginated_pull_and_concurrency(tmp_path, monkeypatch):
    monkeypatch.setattr("vec.state.PAGE_ENTRIES", 3)
    pa = endpoint()
    with running(tmp_path, "p", pa) as p:
        def change(i):
            res = put(p, str(i % 9), (i, 1), pb.REPL_ASYNC)
            hits = query(p, i % 2)
            assert 1 <= len(hits) <= 9
            assert res.ok
            return res.seq

        with ThreadPoolExecutor(6) as pool:
            assert sorted(pool.map(change, range(45))) == list(range(1, 46))
        page = sync(p)
        assert len(page.entries) == 3 and page.latest_seq == 45
        with running(tmp_path, "r", peer=pa, role="REPLICA") as r:
            eventually(lambda: stats(r).last_seq == 45)
            assert query(p) == query(r)


@pytest.mark.parametrize("key,value", [
    ("NODE_ID", " "), ("SHARD_ID", ""), ("DATA_DIR", ""), ("VECTOR_DIM", "0"),
    ("ROLE", "wrong"), ("INDEX_TYPE", "ivf"), ("REPLICATION_MODE", "maybe"),
    ("META_ADDRS", "a:1,broken"), ("ADVERTISE_ADDR", "0.0.0.0:9000"),
    ("PEER_ADDR", "x:65536"), ("HTTP_ADDR", "host:0"), ("GRPC_ADDR", ":123"),
])
def test_bad_settings(key, value):
    with pytest.raises(ValueError):
        Settings.from_env({key: value})


def test_reject_mixed_data_dirs(tmp_path):
    with running(tmp_path):
        pass
    with pytest.raises(ValueError, match="another node"):
        Node(Settings.from_env({"NODE_ID": "other", "DATA_DIR": str(tmp_path / "p")}))


def test_no_identity_no_wal_takeover(tmp_path):
    with running(tmp_path) as primary:
        assert put(primary, "keep").ok
    folder = tmp_path / "p"
    (folder / "state.json").rename(folder / "state.backup")
    before = (folder / "vectors.wal").read_bytes()
    with pytest.raises(ValueError, match="state.json"):
        with running(tmp_path):
            pass
    assert not (folder / "state.json").exists()
    assert (folder / "vectors.wal").read_bytes() == before


def test_cancelled_write_waiting_for_lock(tmp_path, monkeypatch):
    entered, finished = threading.Event(), threading.Event()
    original = VectorService._write

    def observed(self, request, context, *args):
        entered.set()
        try:
            return original(self, request, context, *args)
        finally:
            finished.set()

    monkeypatch.setattr(VectorService, "_write", observed)
    address = endpoint()
    settings = Settings.from_env(dict(
        GRPC_ADDR=address, HTTP_ADDR=endpoint(), VECTOR_DIM="2", SHARD_ID="test", DATA_DIR=str(tmp_path),
    ))
    with Node(settings) as node, grpc.insecure_channel(address) as channel:
        client = rpc.VectorServiceStub(channel)
        check = health_pb2_grpc.HealthStub(channel).Check
        for name in ("", "veckv.vector.VectorService"):
            status = check(health_pb2.HealthCheckRequest(service=name), timeout=2)
            assert status.status == health_pb2.HealthCheckResponse.SERVING
        with node.state.changed:
            future = client.UpsertVector.future(
                pb.UpsertVectorRequest(doc_id="expired", vector=[1, 0]), timeout=0.25,
            )
            assert entered.wait(2)
            assert future.code() == grpc.StatusCode.DEADLINE_EXCEEDED
        assert finished.wait(2)
        assert stats(client).last_seq == 0
        assert not query(client)


def test_fsync_failure_is_not_visible(tmp_path, monkeypatch):
    with running(tmp_path) as p:
        assert put(p, "a").seq == 1
        with monkeypatch.context() as patch:
            sync_file = os.fsync
            calls = []

            def fail_once(fd):
                if not calls:
                    calls.append(fd)
                    raise OSError("disk full")
                sync_file(fd)

            patch.setattr(os, "fsync", fail_once)
            result = delete(p, "a")
            assert not result.ok and not result.replicated and "disk full" in result.error
        assert stats(p).last_seq == 1 and query(p, 0) and query(p, 1)
        assert put(p, "b").seq == 2
    with running(tmp_path) as p:
        assert stats(p).last_seq == stats(p).vector_count == 2


def test_failed_index_replay_blocks_partial_reads_and_recovers(tmp_path, monkeypatch):
    from vec.index import Indexes

    original = Indexes.apply
    blocked = threading.Event()
    retrying = threading.Event()

    def fail_after_update(self, entry):
        original(self, entry)
        if entry.doc_id == "second":
            if threading.current_thread().name == "replicate":
                retrying.set()
                assert blocked.wait(5)
                return
            raise RuntimeError("simulated native index failure")

    addr = endpoint()
    with running(tmp_path, addr=addr) as p, grpc.insecure_channel(addr) as channel:
        check = health_pb2_grpc.HealthStub(channel).Check
        request = health_pb2.HealthCheckRequest(service="veckv.vector.VectorService")
        assert put(p, "first").seq == 1
        monkeypatch.setattr(Indexes, "apply", fail_after_update)
        try:
            res = put(p, "second")
            assert not res.ok and "WAL persisted" in res.error
            assert retrying.wait(2)
            assert check(request, timeout=2).status == health_pb2.HealthCheckResponse.NOT_SERVING
            for operation in (stats, query, sync):
                with pytest.raises(grpc.RpcError) as error:
                    operation(p)
                assert error.value.code() == grpc.StatusCode.UNAVAILABLE
            assert not delete(p, "first").ok
        finally:
            blocked.set()
        # The local worker retries without a peer or an extra client write.
        eventually(lambda: check(request, timeout=2).status == health_pb2.HealthCheckResponse.SERVING)
        assert stats(p).last_seq == 2
        for kind in (pb.INDEX_FLAT, pb.INDEX_HNSW):
            assert [hit.doc_id for hit in query(p, kind)] == ["first", "second"]
        assert delete(p, "first").seq == 3


def test_role_change_invalidates_inflight_ack(tmp_path, monkeypatch):
    pa, ra = endpoint(), endpoint()
    started, released = threading.Event(), threading.Event()

    def late_ack(self, request, context):
        started.set()
        released.wait(3)
        return pb.ReplicateVectorsResponse(ok=True, applied_seq=request.entries[-1].seq)

    monkeypatch.setattr("vec.shard.VectorService.ReplicateVectors", late_ack)
    with running(tmp_path, "p", pa, ra) as p, running(tmp_path, "r", ra) as r:
        with ThreadPoolExecutor(1) as pool:
            write = pool.submit(put, p, "pending")
            try:
                assert started.wait(2)
                assert configure(p, new_role="REPLICA").ok
                result = write.result(timeout=1)
                assert result.ok and not result.replicated
                with pytest.raises(grpc.RpcError) as error:
                    query(p)
                assert error.value.code() == grpc.StatusCode.UNAVAILABLE
            finally:
                released.set()
        eventually(lambda: stats(p).last_seq == 0)
        assert not query(p) and not query(r)


def test_recovery_with_concurrent_role_change(tmp_path, monkeypatch):
    # Pause the private index rebuild. The stats and role paths must remain
    # responsive; the old peer must not overwrite a newly promoted node.
    from vec.index import Indexes

    pa, ra = endpoint(), endpoint()
    started, released = threading.Event(), threading.Event()
    apply = Indexes.apply

    def pause(self, entry):
        if entry.doc_id == "other" and threading.current_thread().name == "replicate":
            started.set()
            released.wait(3)
        return apply(self, entry)

    with running(tmp_path, "p", pa) as p, running(tmp_path, "r", ra) as r:
        put(p, "own")
        put(r, "other")
        monkeypatch.setattr(Indexes, "apply", pause)
        assert configure(p, new_role="REPLICA", new_peer_addr=ra).ok
        try:
            assert started.wait(3)
            assert stats(p).role == "REPLICA"
            assert configure(p, new_role="PRIMARY").ok
        finally:
            released.set()
        assert put(p, "new", mode=pb.REPL_ASYNC).seq == 2
        assert [e.doc_id for e in sync(p).entries] == ["own", "new"]


def test_peer_replacement_rewinds_push_cursor(tmp_path, monkeypatch):
    # Keep the primary running throughout. The replacement has an empty WAL,
    # so it must reject the first new seq and the primary must resend the gap.
    monkeypatch.setattr("vec.replication._pull", lambda *args: False)
    pa, ra = endpoint(), endpoint()
    with running(tmp_path, "p", pa, ra) as p:
        with running(tmp_path, "r", ra, pa, "REPLICA") as r:
            assert put(p, "base").replicated
            assert stats(r).last_seq == 1
        assert not delete(p, "base").replicated
        assert put(p, "present", mode=pb.REPL_ASYNC).ok
        with running(tmp_path / "fresh", "r", ra, pa, "REPLICA") as r:
            eventually(lambda: stats(r).last_seq == 3)
            assert sync(p) == sync(r)
            assert [hit.doc_id for hit in query(r)] == ["present"]
