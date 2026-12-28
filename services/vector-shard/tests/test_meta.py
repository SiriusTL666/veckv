"""Exercise Meta leases and role changes through real loopback gRPC endpoints."""

import json
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.client import HTTPConnection

import grpc
import pytest

from vec import meta, meta_pb2 as mp, meta_pb2_grpc as mrpc
from vec import vector_pb2 as pb, vector_pb2_grpc as rpc
from vec.config import Settings
from vec.shard import Node


def free_addr():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


def eventually(predicate, timeout=6):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            pytest.fail(f"Timed out waiting for {predicate}")
        time.sleep(0.025)


class FakeMeta(mrpc.MetaServiceServicer):
    def __init__(self, role=mp.ROLE_PRIMARY, redirect=""):
        self.addr = free_addr()
        self.redirect = redirect
        self.registrations = []
        self.beats = []
        self.reply = mp.HeartbeatResponse(ok=True, assigned_role=role)

    def RegisterNode(self, request, context):
        self.registrations.append(request)
        if self.redirect:
            return mp.RegisterNodeResponse(error="not leader", leader_addr=self.redirect)
        return mp.RegisterNodeResponse(ok=True, lease_id=f"L{len(self.registrations)}")

    def Heartbeat(self, request, context):
        reply = self.reply
        self.beats.append((request, reply))
        if reply is None:
            context.abort(grpc.StatusCode.UNAVAILABLE, "temporary outage")
        return reply

    @contextmanager
    def serving(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            server = grpc.server(pool)
            mrpc.add_MetaServiceServicer_to_server(self, server)
            server.add_insecure_port(self.addr)
            server.start()
            try:
                yield
            finally:
                server.stop(0).wait()


@pytest.fixture(autouse=True)
def short_interval(monkeypatch):
    monkeypatch.setattr(meta, "HEARTBEAT", 0.05)


def settings(directory, **values):
    return Settings.from_env({
        "NODE_ID": "vec-test", "VECTOR_DIM": "2", "DATA_DIR": str(directory),
        "GRPC_ADDR": free_addr(), "HTTP_ADDR": free_addr(), **values,
    })


@contextmanager
def running(config):
    with Node(config), grpc.insecure_channel(config.grpc_addr) as channel:
        yield rpc.VectorServiceStub(channel)


def stats(client):
    return client.GetStats(pb.VectorStatsRequest(), timeout=2)


def write(client, doc_id):
    return client.UpsertVector(pb.UpsertVectorRequest(
        doc_id=doc_id, vector=[3, 4], replication_mode=pb.REPL_ASYNC,
    ), timeout=2)


def check_health(config, role):
    conn = HTTPConnection(config.http_addr, timeout=2)
    try:
        conn.request("GET", "/health")
        response = conn.getresponse()
        assert response.status == 200
        assert json.load(response) == {"status": "ok", "node_id": config.node_id, "role": role}
    finally:
        conn.close()


def test_start_offline_rotate_meta_and_renew_invalid_lease(tmp_path):
    leader = FakeMeta(role=mp.ROLE_REPLICA)
    follower = FakeMeta(redirect=leader.addr)
    advertised = "vec-test:" + free_addr().split(":")[1]
    config = settings(
        tmp_path, ADVERTISE_ADDR=advertised, PEER_ADDR=free_addr(),
        META_ADDRS=f"{follower.addr}, {leader.addr}",
    )
    with running(config) as client:
        check_health(config, "PRIMARY")
        assert not write(client, "before-lease").ok
        with follower.serving(), leader.serving():
            eventually(lambda: stats(client).role == "REPLICA")
            assert not write(client, "replica").ok
            registration = leader.registrations[0]
            assert registration.ttl_sec == 5
            assert registration.node == mp.NodeInfo(
                node_id="vec-test", shard_id="shard-1", role=mp.ROLE_PRIMARY,
                service_type=mp.SERVICE_VECTOR, alive=True, grpc_addr=advertised,
                http_addr="vec-test:" + config.http_addr.split(":")[1],
                last_seq=0, item_count=0,
            )
            assert leader.beats[0][0] == mp.HeartbeatRequest(node_id="vec-test", lease_id="L1")

            # A rejected response must not promote the node, even with a role field.
            leader.reply = mp.HeartbeatResponse(
                ok=False, assigned_role=mp.ROLE_PRIMARY, error="unknown lease",
            )
            eventually(lambda: len(leader.registrations) >= 2)
            assert follower.registrations
            assert stats(client).role == "REPLICA"
            leader.reply = mp.HeartbeatResponse(ok=True, assigned_role=mp.ROLE_PRIMARY)
            eventually(lambda: stats(client).role == "PRIMARY")
            check_health(config, "PRIMARY")
            assert write(client, "promoted").ok
            eventually(lambda: any(
                beat.node_id == "vec-test" and beat.lease_id != "L1"
                and beat.last_seq == beat.item_count == 1
                for beat, _ in leader.beats
            ))
            # Two requests ensure the client has processed the first reply.
            leader.reply = mp.HeartbeatResponse(ok=True, assigned_role=mp.ROLE_UNKNOWN)
            eventually(lambda: sum(reply is leader.reply for _, reply in leader.beats) >= 2)
            assert stats(client).role == "PRIMARY"


def test_restart_registers_effective_role_and_demotion_replaces_fork(tmp_path):
    leader = FakeMeta()
    config = settings(tmp_path / "old", ROLE="REPLICA", META_ADDRS=leader.addr, PEER_ADDR=free_addr())
    with leader.serving():
        with running(config) as old:
            eventually(lambda: stats(old).role == "PRIMARY")
            assert leader.registrations[0].node.role == mp.ROLE_REPLICA
            assert write(old, "fork").seq == 1
            assert write(old, "fork").seq == 2
            eventually(lambda: any(b.last_seq == 2 and b.item_count == 1 for b, _ in leader.beats))

        new = settings(tmp_path / "new", NODE_ID="new-primary")
        with running(new) as primary:
            assert write(primary, "authoritative").seq == 1
            leader.reply = mp.HeartbeatResponse(
                ok=True, assigned_role=mp.ROLE_REPLICA, peer_addr=new.grpc_addr,
            )
            with running(config) as old:
                eventually(lambda: stats(old).role == "REPLICA" and stats(old).last_seq == 1)
                registered = leader.registrations[-1].node
                assert (registered.role, registered.last_seq, registered.item_count) == (
                    mp.ROLE_PRIMARY, 2, 1,
                )
                check_health(config, "REPLICA")
                assert not write(old, "stale").ok
                assert not old.DeleteVector(pb.DeleteVectorRequest(doc_id="authoritative"), timeout=2).ok
                hits = old.SearchTopK(pb.SearchTopKRequest(query_vector=[3, 4], top_k=10), timeout=2)
                assert [hit.doc_id for hit in hits.hits] == ["authoritative"]

                # Missing peer_addr keeps the last valid route for later pages.
                leader.reply = mp.HeartbeatResponse(ok=True, assigned_role=mp.ROLE_REPLICA)
                eventually(lambda: sum(reply is leader.reply for _, reply in leader.beats) >= 2)
                assert write(primary, "subsequent").seq == 2
                eventually(lambda: stats(old).vector_count == 2)


def test_lease_expiry_fences_writes_without_stopping_health(tmp_path, monkeypatch):
    monkeypatch.setattr(meta, "TTL", 1)
    leader = FakeMeta()
    config = settings(tmp_path, ROLE="REPLICA", META_ADDRS=leader.addr)
    with leader.serving(), running(config) as client:
        eventually(lambda: stats(client).role == "PRIMARY")
        assert write(client, "initial").ok
        leader.reply = None
        eventually(lambda: any(reply is None for _, reply in leader.beats))
        time.sleep(1.05)  # exceed the test lease while all heartbeats fail
        check_health(config, "PRIMARY")
        assert not write(client, "fenced").ok
        with pytest.raises(grpc.RpcError) as error:
            client.SearchTopK(pb.SearchTopKRequest(query_vector=[3, 4], top_k=1), timeout=2)
        assert error.value.code() == grpc.StatusCode.UNAVAILABLE
        assert stats(client).last_seq == 1
        leader.reply = mp.HeartbeatResponse(ok=True, assigned_role=mp.ROLE_PRIMARY)
        eventually(lambda: sum(reply is leader.reply for _, reply in leader.beats) >= 2)
        assert len(leader.registrations) >= 2
        assert write(client, "recovered").seq == 2


def test_replica_does_not_replace_wal_from_stale_peer_before_meta(tmp_path):
    leader = FakeMeta(role=mp.ROLE_REPLICA)
    saved = settings(tmp_path / "returning")
    old = settings(tmp_path / "former", NODE_ID="former")
    new = settings(tmp_path / "current", NODE_ID="current")
    with running(saved) as client:
        assert write(client, "retain").seq == 1
        result = client.SetConfig(pb.SetVectorConfigRequest(
            new_role="REPLICA", new_peer_addr=old.grpc_addr,
        ), timeout=2)
        assert result.ok
    # Persisted peer has an empty WAL. Meta will supply a different primary.
    returning = settings(tmp_path / "returning", META_ADDRS=leader.addr)
    with running(old), running(new) as primary, running(returning) as replica:
        assert write(primary, "retain").seq == 1
        assert write(primary, "next").seq == 2
        leader.reply = mp.HeartbeatResponse(ok=True, assigned_role=mp.ROLE_UNKNOWN)
        with leader.serving():
            eventually(lambda: len(leader.beats) >= 3)
            check_health(returning, "REPLICA")
            assert stats(replica).last_seq == 1
            leader.reply = mp.HeartbeatResponse(
                ok=True, assigned_role=mp.ROLE_REPLICA, peer_addr=new.grpc_addr,
            )
            eventually(lambda: stats(replica).last_seq == 2)
            assert stats(replica).vector_count == 2
