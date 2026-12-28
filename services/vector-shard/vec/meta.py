"""Meta lease registration, renewal and write fencing."""

import logging
import time

import grpc

from vec import meta_pb2 as pb
from vec import meta_pb2_grpc as rpc
from vec.runtime import RPC_OPTIONS
from vec.state import State

log = logging.getLogger(__name__)
TTL = 5
HEARTBEAT = 1.0
ROLES = {pb.ROLE_PRIMARY: "PRIMARY", pb.ROLE_REPLICA: "REPLICA"}


def renew(state: State):
    settings = state.settings
    lease = ""
    index = 0
    retry = 0.15
    next_warning = 0
    while not state.stop.is_set():
        target = settings.meta[index]
        try:
            with grpc.insecure_channel(target, options=RPC_OPTIONS) as channel:
                stub = rpc.MetaServiceStub(channel)
                with state.changed:
                    expired = time.monotonic() >= state.lease_until
                if not lease or expired:
                    stats = state.stats()
                    info = pb.NodeInfo(
                        node_id=settings.node_id, shard_id=settings.shard_id,
                        service_type=pb.SERVICE_VECTOR, role=pb.NodeRole.Value("ROLE_" + stats.role),
                        grpc_addr=settings.advertise, http_addr=settings.http_advertise,
                        alive=True, last_seq=stats.last_seq, item_count=stats.vector_count,
                    )
                    registration = stub.RegisterNode(
                        pb.RegisterNodeRequest(node=info, ttl_sec=TTL), timeout=1.5,
                    )
                    if not registration.ok or not registration.lease_id:
                        raise ValueError(registration.error or "missing lease")
                    lease = registration.lease_id
                    log.info("Registered node=%s at %s", settings.node_id, target)
                while not state.stop.is_set():
                    stats = state.stats()
                    sent = time.monotonic()
                    reply = stub.Heartbeat(pb.HeartbeatRequest(
                        node_id=settings.node_id, lease_id=lease, last_seq=stats.last_seq,
                        item_count=stats.vector_count,
                    ), timeout=1.5)
                    if not reply.ok:
                        lease = ""
                        with state.changed:
                            state.lease_until = 0
                        raise ValueError(reply.error or "heartbeat rejected")
                    with state.changed:
                        role = ROLES.get(reply.assigned_role)
                        # A failed config write must not let an old primary continue.
                        if role:
                            state.lease_until = 0
                        state.configure(role=role, peer=reply.peer_addr)
                        if role:
                            state.lease_role = role
                            state.lease_until = sent + TTL - 0.5
                            state.changed.notify_all()
                    if retry != 0.15:
                        log.info("Heartbeat recovered via %s", target)
                    retry, next_warning = 0.15, 0
                    state.stop.wait(HEARTBEAT)
        except (grpc.RpcError, ValueError, OSError) as exc:
            # Transient transport failure: try the same lease on another Meta.
            # Explicit rejection above forces a fresh registration instead.
            if isinstance(exc, grpc.RpcError) and exc.code() in (
                grpc.StatusCode.NOT_FOUND, grpc.StatusCode.FAILED_PRECONDITION,
            ):
                lease = ""
                with state.changed:
                    state.lease_until = 0
            index = (index + 1) % len(settings.meta)
            if time.monotonic() >= next_warning:
                reason = exc.code().name if isinstance(exc, grpc.RpcError) else str(exc)
                log.warning("Meta %s failed (%s), retry in %.2fs", target, reason, retry)
                next_warning = time.monotonic() + 30
            state.stop.wait(retry)
            retry = min(2, retry * 2)
