"""One cancellable worker per shard. WAL positions, not an in-memory task queue,
drive both SYNC acknowledgments and ASYNC retries.
"""

import logging
import time

import grpc

from vec import vector_pb2 as pb
from vec import vector_pb2_grpc as rpc
from vec.index import Indexes
from vec.runtime import RPC_OPTIONS
from vec.state import State, next_digest

log = logging.getLogger(__name__)
RPC_SECONDS = 1.2
POLL_SECONDS = 0.75
PREFIX_KEY = "veckv-prefix-bin"


def verify_primary(stub, settings, timeout):
    stats = stub.GetStats(pb.VectorStatsRequest(), timeout=timeout)
    if (stats.role != "PRIMARY" or stats.shard_id != settings.shard_id
            or stats.dim != settings.dim or not stats.node_id
            or stats.node_id == settings.node_id):
        raise ValueError("peer is not a primary of this shard")
    return stats.node_id


def receive(state: State, request, context):
    """Verify the current peer without holding a lock across an RPC."""
    with state.changed:
        peer = state.options.peer
        generation = state.generation
        primary = state.peer_id
        if not state.active_role() or state.index is None:
            raise ValueError("replica awaiting lease or index recovery")
        if state.options.role != "REPLICA" or not peer:
            raise ValueError("only replicas with a configured primary accept replication")
        if not request.primary_id or request.primary_id == state.settings.node_id:
            raise ValueError("invalid primary_id")
        if state.reconciling:
            raise ValueError("replica is checking its WAL prefix")
    if not primary:
        # Startup race: the first push might precede the first periodic pull.
        with grpc.insecure_channel(peer, options=RPC_OPTIONS) as channel:
            primary = verify_primary(rpc.VectorServiceStub(channel), state.settings, 0.45)
    if primary != request.primary_id:
        raise ValueError("unexpected primary_id")
    prefix = dict(context.invocation_metadata()).get(PREFIX_KEY)
    with state.changed:
        if generation != state.generation or state.reconciling or not state.active_role():
            raise ValueError("replication route changed")
        if request.entries:
            cursor = request.entries[0].seq - 1
            if prefix is not None and 0 <= cursor <= len(state.wal):
                if prefix != state.digests[cursor]:
                    raise ValueError("divergent WAL prefix")
            state.commit(request.entries)
        state.peer_id = primary
        context.set_trailing_metadata(((PREFIX_KEY, state.digests[-1]),))
        return len(state.wal)


def _push(state, stub, generation):
    with state.changed:
        if generation != state.generation or not state.writable():
            return
        cursor = state.acked
        page = state.page(cursor)
        prefix = state.digests[cursor]
    if not page:
        return
    reply, call = stub.ReplicateVectors.with_call(
        pb.ReplicateVectorsRequest(primary_id=state.settings.node_id, entries=page),
        timeout=RPC_SECONDS, metadata=((PREFIX_KEY, prefix),),
    )
    with state.changed:
        if generation != state.generation or not state.writable():
            return
        if not reply.ok or reply.applied_seq < page[-1].seq:
            # A new or restored replica may need a prefix we sent long ago.
            state.acked = min(cursor, reply.applied_seq)
            raise ValueError(reply.error or "replica did not confirm the full batch")
        # After a primary restart the replica may already hold many pages.
        # Skip the overlap only when its durable prefix matches our own.
        confirmed = reply.applied_seq
        prefix = dict(call.trailing_metadata()).get(PREFIX_KEY)
        if confirmed <= len(state.wal) and prefix == state.digests[confirmed]:
            state.acked = confirmed
        else:
            state.acked = page[-1].seq
        state.changed.notify_all()


def _fetch(stub, requester, cursor):
    reply, call = stub.SyncFromSeq.with_call(
        pb.SyncVectorsRequest(requester_id=requester, from_seq=cursor),
        timeout=RPC_SECONDS, metadata=(("veckv-replicating", "1"),),
    )
    if not reply.entries and reply.latest_seq > cursor:
        raise ValueError("primary returned an empty page before end of WAL")
    if reply.entries and (reply.entries[0].seq != cursor + 1
                          or reply.entries[-1].seq > reply.latest_seq):
        raise ValueError("invalid primary WAL page")
    return reply, dict(call.trailing_metadata()).get(PREFIX_KEY)


def _restore(state, stub, generation, primary):
    # Keep the old WAL until a complete, consistent replacement is available.
    # Take a finite high-water mark even if the primary is continuously writing.
    entries = []
    index = Indexes(state.settings.dim)
    digests = [b""]
    target = None
    while not state.stop.is_set():
        page, prefix = _fetch(stub, state.settings.node_id, len(entries))
        if target is None:
            target = page.latest_seq
        if page.latest_seq < target or (prefix is not None and digests[-1] != prefix):
            raise ValueError("primary WAL changed during reconciliation")
        for entry in page.entries:
            if entry.seq > target:
                break
            if entry.seq != len(entries) + 1:
                raise ValueError("gap in replacement WAL")
            # Building HNSW can take longer than a lease. Keep heartbeats and
            # /health responsive and recheck the role before publication.
            index.apply(entry)
            digests.append(next_digest(digests[-1], entry))
            entries.append(entry)
        with state.changed:
            if generation != state.generation or state.stop.is_set() or not state.active_role():
                return
            if len(entries) == target:
                state.install(entries, index, digests)
                state.reconciling = False
                state.peer_id = primary
                return


def _pull(state, stub, generation):
    primary = verify_primary(stub, state.settings, RPC_SECONDS)
    with state.changed:
        if generation != state.generation:
            return False
        cursor = len(state.wal)
        digest = state.digests[cursor]
    reply, prefix = _fetch(stub, state.settings.node_id, cursor)
    with state.changed:
        if generation != state.generation or state.stop.is_set() or not state.active_role():
            return False
        if len(state.wal) != cursor:
            # A concurrent push won the race; check the new cursor next time.
            return False
        if reply.latest_seq < cursor or (prefix is not None and prefix != digest):
            state.reconciling = True
        else:
            state.commit(reply.entries)
            state.peer_id = primary
            more = len(state.wal) < reply.latest_seq
            if not more:
                state.reconciling = False
            return more
    _restore(state, stub, generation, primary)
    return True


def replicate(state: State, set_serving=None):
    channel = None
    destination = None
    retry = 0.1
    next_warning = 0
    try:
        while not state.stop.is_set():
            with state.changed:
                recovering = state.index is None
                generation = state.generation
                peer = state.options.peer
                push = state.options.role == "PRIMARY"
                if not recovering and (
                    not peer or not state.active_role() or (push and state.acked >= len(state.wal))
                ):
                    state.changed.wait(timeout=1)
                    continue
            if recovering:
                if set_serving:
                    set_serving(False)
                try:
                    state.rebuild()
                except Exception:
                    if time.monotonic() >= next_warning:
                        log.exception("WAL replay failed, retrying in 1s")
                        next_warning = time.monotonic() + 30
                    state.stop.wait(1)
                else:
                    if set_serving:
                        set_serving(True)
                    log.info("Recovered indexes from WAL")
                continue
            try:
                if destination != peer:
                    if channel:
                        channel.close()
                    channel = grpc.insecure_channel(peer, options=RPC_OPTIONS)
                    stub = rpc.VectorServiceStub(channel)
                    destination = peer
                if push:
                    _push(state, stub, generation)
                    delay = 0
                else:
                    delay = 0 if _pull(state, stub, generation) else POLL_SECONDS
                retry, next_warning = 0.1, 0
            except (grpc.RpcError, ValueError, OSError, RuntimeError) as exc:
                with state.changed:
                    if state.generation != generation:
                        continue
                    state.failures += 1
                    state.changed.notify_all()
                delay = retry
                if time.monotonic() >= next_warning:
                    reason = exc.code().name if isinstance(exc, grpc.RpcError) else str(exc)
                    log.warning("Replication peer=%s failed (%s), retry in %.1fs", peer, reason, delay)
                    next_warning = time.monotonic() + 30
                retry = min(1, 2 * retry)
            if delay:
                with state.changed:
                    state.changed.wait_for(
                        lambda: state.stop.is_set() or generation != state.generation,
                        timeout=delay,
                    )
    finally:
        if channel:
            channel.close()


def await_ack(state: State, seq, deadline):
    """Called under changed. Condition.wait_for releases it while waiting for I/O."""
    generation, failures = state.generation, state.failures
    if state.options.peer:
        state.changed.wait_for(
            lambda: state.acked >= seq or state.failures != failures
            or state.stop.is_set() or generation != state.generation,
            timeout=max(0, deadline - time.monotonic()),
        )
        if state.generation == generation and state.acked >= seq:
            return True
    now = time.monotonic()
    if now - state.last_degraded_log >= 10:
        state.last_degraded_log = now
        if not state.options.peer:
            reason = "no peer configured"
        elif generation != state.generation or state.stop.is_set():
            reason = "route changed or shutting down"
        else:
            reason = "replication failed" if state.failures != failures else "ack timeout"
        log.warning("SYNC degraded to local commit at seq=%d: %s", seq, reason)
    return False
