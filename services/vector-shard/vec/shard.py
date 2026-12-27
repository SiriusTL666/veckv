"""VectorService gRPC adapter and process entry point."""

import logging
import threading
import time

import grpc

from vec import vector_pb2 as pb
from vec import vector_pb2_grpc as rpc
from vec.config import Settings
from vec.meta import renew
from vec.replication import PREFIX_KEY, await_ack, receive, replicate
from vec.runtime import Server, serve_forever
from vec.state import State

log = logging.getLogger(__name__)


class VectorService(rpc.VectorServiceServicer):
    def __init__(self, state: State):
        self.state = state

    def UpsertVector(self, request, context):
        return self._write(request, context, "UPSERT", pb.UpsertVectorResponse)

    def DeleteVector(self, request, context):
        return self._write(request, context, "DELETE", pb.DeleteVectorResponse)

    def _write(self, request, context, op, response):
        s = self.state
        remaining = context.time_remaining()
        deadline = time.monotonic() + min(1.25, remaining - 0.1 if remaining is not None else 1.25)
        result = response(node_id=s.settings.node_id)
        with s.changed:
            if not s.writable():
                result.error = "writes require PRIMARY with a valid lease"
                return result
            if request.replication_mode not in (pb.REPL_SYNC, pb.REPL_ASYNC):
                result.error = "unknown replication_mode"
                return result
            entry = pb.VectorWalEntry(
                seq=len(s.wal) + 1, op=op, doc_id=request.doc_id,
                vector=request.vector if op == "UPSERT" else (),
            )
            # A request can time out in the lock queue. Once WAL append begins,
            # finish the durable commit even if the caller subsequently leaves.
            if not context.is_active() or context.time_remaining() == 0:
                context.abort(grpc.StatusCode.CANCELLED, "write cancelled before WAL append")
            try:
                s.commit([entry])
            except (OSError, ValueError) as exc:
                result.error = str(exc)
                if isinstance(exc, OSError):
                    log.error("Local commit failed: %s", exc)
                return result
            result.ok = True
            result.seq = entry.seq
            if request.replication_mode == pb.REPL_SYNC:
                result.replicated = await_ack(s, entry.seq, deadline)
            return result

    def SearchTopK(self, request, context):
        start = time.perf_counter()
        s = self.state
        try:
            with s.changed:
                if s.index is None:
                    context.abort(grpc.StatusCode.UNAVAILABLE, "rebuilding indexes from WAL")
                if s.options.role == "PRIMARY" and not s.writable():
                    context.abort(grpc.StatusCode.UNAVAILABLE, "waiting for primary lease")
                if s.reconciling:
                    context.abort(grpc.StatusCode.UNAVAILABLE, "checking replica WAL prefix")
                hits = s.index.search(
                    request.query_vector, request.top_k, request.candidate_doc_ids, request.index_type,
                )
        except ValueError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        return pb.SearchTopKResponse(
            node_id=s.settings.node_id, shard_id=s.settings.shard_id, hits=hits,
            latency_ms=(time.perf_counter() - start) * 1000,
        )

    def GetStats(self, request, context):
        try:
            return self.state.stats()
        except OSError as exc:
            context.abort(grpc.StatusCode.UNAVAILABLE, str(exc))

    def SetConfig(self, request, context):
        try:
            with self.state.changed:
                if not context.is_active() or context.time_remaining() == 0:
                    context.abort(grpc.StatusCode.CANCELLED, "configuration request cancelled")
                self.state.configure(
                    request.new_role, request.new_peer_addr,
                    index_type=request.index_type, replication_mode=request.replication_mode,
                )
        except (ValueError, OSError) as exc:
            return pb.SetVectorConfigResponse(error=str(exc))
        return pb.SetVectorConfigResponse(ok=True)

    def ReplicateVectors(self, request, context):
        try:
            applied = receive(self.state, request, context)
            return pb.ReplicateVectorsResponse(ok=True, applied_seq=applied)
        except (ValueError, OSError, grpc.RpcError) as exc:
            with self.state.changed:
                return pb.ReplicateVectorsResponse(error=str(exc), applied_seq=len(self.state.wal))

    def SyncFromSeq(self, request, context):
        s = self.state
        with s.changed:
            if s.index is None:
                context.abort(grpc.StatusCode.UNAVAILABLE, "rebuilding indexes from WAL")
            if "veckv-replicating" in dict(context.invocation_metadata()) and not s.writable():
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, "primary lease required")
            cursor = request.from_seq
            latest = len(s.wal)
            context.set_trailing_metadata(((PREFIX_KEY, s.digests[min(cursor, latest)]),))
            return pb.SyncVectorsResponse(entries=s.page(cursor), latest_seq=latest)


class Node:
    def __init__(self, settings: Settings):
        self.state = State(settings)
        service = VectorService(self.state)

        def health():
            with self.state.changed:
                status = "ok" if self.state.index is not None else "recovering"
                return {"status": status, "node_id": settings.node_id, "role": self.state.options.role}

        try:
            self.server = Server(
                settings.grpc_addr, settings.http_addr,
                lambda server: rpc.add_VectorServiceServicer_to_server(service, server),
                health,
                pb.DESCRIPTOR.services_by_name["VectorService"].full_name,
            )
        except Exception:
            self.state.wal.close()
            raise
        self.grpc_port = self.server.grpc_port
        self.http_port = self.server.http_port
        self.workers = [threading.Thread(
            target=replicate, args=(self.state, self.server.set_serving), name="replicate",
        )]
        if settings.meta:
            self.workers.append(threading.Thread(target=renew, args=(self.state,), name="renew"))
        log.info("Node %s effective=%s", settings, self.state.options)

    def __enter__(self):
        self.server.__enter__()
        for worker in self.workers:
            worker.start()
        return self

    def __exit__(self, *args):
        with self.state.changed:
            self.state.stop.set()
            self.state.changed.notify_all()
        self.server.__exit__(*args)
        for worker in self.workers:
            worker.join()
        self.state.wal.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    serve_forever(Node(Settings.from_env()))
