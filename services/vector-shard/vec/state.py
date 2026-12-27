"""One condition protects the WAL, both native indexes and the active role."""

import hashlib
import logging
import threading
import time
from dataclasses import replace

from vec import vector_pb2 as pb
from vec.config import Settings, role_name
from vec.index import Indexes
from vec.wal import Wal

log = logging.getLogger(__name__)
# Bound both the protobuf size and time spent applying a single page.
PAGE_BYTES = 3 << 20
PAGE_ENTRIES = 512


def next_digest(previous, entry):
    return hashlib.sha256(previous + entry.SerializeToString()).digest()


class State:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.changed = threading.Condition()
        self.stop = threading.Event()
        self.options = settings.load()
        self.wal = Wal(settings.data_dir, settings.dim)
        try:
            self.rebuild()
        except Exception:
            self.wal.close()
            raise
        self.lease_until = 0.0
        self.lease_role = None
        self.generation = 0
        self.failures = 0
        self.last_degraded_log = float("-inf")
        self.reset_replication()

    def reset_replication(self):
        # Invalidate outstanding RPCs and acknowledgements on a routing change.
        self.generation += 1
        self.peer_id = None
        self.acked = 0
        self.reconciling = self.options.role == "REPLICA" and bool(self.wal)

    def active_role(self):
        """Only a current assignment may change this node's WAL."""
        return not self.settings.meta or (
            self.lease_role == self.options.role and time.monotonic() < self.lease_until
        )

    def writable(self):
        return self.options.role == "PRIMARY" and not self.stop.is_set() and self.active_role()

    def configure(self, role="", peer="", **changes):
        # Caller holds changed. Persist the entire validated choice before publishing.
        updated = replace(
            self.options, role=role_name(role) if role else self.options.role,
            peer=peer or self.options.peer, **changes,
        )
        if updated.peer == self.settings.advertise:
            raise ValueError("peer cannot point to self")
        old = self.options
        if old == updated:
            return
        self.settings.save(updated)
        self.options = updated
        if (updated.peer, updated.role) != (old.peer, old.role):
            self.reset_replication()
        log.info("Configuration %s -> %s", old, updated)
        self.changed.notify_all()

    def stats(self):
        with self.changed:
            if self.index is None:
                raise OSError("rebuilding indexes from WAL")
            return pb.VectorStatsResponse(
                **self.settings.identity, role=self.options.role, vector_count=len(self.index),
                last_seq=len(self.wal), index_type=self.options.index_type,
                replication_mode=self.options.replication_mode,
            )

    def page(self, cursor):
        page = []
        size = 0
        for i in range(cursor, min(len(self.wal), cursor + PAGE_ENTRIES)):
            entry = self.wal[i]
            size += entry.ByteSize() + 6
            if size > PAGE_BYTES:
                break
            page.append(entry)
        return page

    def rebuild(self):
        """Replay while writes are fenced or the caller owns the state lock."""
        indexes = Indexes(self.settings.dim)
        digests = [b""]
        for entry in self.wal:
            indexes.apply(entry)
            digests.append(next_digest(digests[-1], entry))
        with self.changed:
            self.index, self.digests = indexes, digests

    def commit(self, entries):
        """Called under changed; Wal checks the whole batch before persisting."""
        if self.index is None:
            raise OSError("rebuilding indexes from WAL")
        before = len(self.wal)
        self.wal.append(entries)
        try:
            for i in range(before, len(self.wal)):
                entry = self.wal[i]
                self.index.apply(entry)
                self.digests.append(next_digest(self.digests[-1], entry))
        except Exception:
            log.exception("Index update failed, rebuilding from committed WAL")
            try:
                self.rebuild()
            except Exception as exc:
                # Fence the incomplete view. The background worker will retry
                # replay, without appending any more entries in the meantime.
                self.index = None
                self.reset_replication()
                self.changed.notify_all()
                raise OSError("WAL persisted but indexes unavailable") from exc
        self.changed.notify_all()

    def install(self, entries, index, digests):
        # The worker built this snapshot privately. Swap it in only once the
        # authoritative replacement WAL has committed.
        self.wal.replace(entries)
        self.index, self.digests = index, digests
        log.warning("Replaced divergent replica WAL; new last_seq=%d", len(entries))
