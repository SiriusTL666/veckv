"""Durable, sequence-addressed vector batches. The node serializes all access."""

import logging
import os
import struct
import tempfile
import zlib
from collections.abc import Iterable
from pathlib import Path

from google.protobuf.message import DecodeError

from vec import vector_pb2 as pb
from vec.index import validate_entry

log = logging.getLogger(__name__)
_HEADER = struct.Struct(">4sIII")  # magic, payload length, payload CRC, header CRC
_MAX_FRAME = 64 << 20
_MAGIC = b"VKV1"


def _sync(file):
    file.flush()
    os.fsync(file.fileno())


def _sync_dir(directory: Path):
    if os.name == "posix":
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _write_chunks(path: Path, chunks: Iterable[bytes]):
    # Same directory so os.replace cannot cross a filesystem boundary.
    temp = tempfile.NamedTemporaryFile(dir=path.parent, prefix=path.name + ".", delete=False)
    try:
        with temp:
            temp.writelines(chunks)
            _sync(temp)
        os.replace(temp.name, path)
    finally:
        Path(temp.name).unlink(missing_ok=True)


def atomic_write(path: Path, data: bytes):
    _write_chunks(path, [data])
    _sync_dir(path.parent)


def _frame(entries):
    body = pb.ReplicateVectorsRequest(entries=entries).SerializeToString()
    if len(body) > _MAX_FRAME:
        raise ValueError("WAL batch exceeds 64 MiB")
    prefix = struct.pack(">4sII", _MAGIC, len(body), zlib.crc32(body))
    return prefix + struct.pack(">I", zlib.crc32(prefix)) + body


def _frames(entries):
    # A full replacement can exceed a single RPC/frame. The rename commits it all.
    batch = []
    size = 0
    for entry in entries:
        cost = entry.ByteSize() + 6  # protobuf tag + at most five bytes for length
        if batch and size + cost > _MAX_FRAME:
            yield _frame(batch)
            size, batch = 0, []
        batch.append(entry)
        size += cost
    if batch:
        yield _frame(batch)


class Wal:
    def __init__(self, data_dir: Path, dim: int):
        data_dir.mkdir(parents=True, exist_ok=True)
        self.path = data_dir / "vectors.wal"
        self.dim = dim
        # Serialized entries preserve the original float32 values and cannot be
        # mutated by callers holding references to protobuf requests/responses.
        self._records: list[bytes] = []
        if not self.path.exists():
            atomic_write(self.path, b"")
        self._file = self.path.open("r+b", buffering=0)
        try:
            self._recover()
        except Exception:
            self.close()
            raise
        log.info("Recovered WAL %s last_seq=%d", self.path, len(self))

    def __len__(self) -> int:
        return len(self._records)

    def __getitem__(self, key):
        if isinstance(key, slice):
            return [pb.VectorWalEntry.FromString(raw) for raw in self._records[key]]
        return pb.VectorWalEntry.FromString(self._records[key])

    def _encode(self, entries, offset):
        records = []
        for seq, entry in enumerate(entries, offset + 1):
            if entry.seq != seq:
                raise ValueError(f"WAL expected seq={seq}, got {entry.seq}")
            validate_entry(entry, self.dim)
            records.append(entry.SerializeToString())
        return records

    def _read_frame_part(self, size):
        # FileIO is unbuffered. Only an empty read proves end of file.
        data = self._file.read(size)
        if not data or len(data) == size:
            return data
        parts = bytearray(data)
        while len(parts) < size:
            chunk = self._file.read(size - len(parts))
            if not chunk:
                break
            parts.extend(chunk)
        return bytes(parts)

    def _recover(self):
        while True:
            offset = self._file.tell()
            header = self._read_frame_part(_HEADER.size)
            if not header:
                return
            if len(header) < _HEADER.size:
                break
            magic, size, checksum, header_crc = _HEADER.unpack(header)
            # Check length before trusting it. A damaged length field must
            # never cause a valid suffix to be mistaken for an incomplete tail.
            if (
                magic != _MAGIC
                or not 0 < size <= _MAX_FRAME
                or zlib.crc32(header[:-4]) != header_crc
            ):
                raise ValueError(f"Corrupt WAL header at byte {offset}")
            body = self._read_frame_part(size)
            if len(body) < size:
                break
            if zlib.crc32(body) != checksum:
                raise ValueError(f"Corrupt WAL payload at byte {offset}")
            try:
                batch = pb.ReplicateVectorsRequest.FromString(body)
            except DecodeError as exc:
                raise ValueError(f"Invalid WAL protobuf at byte {offset}") from exc
            if not batch.entries or batch.primary_id:
                raise ValueError(f"Invalid WAL batch at byte {offset}")
            self._records.extend(self._encode(batch.entries, len(self)))
        log.warning("Truncating incomplete WAL tail at byte %d", offset)
        self._truncate(offset)

    def _truncate(self, offset):
        self._file.seek(offset)
        self._file.truncate()
        _sync(self._file)

    def append(self, entries: Iterable[pb.VectorWalEntry]) -> None:
        """Durably commit one contiguous batch, skipping an exact replayed prefix."""
        if self._file.closed:
            raise OSError("WAL closed")
        entries = list(entries)
        if not entries:
            return
        start = entries[0].seq - 1
        if start < 0 or start > len(self):
            raise ValueError(f"Expected WAL seq at most {len(self) + 1}")
        records = self._encode(entries, start)
        overlap = min(len(entries), len(self) - start)
        if records[:overlap] != self._records[start:start + overlap]:
            raise ValueError("Conflicting WAL prefix")
        if overlap == len(entries):
            return

        frame = _frame(entries[overlap:])
        offset = self._file.tell()
        try:
            if self._file.write(frame) != len(frame):
                raise OSError("Short WAL write")
            _sync(self._file)
        except OSError:
            try:
                self._truncate(offset)
            except OSError:
                # Subsequent appends could otherwise follow a torn frame.
                self.close()
                log.exception("WAL rollback failed, writes disabled until restart")
            raise
        self._records.extend(records[overlap:])

    def replace(self, entries: Iterable[pb.VectorWalEntry]) -> None:
        """Install an authoritative history, including an empty primary log."""
        if self._file.closed:
            raise OSError("WAL closed")
        entries = list(entries)
        records = self._encode(entries, 0)
        self.close()  # Windows requires closing the destination before rename.
        try:
            _write_chunks(self.path, _frames(entries))
        except Exception:
            self._reopen()
            raise
        _sync_dir(self.path.parent)
        self._reopen()
        self._records = records

    def _reopen(self):
        self._file = self.path.open("r+b", buffering=0)
        self._file.seek(0, os.SEEK_END)

    def close(self):
        self._file.close()
