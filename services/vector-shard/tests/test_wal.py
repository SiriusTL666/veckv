import os
from contextlib import closing
from unittest.mock import Mock

import pytest

from vec import vector_pb2 as pb
from vec import wal as storage
from vec.wal import Wal, atomic_write


def upsert(seq, doc_id="文档"):
    return pb.VectorWalEntry(seq=seq, op="UPSERT", doc_id=doc_id, vector=[3, -4])


def delete(seq):
    return pb.VectorWalEntry(seq=seq, op="DELETE", doc_id="文档")


def test_persistent_batches_are_immutable_and_idempotent(tmp_path, monkeypatch):
    with closing(Wal(tmp_path, 2)) as wal:
        sync = Mock(wraps=os.fsync)
        monkeypatch.setattr(os, "fsync", sync)
        item = upsert(1)
        wal.append([item])
        sync.assert_called_once()
        item.Clear()
        wal[0].Clear()
        assert wal[0] == upsert(1)
        wal.append([upsert(1), delete(2)])
        previous = wal.path.read_bytes()
        wal.append([upsert(1), delete(2)])
        assert sync.call_count == 2
        assert wal.path.read_bytes() == previous
    for _ in range(2):
        with closing(Wal(tmp_path, 2)) as recovered:
            assert len(recovered) == 2
            assert list(recovered) == [upsert(1), delete(2)]


@pytest.mark.parametrize("batch", [
    [upsert(0)], [delete(1)], [upsert(3)], [delete(2), upsert(4)],
    [delete(2), pb.VectorWalEntry(seq=3, op="DELETE", doc_id="x", vector=[1])],
    [delete(2), pb.VectorWalEntry(seq=3, op="UPSERT", doc_id="x", vector=[0, 0])],
])
def test_bad_sequence_or_invalid_batch_preserves_prefix(tmp_path, batch):
    with closing(Wal(tmp_path, 2)) as wal:
        wal.append([upsert(1)])
        before = wal.path.read_bytes()
        with pytest.raises(ValueError):
            wal.append(batch)
        assert wal[:] == [upsert(1)]
        assert wal.path.read_bytes() == before


@pytest.mark.parametrize("cut", [3, 15, 16, -1])
def test_recover_drops_whole_torn_batch_then_resumes(tmp_path, cut):
    with closing(Wal(tmp_path, 2)) as wal:
        wal.append([upsert(1)])
        before = wal.path.read_bytes()
        wal.append([delete(2), upsert(3)])
    tail = wal.path.read_bytes()[len(before):]
    wal.path.write_bytes(before + tail[:cut])
    with closing(Wal(tmp_path, 2)) as recovered:
        assert recovered[:] == [upsert(1)]
        assert recovered.path.read_bytes() == before
        recovered.append([upsert(2)])
    with closing(Wal(tmp_path, 2)) as recovered:
        assert recovered[:] == [upsert(1), upsert(2)]


@pytest.mark.parametrize("position", [0, 6, 19, -1])
def test_corruption_of_full_header_or_body_is_fatal(tmp_path, position):
    with closing(Wal(tmp_path, 2)) as wal:
        wal.append([upsert(1)])
        wal.append([delete(2)])
    damaged = bytearray(wal.path.read_bytes())
    damaged[position] ^= 1
    wal.path.write_bytes(damaged)
    with pytest.raises(ValueError, match="Corrupt WAL"):
        Wal(tmp_path, 2)
    assert wal.path.read_bytes() == damaged


def test_failed_fsync_never_acknowledges_or_skips_a_sequence(tmp_path, monkeypatch):
    with closing(Wal(tmp_path, 2)) as wal:
        wal.append([upsert(1)])
        before = wal.path.read_bytes()
        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", Mock(side_effect=[OSError("disk full"), None]))
            with pytest.raises(OSError, match="disk full"):
                wal.append([delete(2), upsert(3)])
        assert wal.path.read_bytes() == before
        assert wal[:] == [upsert(1)]
        wal.append([upsert(2)])
    with closing(Wal(tmp_path, 2)) as recovered:
        assert recovered[:] == [upsert(1), upsert(2)]


def test_failed_rollback_disables_writes_until_recovery(tmp_path, monkeypatch):
    with closing(Wal(tmp_path, 2)) as wal:
        wal.append([upsert(1)])
        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", Mock(side_effect=OSError("disk full")))
            with pytest.raises(OSError, match="disk full"):
                wal.append([delete(2)])
        with pytest.raises(OSError, match="closed"):
            wal.append([upsert(2)])
        assert wal[:] == [upsert(1)]
    with closing(Wal(tmp_path, 2)) as recovered:
        assert recovered[:] == [upsert(1)]
        recovered.append([upsert(2)])


def test_recovery_checks_sequence_and_dimensions_even_for_valid_frames(tmp_path):
    with closing(Wal(tmp_path, 2)) as wal:
        wal.append([upsert(1)])
    with pytest.raises(ValueError):
        Wal(tmp_path, 3)
    frame = wal.path.read_bytes()
    wal.path.write_bytes(frame + frame)
    with pytest.raises(ValueError, match="expected seq=2"):
        Wal(tmp_path, 2)
    assert wal.path.read_bytes() == frame + frame


def test_replacement_validates_before_swap_and_supports_empty_log(tmp_path, monkeypatch):
    with closing(Wal(tmp_path, 2)) as wal:
        wal.append([upsert(1), delete(2)])
        with pytest.raises(ValueError):
            wal.replace([upsert(2)])
        with monkeypatch.context() as patch:
            patch.setattr(os, "replace", Mock(side_effect=OSError("rename failed")))
            with pytest.raises(OSError, match="rename failed"):
                wal.replace([upsert(1, "other")])
        assert wal[:] == [upsert(1), delete(2)]
        assert list(tmp_path.iterdir()) == [wal.path]
        wal.append([upsert(3)])
    with closing(Wal(tmp_path, 2)) as recovered:
        assert recovered[:] == [upsert(1), delete(2), upsert(3)]
        monkeypatch.setattr(storage, "_MAX_FRAME", 48)
        recovered.replace([upsert(1, "other"), upsert(2, "next")])
        recovered.append([delete(3)])
    with closing(Wal(tmp_path, 2)) as recovered:
        assert recovered[:] == [upsert(1, "other"), upsert(2, "next"), delete(3)]
        recovered.replace([])
    with closing(Wal(tmp_path, 2)) as recovered:
        assert len(recovered) == 0
        assert recovered.path.read_bytes() == b""


def test_config_fsync_failure_preserves_previous_file(tmp_path, monkeypatch):
    path = tmp_path / "config.json"
    atomic_write(path, b"old")
    monkeypatch.setattr(os, "fsync", Mock(side_effect=OSError("disk full")))
    with pytest.raises(OSError, match="disk full"):
        atomic_write(path, b"new")
    assert path.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [path]


def test_recovery_retries_short_reads_before_truncating(tmp_path, monkeypatch):
    with closing(Wal(tmp_path, 2)) as wal:
        wal.append([upsert(1), delete(2)])
    before = wal.path.read_bytes()
    original = Wal._recover

    def partial_reads(self):
        read = self._file.read
        with monkeypatch.context() as patch:
            patch.setattr(self._file, "read", lambda count: read(min(count, 5)))
            original(self)

    monkeypatch.setattr(Wal, "_recover", partial_reads)
    with closing(Wal(tmp_path, 2)) as recovered:
        assert recovered[:] == [upsert(1), delete(2)]
    assert wal.path.read_bytes() == before
