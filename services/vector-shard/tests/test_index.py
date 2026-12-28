"""In-process checks. Run pytest -s tests/test_index.py to see the recall experiment."""

from time import perf_counter_ns

import numpy as np
import pytest

from vec import vector_pb2 as pb
from vec.index import Indexes


def upsert(doc, vector):
    return pb.VectorWalEntry(op="UPSERT", doc_id=doc, vector=vector)


def delete(doc):
    return pb.VectorWalEntry(op="DELETE", doc_id=doc)


@pytest.mark.parametrize("kind", [pb.INDEX_HNSW, pb.INDEX_FLAT])
def test_updates_filter_and_ties(kind):
    index = Indexes(2)
    query = [7, 0]
    assert index.search(query, 1, [], kind) == []
    for doc in ("z", "e", "d", "c", "b", "a"):
        index.apply(upsert(doc, [2, 0]))
    assert [h.doc_id for h in index.search(query, 2, [], kind)] == ["a", "b"]
    assert not index.search(query, 0, [], kind)
    index.apply(delete("b"))
    index.apply(delete("b"))
    index.apply(upsert("a", [-20, 0]))
    index.apply(upsert("c", [3, 4]))
    index.apply(upsert("f", [0, -2]))
    assert len(index) == 6
    hits = index.search(query, 100, [], kind)
    assert [h.doc_id for h in hits] == ["d", "e", "z", "c", "f", "a"]
    assert [h.score for h in hits] == pytest.approx([1, 1, 1, 0.6, 0, -1])
    selected = ["missing", "b", "a", "c", "a"]
    filtered = index.search(query, 10, selected, kind)
    assert [h.doc_id for h in filtered] == ["c", "a"]
    assert [h.score for h in filtered] == pytest.approx([0.6, -1])
    assert not index.search(query, 20, ["missing", "b"], kind)


@pytest.mark.parametrize("kind", [pb.INDEX_HNSW, pb.INDEX_FLAT])
def test_delete_reinsert_after_growth(kind):
    index = Indexes(3)
    for n in range(300):
        index.apply(upsert(str(n), [n, 1, -n]))
    for n in range(300):
        index.apply(delete(str(n)))
    assert not index.search([0, 1, 0], 10, [], kind)
    for n in range(300):
        index.apply(upsert(str(n), [0, -1, 0]))
    hits = index.search([0, 1, 0], 300, [], kind)
    assert [h.doc_id for h in hits] == sorted(map(str, range(300)))
    assert all(h.score == -1 for h in hits)


def test_bad_input_never_mutates_indexes():
    index = Indexes(2)
    index.apply(upsert("v", [1, 0]))
    for bad in ([], [1], [1, 2, 3], [0, 0], [np.nan, 1], [np.inf, 1], [1, -np.inf]):
        with pytest.raises(ValueError):
            index.apply(upsert("v", bad))
        with pytest.raises(ValueError):
            index.search(bad, 1, [], pb.INDEX_FLAT)
    for entry in (
        upsert("   ", [1, 2]),
        delete("向" * 1400),
        pb.VectorWalEntry(op="DELETE", doc_id="v", vector=[1, 0]),
        pb.VectorWalEntry(op="PATCH", doc_id="v", vector=[1, 1]),
    ):
        with pytest.raises(ValueError):
            index.apply(entry)
    with pytest.raises(ValueError):
        index.search([1, 0], -1, [], pb.INDEX_HNSW)
    with pytest.raises(ValueError):
        index.search([1, 0], 2, [], 22)
    assert len(index) == 1
    for kind in (pb.INDEX_FLAT, pb.INDEX_HNSW):
        assert index.search([1, 0], 10, [], kind) == [pb.SearchHit(doc_id="v", score=1)]


def test_full_float32_range_and_original_values():
    index = Indexes(2)
    for scale in (np.finfo(np.float32).max, np.finfo(np.float32).tiny):
        entry = upsert("v", [scale, -scale])
        index.apply(entry)
        assert list(entry.vector) == [scale, -scale]
        for kind in (pb.INDEX_FLAT, pb.INDEX_HNSW):
            hit, = index.search([-scale, scale], 1, [], kind)
            assert hit.score == pytest.approx(-1)
            assert -1 <= hit.score <= 1


def test_recall_at_10(capsys):
    """Fixed seed, independent queries, exhaustive float64 cosine ground truth."""
    rng = np.random.default_rng(2026)
    dim, count, n_queries, k = 512, 2048, 40, 10
    index = Indexes(dim)
    vectors = rng.normal(size=(count, dim)).astype(np.float32)
    queries = rng.normal(size=(n_queries, dim)).astype(np.float32)
    for n, vector in enumerate(vectors):
        index.apply(upsert(str(n), vector))

    def unit(rows):
        values = rows.astype(np.float64)
        return values / np.linalg.norm(values, axis=1, keepdims=True)

    truth = unit(queries) @ unit(vectors).T
    nearest = np.argsort(-truth, axis=1)[:, :k]
    for kind in (pb.INDEX_FLAT, pb.INDEX_HNSW):
        index.search(queries[0], k, [], kind)  # warm up, exclude from timing
        durations, correct = [], 0
        for i, query in enumerate(queries):
            start = perf_counter_ns()
            hits = index.search(query, k, [], kind)
            durations.append((perf_counter_ns() - start) / 1e6)
            ids = [int(h.doc_id) for h in hits]
            assert len(set(ids)) == k
            assert [h.score for h in hits] == pytest.approx(truth[i, ids], abs=2e-6)
            if kind == pb.INDEX_FLAT:
                assert ids == nearest[i].tolist()
            correct += len(set(ids).intersection(nearest[i]))
        recall = correct / (n_queries * k)
        with capsys.disabled():
            print(
                f"\n{pb.IndexType.Name(kind)} N={count} D={dim} queries={n_queries} "
                f"Recall@{k}={recall:.4f} p50={np.median(durations):.3f}ms "
                f"p95={np.percentile(durations, 95):.3f}ms"
            )
        assert recall >= (1 if kind == pb.INDEX_FLAT else 0.95)
