"""Dual in-memory indexes. The shard lock covers each mutation and search."""

import faiss
import hnswlib
import numpy as np

from vec import vector_pb2 as pb


def normalize(vector, dim: int) -> np.ndarray:
    # Accumulate in double precision: squaring finite float32 values in float32
    # can overflow or turn a valid, very small vector into a zero vector.
    values = np.asarray(vector, dtype=np.float64)
    if values.shape != (dim,):
        raise ValueError(f"expected a {dim}-dimensional vector")
    norm = np.linalg.norm(values)
    if not np.isfinite(norm) or norm == 0:
        raise ValueError("vector must be finite and nonzero")
    return (values / norm).astype(np.float32)


def validate_entry(entry: pb.VectorWalEntry, dim: int) -> np.ndarray | None:
    if not entry.doc_id.strip() or len(entry.doc_id.encode("utf-8")) > 4096:
        raise ValueError("doc_id must be nonblank and at most 4096 bytes")
    if entry.op == "UPSERT":
        return normalize(entry.vector, dim)
    if entry.op != "DELETE" or entry.vector:
        raise ValueError("expected UPSERT or DELETE with an empty vector")
    return None


class Indexes:
    def __init__(self, dim: int):
        self.dim = dim
        # IDMap keeps labels stable when FlatIP compacts its rows on deletion.
        self._flat = faiss.IndexIDMap2(faiss.IndexFlatIP(dim))
        self._hnsw = hnswlib.Index(space="ip", dim=dim)
        self._hnsw.init_index(
            max_elements=256, M=24, ef_construction=200,
            random_seed=42, allow_replace_deleted=True,
        )
        self._hnsw.set_ef(160)
        self._labels: dict[str, int] = {}
        self._docs: dict[int, str] = {}
        self._next_label = 0

    def __len__(self) -> int:
        return len(self._labels)

    def apply(self, entry: pb.VectorWalEntry) -> None:
        unit = validate_entry(entry, self.dim)
        label = self._labels.get(entry.doc_id)
        if label is not None:
            self._flat.remove_ids(np.array([label], dtype=np.int64))
        if unit is None:
            if label is not None:
                self._hnsw.mark_deleted(label)
                del self._labels[entry.doc_id], self._docs[label]
            return

        # Updates must target the original label, even if other slots are
        # marked deleted. A fresh label can safely recycle any deleted slot.
        insert = label is None
        if insert:
            if len(self) == self._hnsw.max_elements:
                self._hnsw.resize_index(2 * len(self))
            label = self._next_label
            self._next_label += 1
        row = unit.reshape(1, -1)
        ids = np.array([label], dtype=np.int64)
        self._hnsw.add_items(row, ids, num_threads=1, replace_deleted=insert)
        self._flat.add_with_ids(row, ids)
        self._labels[entry.doc_id] = label
        self._docs[label] = entry.doc_id

    def _score(self, query: np.ndarray, labels) -> np.ndarray:
        # IDMap2 retrieves only the requested unit rows. Avoid a third copy
        # of the dataset and hnswlib.get_items' per-float Python conversion.
        # Bound the temporary matrix even for a very large whitelist.
        ids = np.asarray(labels, dtype=np.int64)
        scores = np.empty(len(ids), dtype=np.float32)
        block = max(1, (1 << 20) // self.dim)
        for start in range(0, len(ids), block):
            rows = self._flat.reconstruct_batch(ids[start:start + block])
            scores[start:start + block] = np.einsum("ij,j->i", rows, query)
        return scores

    def _neighbors(self, query: np.ndarray, count: int, index_type: int):
        if index_type == pb.INDEX_FLAT:
            scores, labels = self._flat.search(query[None, :], count)
            return labels[0], scores[0]
        try:
            labels, _ = self._hnsw.knn_query(query, k=count, num_threads=1)
            labels = labels[0]
        except RuntimeError as exc:
            # A disconnected HNSW graph (e.g. many identical points) may not
            # supply k nodes. Score the live rows directly in that case.
            if "contiguous" not in str(exc):
                raise
            labels = list(self._docs)
        return labels, self._score(query, labels)

    def search(
        self, query_vector, top_k: int, candidate_doc_ids, index_type: int,
    ) -> list[pb.SearchHit]:
        if top_k < 0:
            raise ValueError("top_k must be nonnegative")
        if index_type not in (pb.INDEX_FLAT, pb.INDEX_HNSW):
            raise ValueError("unknown index_type")
        query = normalize(query_vector, self.dim)
        k = min(top_k, len(self))
        if k == 0:
            return []

        if candidate_doc_ids:
            labels = [
                self._labels[d] for d in dict.fromkeys(candidate_doc_ids) if d in self._labels
            ]
            if not labels:
                return []
            scores = self._score(query, labels)
        else:
            # Widen only when the k-th score ties the edge of our sample.
            # Otherwise a native top-k heap could arbitrarily drop a smaller ID.
            count = min(2 * k, len(self))
            while True:
                labels, scores = self._neighbors(query, count, index_type)
                if len(labels) == len(self):
                    break
                clipped = np.clip(scores, -1, 1)
                if np.partition(clipped, -k)[-k] > clipped.min():
                    break
                count = min(2 * count, len(self))

        pairs = zip(labels, np.clip(scores, -1, 1))
        ranked = sorted(((self._docs[i], float(s)) for i, s in pairs), key=lambda p: (-p[1], p[0]))
        return [pb.SearchHit(doc_id=doc, score=score) for doc, score in ranked[:k]]
