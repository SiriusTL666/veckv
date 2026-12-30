"""Bundled corpus and query sets (see dataset/README.md for provenance and licences)."""

from __future__ import annotations

import json
import random
from pathlib import Path
from typing import Any

from veckv_bench.config import DATASET_DIR


def load_corpus(path: Path = DATASET_DIR / "corpus.jsonl", limit: int | None = None) -> list[dict[str, Any]]:
    docs: list[dict[str, Any]] = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            if limit is not None and len(docs) >= limit:
                break
            if line.strip():
                docs.append(json.loads(line))
    return docs


def load_queries(path: Path = DATASET_DIR / "queries.json") -> list[dict[str, Any]]:
    return json.loads(path.read_text(encoding="utf-8"))["queries"]


def eval_queries(corpus: list[dict[str, Any]], extra_titles: int = 150, seed: int = 2026) -> list[str]:
    """Hand-written course questions plus a reproducible sample of document titles."""
    queries = [q["query"] for q in load_queries()]
    titles = sorted({d["metadata"]["title"] for d in corpus if d["metadata"].get("title")})
    random.Random(seed).shuffle(titles)
    return queries + titles[:extra_titles]


def clean(doc: dict[str, Any], keep_id: bool = True) -> dict[str, Any]:
    """Shape a corpus record as a gateway write request body."""
    body = {"text": doc["text"], "metadata": doc["metadata"]}
    if keep_id:
        body["doc_id"] = doc["doc_id"]
    return body
