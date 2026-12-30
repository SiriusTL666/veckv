"""Unit tests for bench-chaos: no cluster, Docker or network needed."""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path

import pytest
import yaml

from veckv_bench.client import Call
from veckv_bench.config import BENCH_DIR, PORTS, REPO_ROOT, Endpoints
from veckv_bench.dataset import clean, eval_queries, load_corpus, load_queries
from veckv_bench.load import run_load
from veckv_bench.report import benchmark_markdown, chaos_markdown, verdicts
from veckv_bench.ring import HashRing
from veckv_bench.stats import percentile, recall_at_k, summarize


# ---------------- dataset contract (bench-chaos/README.md requirement 1) ----------------
def test_corpus_meets_requirements():
    docs = load_corpus()
    assert 500 <= len(docs) <= 2000
    assert len({d["doc_id"] for d in docs}) == len(docs)
    for doc in docs:
        meta = doc["metadata"]
        assert doc["text"].strip() and {"author", "year", "category", "chapter"} <= set(meta)
        assert isinstance(meta["year"], int) and 1990 <= meta["year"] <= 2030
        assert meta["chapter"] in range(1, 9) and meta["lang"] in ("zh", "en") and meta["author"]
    langs = {d["metadata"]["lang"] for d in docs}
    assert langs == {"zh", "en"}
    # every course chapter is represented
    assert {d["metadata"]["chapter"] for d in docs} == set(range(1, 9))


def test_corpus_records_are_gateway_write_bodies():
    doc = load_corpus(limit=1)[0]
    body = clean(doc)
    assert set(body) == {"doc_id", "text", "metadata"}
    assert "doc_id" not in clean(doc, keep_id=False)
    assert load_corpus(limit=0) == []


def test_queries_file():
    queries = load_queries()
    assert len(queries) >= 50 and sum(1 for q in queries if q.get("demo")) >= 4
    ops = {"eq", "ne", "gt", "gte", "lt", "lte", "contains"}
    for query in queries:
        for condition in query.get("filter", []):
            assert condition["op"] in ops and isinstance(condition["value"], str)
    assert len(eval_queries(load_corpus())) == len(queries) + 150


# ---------------- consistent hashing mirror ----------------
def test_ring_matches_gateway_routing():
    # doc_id -> shard_id as returned by the real gateway (VIRTUAL_NODES=64, shards shard-1/shard-2)
    golden = json.loads((Path(__file__).parent / "gateway_routing_golden.json").read_text(encoding="utf-8"))
    ring = HashRing(["shard-1", "shard-2"])
    mismatched = {doc: shard for doc, shard in golden.items() if ring.get(doc) != shard}
    assert len(golden) >= 50 and not mismatched


def test_ring_is_balanced_and_targets_a_shard():
    ring = HashRing(["shard-1", "shard-2", "shard-3", "shard-4"])
    counts = {}
    for i in range(20000):
        shard = ring.get(f"doc-{i}")
        counts[shard] = counts.get(shard, 0) + 1
    assert min(counts.values()) / max(counts.values()) > 0.6
    ids = ring.ids_for("shard-3", "probe-")
    assert all(ring.get(next(ids)) == "shard-3" for _ in range(50))


# ---------------- statistics ----------------
def test_percentiles_are_nearest_rank():
    values = list(range(1, 101))
    assert percentile(values, 50) == 50 and percentile(values, 99) == 99 and percentile(values, 100) == 100
    assert percentile([7.0], 99) == 7.0
    summary = summarize([10, 20, 30])
    assert summary["count"] == 3 and summary["mean"] == 20 and summary["max"] == 30
    assert recall_at_k(["a", "b", "x"], ["a", "b", "c"], 3) == pytest.approx(2 / 3)


def test_closed_loop_load_generator():
    async def scenario():
        async def op(i):
            await asyncio.sleep(0.001)
            ok = i % 5 != 0
            data = {"shard_traces": [{"vec_node": "vec-s1-r", "failover": True}]} if ok else {}
            return "search", Call(ok, 1.0 + i, 200 if ok else 503, data, "" if ok else "boom")
        return await run_load(op, concurrency=4, total=40)
    result = asyncio.run(scenario())
    summary = result.summary()
    assert summary["requests"] == 40 and summary["ok"] == 32 and summary["success_rate"] == pytest.approx(0.8)
    assert all(s.extra.get("failover") for s in result.samples if s.ok)
    assert result.errors()[0] == ("boom", 8)
    assert sum(row["requests"] for row in result.timeline(0.01)) == 40


# ---------------- HTTP transport ----------------
def test_http_transport_keepalive_errors_and_status():
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from veckv_bench.client import Api

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            status, payload = (200, {"echo": body, "port": self.client_address[1]}) if body.get("ok", True) else                 (503, {"error": "gateway backend is unavailable"})
            data = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_port}"

    async def scenario():
        api = Api(base, base, timeout=2, max_connections=1)
        first = await api.call("POST", base + "/x", {"a": 1})
        second = await api.call("POST", base + "/x", {"a": 2})
        failed = await api.call("POST", base + "/x", {"ok": False})
        refused = await api.call("GET", "http://127.0.0.1:1/health")
        await api.close()
        return first, second, failed, refused

    first, second, failed, refused = asyncio.run(scenario())
    server.shutdown()
    assert first.ok and first.data["echo"] == {"a": 1} and first.latency_ms > 0
    assert second.data["port"] == first.data["port"]  # same keep-alive connection reused
    assert not failed.ok and failed.status == 503 and failed.error == "gateway backend is unavailable"
    assert not refused.ok and refused.status == 0 and "Error" in refused.error


# ---------------- configuration & compose contracts ----------------
def test_endpoints_follow_frozen_port_table():
    host = Endpoints()
    assert host.grpc("kv-s2-r") == "localhost:6004" and host.http("meta-3") == "http://localhost:5103"
    network = Endpoints(mode="network")
    assert network.grpc("vec-s1-p") == "vec-s1-p:7000" and network.http("embedder") == "http://embedder:7201"


def test_scale_file_mirrors_frozen_services():
    root = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))["services"]
    scale = yaml.safe_load((BENCH_DIR / "compose" / "docker-compose.scale.yml").read_text(encoding="utf-8"))["services"]
    assert sorted(scale) == sorted(f"{k}-s{s}-{r}" for k in ("kv", "vec") for s in (3, 4) for r in ("p", "r"))
    frozen_ports = {p.split(":")[0] for svc in root.values() for p in svc.get("ports", [])}
    for name, service in scale.items():
        template = root[name.replace("-s3-", "-s1-").replace("-s4-", "-s1-")]
        assert service["container_name"] == f"veckv-{name}"
        assert set(service["environment"]) == {e.split("=", 1)[0] for e in template["environment"]}
        assert service["environment"]["NODE_ID"] == name and service["image"] == f"veckv-{name[:3].rstrip('-')}-s1-p"
        host_ports = {p.split(":")[0] for p in service["ports"]}
        assert not host_ports & frozen_ports
        assert {str(PORTS[name][2]), str(PORTS[name][3])} == host_ports


# ---------------- reports ----------------
def _chaos_report() -> dict:
    rounds = [{"round": i + 1, "killed": "meta-2", "old_term": i + 1, "new_leader": "meta-1", "new_term": i + 2,
               "election_rto_ms": 350.0 + i, "write_rto_ms": 400.0, "markers_checked": i + 1, "markers_lost": [],
               "topology_unchanged": True, "rejoin_s": 0.6} for i in range(5)]
    node = lambda n, seq, count: {"node_id": n, "last_seq": seq, "doc_count": count, "vector_count": count}  # noqa: E731
    return {
        "run_id": "t", "started": "s", "finished": "f", "gateway": "g", "chaos": "c",
        "cluster": {"shards": 2, "docs": 1852, "config": {"replication_mode": "SYNC", "index_type": "HNSW"}},
        "scenarios": {
            "1": {"rounds": rounds, "election_rto_ms": [r["election_rto_ms"] for r in rounds],
                  "write_rto_ms": [400.0] * 5, "markers_lost": 0, "topology_unchanged": True, "all_rejoined": True},
            "2": {"shard": "shard-1", "killed": ["kv-s1-p", "vec-s1-p"], "promoted": ["kv-s1-r", "vec-s1-r"],
                  "t_kill_s": 5.0, "write_rto_ms": 6000.0, "lease_expiry_ms": {"kv-s1-p": 5100.0, "vec-s1-p": 5100.0},
                  "promotion_ms": {"kv-s1-r": 5100.0, "vec-s1-r": 5100.0},
                  "search": {"all": {"success_rate": 1.0, "p99": 900.0}, "after_kill": {"success_rate": 1.0, "requests": 900},
                             "fault_window": {"success_rate": 1.0, "p99_ms": 1600.0}, "failover_traces": 800,
                             "recall_vs_baseline": 0.99, "recall_samples": 30, "errors_after_kill": []},
                  "write": {"acked": 150, "after_kill": {"success_rate": 0.6}, "misrouted": 0,
                            "errors_after_kill": [["gateway backend is unavailable", 12]]}},
            "3": {"acked_writes": 150, "catch_up": {"caught_up": False, "seconds": 90,
                                                    "kv": [node("kv-s1-r", 30, 3), node("kv-s1-p", 20, 2)],
                                                    "vec": [node("vec-s1-r", 30, 3), node("vec-s1-p", 30, 3)]},
                  "consistency": {"kv": {"nodes": ["kv-s1-r", "kv-s1-p"], "wal_entries": [30, 20], "wal_identical": False,
                                         "first_diff": {"index": 20}, "acked_missing": {"kv-s1-r": [], "kv-s1-p": ["d1"]},
                                         "acked_mismatch": ["d1"]},
                                  "vec": {"nodes": ["vec-s1-r", "vec-s1-p"], "wal_entries": [30, 30], "wal_identical": True,
                                          "first_diff": None, "acked_missing": {"vec-s1-r": [], "vec-s1-p": []}}}},
            "4": {"delay_ms": 100.0, "targets": ["kv-s1-r"], "writes_per_case": 200, "concurrency": 4,
                  "results": {f"{label}/{mode}": {"mean": m, "p50": m, "p99": m * 1.5, "throughput_rps": 30.0,
                                                  "success_rate": 1.0, "replicated_ratio": 1.0 if mode == "SYNC" else 0.0}
                              for label, mode, m in (("baseline", "SYNC", 110.0), ("baseline", "ASYNC", 105.0),
                                                     ("delayed", "SYNC", 225.0), ("delayed", "ASYNC", 104.0))},
                  "sync_delta_ms": 115.0, "async_delta_ms": -1.0},
        },
    }


def test_chaos_verdicts_and_markdown():
    report = _chaos_report()
    report["verdicts"] = result = verdicts(report)
    assert result["1"]["pass"] and result["2"]["pass"] and result["4"]["pass"]
    assert not result["3"]["pass"] and "缺失 1 条" in result["3"]["summary"]
    markdown = chaos_markdown(report)
    for needle in ("## 场景 1", "## 场景 4", "❌ 未通过", "gateway backend is unavailable", "WAL 第一处差异"):
        assert needle in markdown


def test_benchmark_markdown_has_tables_for_every_chart():
    stage = {"docs": 600, "write_docs_per_s": 100.0, "search": {"throughput_rps": 170.0, "p50": 90.0, "p99": 900.0,
                                                                 "success_rate": 1.0}}
    tier = {"throughput_rps": 300.0, "p99": 40.0}
    raws = {
        "scalability": {"stages": [600], "concurrency": 32, "duration_s": 20, "top_k": 10, "queries": 216,
                        "configs": {"1": {"stages": [stage], "write_docs_per_s": 100.0, "embedder": tier,
                                          "dataplane": {"write": tier, "search": tier}}}},
        "consistency": {"delays": [0.0], "writes": 10, "concurrency": 2,
                        "rows": {m: [{"throughput_rps": 1.0, "mean": 1.0, "p50": 1.0, "p99": 2.0, "success_rate": 1.0,
                                      "replicated_ratio": 1.0}] for m in ("SYNC", "ASYNC")}},
    }
    markdown = benchmark_markdown(raws, {"docker": "28", "os": "Linux", "cpus": 8, "mem_gb": 16, "date": "d"},
                                  {"scalability": "01.png", "consistency": "02.png"}, "font")
    assert "## 图 1" in markdown and "## 图 2" in markdown and "| 1 | 600 |" in markdown
    assert re.search(r"\| 1 \| 100\.0 \| 300\.0 \|", markdown)
