"""一键导入演示数据集：把 dataset/corpus.jsonl（1808 条真实中英文文档）批量写入 Gateway。

    python seed_dataset.py                      # 全量导入（幂等：固定 doc_id，重复导入即覆盖）
    python seed_dataset.py --limit 500          # 只导入前 500 条
    python seed_dataset.py --auto-id            # 不带 doc_id，由 Gateway 的 Snowflake 生成
    python seed_dataset.py --replication-mode ASYNC
导入后自动核对：各分片文档数、抽样精确读（STRONG/EVENTUAL）与几条示例语义检索。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import time
from pathlib import Path

from veckv_bench.client import Api
from veckv_bench.cluster import wait_ready
from veckv_bench.config import DATASET_DIR, RESULTS_DIR, Endpoints
from veckv_bench.dataset import load_corpus, load_queries
from veckv_bench.seeding import write_all


async def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--gateway", help="Gateway 地址（默认 http://localhost:8080 或 $GATEWAY_URL）")
    parser.add_argument("--file", type=Path, default=DATASET_DIR / "corpus.jsonl")
    parser.add_argument("--limit", type=int, help="只导入前 N 条")
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--parallel", type=int, default=2, help="并发批次数")
    parser.add_argument("--replication-mode", choices=["SYNC", "ASYNC"], help="缺省沿用集群当前配置")
    parser.add_argument("--auto-id", action="store_true", help="不传 doc_id，由 Gateway Snowflake 生成")
    parser.add_argument("--verify", type=int, default=20, help="抽样精确读核对条数")
    parser.add_argument("--report", type=Path, default=RESULTS_DIR / "seed_report.json")
    args = parser.parse_args()

    endpoints = Endpoints.from_env(gateway=args.gateway)
    api = Api(endpoints.gateway, endpoints.chaos, timeout=30)
    try:
        print(f"[1/4] 等待集群就绪：{endpoints.gateway}")
        before = await wait_ready(api, timeout_s=180)
        docs = load_corpus(args.file, args.limit)
        langs = {lang: sum(d["metadata"]["lang"] == lang for d in docs) for lang in ("zh", "en")}
        print(f"[2/4] 导入 {len(docs)} 条文档（中文 {langs['zh']} / 英文 {langs['en']}），"
              f"batch={args.batch_size} parallel={args.parallel} mode={args.replication_mode or before['config']['replication_mode']}")
        started = time.perf_counter()
        written, failed = await write_all(api, docs, args.batch_size, args.parallel, args.replication_mode,
                                          keep_id=not args.auto_id)
        elapsed = time.perf_counter() - started
        print(f"  完成：成功 {len(written)}，失败 {len(failed)}，耗时 {elapsed:.1f}s（{len(written) / elapsed:.1f} docs/s）")

        print("[3/4] 核对分片分布与抽样精确读")
        await asyncio.sleep(1.5)  # node stats reach the gateway through 1 s heartbeats/polls
        status = (await api.status()).data
        shards = {s["shard_id"]: {"doc_count": s["doc_count"], "vector_count": s["vector_count"]}
                  for s in status.get("shards") or []}
        for shard_id, counts in shards.items():
            print(f"  {shard_id}: KV 文档 {counts['doc_count']}，向量 {counts['vector_count']}")
        sample = random.Random(7).sample(written, min(args.verify, len(written))) if written else []
        by_id = {d["doc_id"]: d for d in docs}
        mismatched = 0
        for doc_id in sample:
            for read_mode in ("STRONG", "EVENTUAL"):
                call = await api.get_doc(doc_id, read_mode)
                doc = call.data.get("doc") or {}
                expected = by_id.get(doc_id, {}).get("text") if not args.auto_id else doc.get("text")
                if not (call.ok and call.data.get("found") and doc.get("text") == expected):
                    mismatched += 1
                    print(f"  读取不一致：{doc_id} {read_mode} {call.error}")
        print(f"  抽样 {len(sample)} 条 × 2 种读模式，不一致 {mismatched} 处")

        print("[4/4] 示例语义检索")
        demo = []
        for query in [q for q in load_queries() if q.get("demo")][:4]:
            call = await api.search(query["query"], top_k=3, filters=query.get("filter"))
            hits = call.data.get("hits") or []
            demo.append({"query": query["query"], "hits": [h["doc_id"] for h in hits],
                         "latency_ms": call.data.get("total_latency_ms")})
            print(f"  「{query['query']}」→ " + "; ".join(
                f"{h['metadata'].get('title', h['doc_id'])[:28]} ({h['score']:.3f})" for h in hits))

        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps({
            "gateway": endpoints.gateway, "requested": len(docs), "written": len(written), "failed": failed,
            "elapsed_s": round(elapsed, 2), "docs_per_s": round(len(written) / elapsed, 2), "shards": shards,
            "verify": {"sampled": len(sample), "mismatched": mismatched}, "demo_search": demo,
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"报告已写入 {args.report}")
        return 0 if not failed and not mismatched else 1
    finally:
        await api.close()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
