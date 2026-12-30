"""Batch writes through POST /api/v1/docs/batch with retries (shared by seeding and benchmarks)."""

from __future__ import annotations

import asyncio
import time

from veckv_bench.client import Api
from veckv_bench.dataset import clean


async def write_all(api: Api, docs: list[dict], batch_size: int, parallel: int, mode: str | None,
                    keep_id: bool, progress: bool = True) -> tuple[list[str], list[str]]:
    """Returns (written ids, ids still failing after 3 retry rounds)."""
    pending = [clean(d, keep_id) for d in docs]
    written: list[str] = []
    errors: list[str] = []
    started = time.perf_counter()
    for attempt in range(1, 4):
        failed: list[dict] = []
        batches = [pending[i:i + batch_size] for i in range(0, len(pending), batch_size)]
        semaphore = asyncio.Semaphore(parallel)

        async def send(batch: list[dict]) -> None:
            async with semaphore:
                call = await api.put_batch(batch, mode)
            results = call.data.get("results") if call.status == 200 else None
            if not results:
                failed.extend(batch)
                errors.append(call.error or f"HTTP {call.status}")
                return
            for doc, result in zip(batch, results):
                if result.get("ok"):
                    written.append(result["doc_id"])
                else:
                    failed.append(doc)
                    errors.append(result.get("error", "unknown error"))
            if progress:
                rate = len(written) / (time.perf_counter() - started)
                print(f"\r  写入 {len(written)}/{len(docs)}  {rate:6.1f} docs/s", end="", flush=True)

        await asyncio.gather(*(send(b) for b in batches))
        if progress:
            print()
        if not failed:
            return written, []
        print(f"  第 {attempt} 轮有 {len(failed)} 条失败，2 秒后重试（示例错误：{errors[-1][:160]}）")
        pending = failed
        await asyncio.sleep(2)
    return written, [d.get("doc_id", "?") for d in pending]
