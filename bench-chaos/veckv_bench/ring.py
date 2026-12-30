"""Client-side mirror of the gateway's consistent-hash ring (services/gateway/internal/routing).

Only used to *generate* document ids that land on a chosen shard for fault drills; every drill
cross-checks the prediction against the `shard_id` the gateway actually returns.
"""

from __future__ import annotations

import bisect
import hashlib
from typing import Iterator


def _hash(value: str) -> int:
    return int.from_bytes(hashlib.sha256(value.encode()).digest()[:8], "big")


class HashRing:
    def __init__(self, shards: list[str], virtual_nodes: int = 64):
        owners: dict[int, str] = {}
        for shard in sorted(shards):
            for index in range(virtual_nodes):
                owners[_hash(f"{shard}#{index}")] = shard
        self._points = sorted(owners)
        self._owners = [owners[p] for p in self._points]

    def get(self, key: str) -> str:
        index = bisect.bisect_left(self._points, _hash(key))
        return self._owners[index % len(self._points)]

    def ids_for(self, shard: str, prefix: str) -> Iterator[str]:
        counter = 0
        while True:
            candidate = f"{prefix}{counter:06d}"
            counter += 1
            if self.get(candidate) == shard:
                yield candidate
