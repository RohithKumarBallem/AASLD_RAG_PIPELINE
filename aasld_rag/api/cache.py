from __future__ import annotations

import hashlib
import json
import threading
from typing import Any, Callable

from cachetools import TTLCache


class ResultCache:
    """Thread-safe TTL + LRU cache with hit/miss counters."""

    def __init__(self, maxsize: int, ttl: int):
        self._c: TTLCache = TTLCache(maxsize=maxsize, ttl=ttl)
        self._lock = threading.Lock()
        self.hits = self.misses = 0

    @staticmethod
    def key(namespace: str, **params: Any) -> str:
        return namespace + ":" + hashlib.sha1(json.dumps(params, sort_keys=True, default=str).encode()).hexdigest()

    def get_or_compute(self, key: str, fn: Callable[[], Any]) -> tuple[Any, bool]:
        with self._lock:
            if key in self._c:
                self.hits += 1
                return self._c[key], True
        value = fn()  # computed outside the lock so slow searches don't serialise requests
        with self._lock:
            self.misses += 1
            self._c[key] = value
        return value, False

    def clear(self) -> None:
        with self._lock:
            self._c.clear()

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"entries": len(self._c), "hits": self.hits, "misses": self.misses}
