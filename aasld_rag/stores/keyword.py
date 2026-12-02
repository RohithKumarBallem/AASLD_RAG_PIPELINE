"""Keyword (BM25) stores. Both return ``(chunk_id, score)`` pairs, best first."""
from __future__ import annotations

import math
import re
import threading
from collections import Counter, defaultdict
from typing import Protocol, Sequence

from ..models import Chunk

_TOKEN = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_STOP = frozenset(
    "a an and are as at be by for from has have in is it its of on or that the this to was were will with "
    "what which who how when where why do does did can could should would may might not no".split()
)


def tokenize(text: str) -> list[str]:
    return [t for t in _TOKEN.findall(text.lower()) if t not in _STOP]


class KeywordStore(Protocol):
    def index(self, chunks: Sequence[Chunk]) -> None: ...
    def search(self, query: str, k: int, doc_id: str | None = None) -> list[tuple[str, float]]: ...
    def count(self) -> int: ...


class InMemoryBM25:
    def __init__(self, k1: float = 1.5, b: float = 0.75):
        self.k1, self.b = k1, b
        self._tf: dict[str, Counter] = {}
        self._len: dict[str, int] = {}
        self._doc: dict[str, str] = {}
        self._post: dict[str, set[str]] = defaultdict(set)
        self._lock = threading.RLock()

    def index(self, chunks) -> None:
        with self._lock:
            for c in chunks:
                self._remove(c.chunk_id)
                toks = tokenize(c.embedding_text)
                tf = Counter(toks)
                self._tf[c.chunk_id], self._len[c.chunk_id], self._doc[c.chunk_id] = tf, len(toks), c.doc_id
                for t in tf:
                    self._post[t].add(c.chunk_id)

    def _remove(self, cid: str) -> None:
        if cid in self._tf:
            for t in self._tf.pop(cid):
                self._post[t].discard(cid)
            del self._len[cid], self._doc[cid]

    def search(self, query, k, doc_id=None):
        with self._lock:
            n = len(self._tf)
            if not n:
                return []
            avg = sum(self._len.values()) / n
            scores: dict[str, float] = defaultdict(float)
            for term in set(tokenize(query)):
                posting = self._post.get(term)
                if not posting:
                    continue
                idf = math.log(1 + (n - len(posting) + 0.5) / (len(posting) + 0.5))
                for cid in posting:
                    if doc_id is not None and self._doc[cid] != doc_id:
                        continue
                    tf = self._tf[cid][term]
                    denom = tf + self.k1 * (1 - self.b + self.b * self._len[cid] / avg)
                    scores[cid] += idf * tf * (self.k1 + 1) / denom
            return sorted(scores.items(), key=lambda kv: -kv[1])[:k]

    def count(self) -> int:
        return len(self._tf)


class ElasticsearchKeywordStore:
    """BM25 over Elasticsearch. ``client`` is injectable for tests."""

    MAPPING = {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "properties": {
                "doc_id": {"type": "keyword"},
                "title": {"type": "text", "analyzer": "english"},
                "section": {"type": "text", "analyzer": "english"},
                "text": {"type": "text", "analyzer": "english"},
            }
        },
    }

    def __init__(self, index: str, client=None, url: str | None = None):
        if client is None:
            from elasticsearch import Elasticsearch

            client = Elasticsearch(url)
        self.client, self.index_name = client, index

    def ensure_index(self) -> None:
        if not self.client.indices.exists(index=self.index_name):
            self.client.indices.create(index=self.index_name, **self.MAPPING)

    def index(self, chunks) -> None:
        from elasticsearch import helpers

        actions = (
            {
                "_op_type": "index",
                "_index": self.index_name,
                "_id": c.chunk_id,
                "_source": {"doc_id": c.doc_id, "title": c.title, "section": " > ".join(c.section_path), "text": c.text},
            }
            for c in chunks
        )
        helpers.bulk(self.client, actions, refresh=False)

    def search(self, query, k, doc_id=None):
        must = {
            "multi_match": {
                "query": query,
                "fields": ["text", "section^2", "title^1.5"],
                "type": "best_fields",
            }
        }
        body = {"bool": {"must": must, "filter": [{"term": {"doc_id": doc_id}}] if doc_id else []}}
        res = self.client.search(index=self.index_name, query=body, size=k, _source=False)
        return [(h["_id"], float(h["_score"])) for h in res["hits"]["hits"]]

    def count(self) -> int:
        return int(self.client.count(index=self.index_name)["count"])
