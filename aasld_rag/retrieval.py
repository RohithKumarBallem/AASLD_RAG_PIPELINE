"""Hybrid retrieval: vector + BM25 + graph, fused with reciprocal rank fusion."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Mapping, Sequence

from langchain_core.callbacks import CallbackManagerForRetrieverRun
from langchain_core.documents import Document
from langchain_core.retrievers import BaseRetriever

from .graph import GraphIndex
from .models import Chunk, Hit

MODES = ("hybrid", "vector", "keyword", "graph")


def rrf(rankings: Mapping[str, Sequence[str]], k: int = 60, weights: Mapping[str, float] | None = None
        ) -> list[tuple[str, float, dict[str, int]]]:
    """Reciprocal rank fusion. Returns (id, score, {source: rank}) best first."""
    scores: dict[str, float] = {}
    ranks: dict[str, dict[str, int]] = {}
    for source, ids in rankings.items():
        w = (weights or {}).get(source, 1.0)
        for rank, cid in enumerate(ids, start=1):
            scores[cid] = scores.get(cid, 0.0) + w / (k + rank)
            ranks.setdefault(cid, {})[source] = rank
    return [(cid, s, ranks[cid]) for cid, s in sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))]


class HybridSearcher:
    def __init__(self, embedder, vector, keyword, chunks, graph: GraphIndex | None = None,
                 weights: Mapping[str, float] | None = None, query_log: Callable | None = None):
        self.embedder, self.vector, self.keyword, self.chunks = embedder, vector, keyword, chunks
        self.graph = graph
        self.weights = weights or {"vector": 1.0, "keyword": 1.0, "graph": 0.6}
        self._pool = ThreadPoolExecutor(max_workers=3, thread_name_prefix="retrieve")

    # individual candidate generators (also used as LangGraph nodes)
    def vector_candidates(self, query: str, k: int, doc_id: str | None = None) -> list[str]:
        return [cid for cid, _ in self.vector.search(self.embedder.embed_query(query), k, doc_id)]

    def keyword_candidates(self, query: str, k: int, doc_id: str | None = None) -> list[str]:
        return [cid for cid, _ in self.keyword.search(query, k, doc_id)]

    def graph_candidates(self, query: str, k: int, doc_id: str | None = None) -> list[str]:
        if not self.graph:
            return []
        ids = [cid for cid, _ in self.graph.search(query, k * 3)]
        if doc_id:
            kept = self.chunks.get_chunks(ids)
            ids = [i for i in ids if i in kept and kept[i].doc_id == doc_id]
        return ids[:k]

    def fuse(self, rankings: Mapping[str, Sequence[str]], top_k: int) -> list[Hit]:
        fused = rrf({s: r for s, r in rankings.items() if r}, weights=self.weights)[:top_k]
        found = self.chunks.get_chunks([cid for cid, _, _ in fused])
        return [Hit(found[cid], score, src) for cid, score, src in fused if cid in found]

    def search(self, query: str, top_k: int = 10, mode: str = "hybrid", doc_id: str | None = None) -> list[Hit]:
        if mode not in MODES:
            raise ValueError(f"mode must be one of {MODES}")
        pool_k = max(top_k * 3, 30)
        jobs: dict[str, Callable[[], list[str]]] = {}
        if mode in ("hybrid", "vector"):
            jobs["vector"] = lambda: self.vector_candidates(query, pool_k, doc_id)
        if mode in ("hybrid", "keyword"):
            jobs["keyword"] = lambda: self.keyword_candidates(query, pool_k, doc_id)
        if mode in ("hybrid", "graph"):
            jobs["graph"] = lambda: self.graph_candidates(query, pool_k, doc_id)
        futures = {name: self._pool.submit(fn) for name, fn in jobs.items()}
        return self.fuse({name: f.result() for name, f in futures.items()}, top_k)


class HybridRetriever(BaseRetriever):
    """LangChain retriever wrapper so the searcher plugs into any LangChain chain."""

    searcher: HybridSearcher
    top_k: int = 5
    mode: str = "hybrid"

    model_config = {"arbitrary_types_allowed": True}

    def _get_relevant_documents(self, query: str, *, run_manager: CallbackManagerForRetrieverRun) -> list[Document]:
        out = []
        for h in self.searcher.search(query, self.top_k, self.mode):
            c: Chunk = h.chunk
            out.append(Document(page_content=c.text, metadata={
                "chunk_id": c.chunk_id, "doc_id": c.doc_id, "title": c.title, "url": c.url,
                "section": " > ".join(c.section_path), "score": h.score,
            }))
        return out
