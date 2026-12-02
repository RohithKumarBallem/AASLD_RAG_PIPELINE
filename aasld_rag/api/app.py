from __future__ import annotations

import time
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field

from ..retrieval import MODES
from ..services import Services, build_services
from .cache import ResultCache


class AskRequest(BaseModel):
    question: str = Field(min_length=3, max_length=1000)
    top_k: int = Field(5, ge=1, le=20)
    doc_id: str | None = None


def _page(items: list[Any], page: int, page_size: int, total: int | None = None, sliced: bool = False) -> dict:
    total = len(items) if total is None else total
    window = items if sliced else items[(page - 1) * page_size : page * page_size]
    return {"items": window, "page": page, "page_size": page_size, "total": total,
            "has_next": page * page_size < total}


def create_app(services: Services | None = None) -> FastAPI:
    app = FastAPI(title="AASLD guideline RAG", version="0.1.0")
    state: dict[str, Any] = {}

    def svc() -> Services:
        if "svc" not in state:
            state["svc"] = services or build_services(__import__("aasld_rag.config", fromlist=["x"]).get_settings())
            s = state["svc"].settings
            state["cache"] = ResultCache(s.cache_max_entries, s.cache_ttl_seconds)
        return state["svc"]

    def cache() -> ResultCache:
        svc()
        return state["cache"]

    @app.middleware("http")
    async def timing(request: Request, call_next):
        t0 = time.perf_counter()
        resp = await call_next(request)
        resp.headers["X-Process-Time-Ms"] = f"{(time.perf_counter() - t0) * 1000:.1f}"
        return resp

    @app.get("/health")
    def health():
        s = svc()
        return {"status": "ok", "backend": s.settings.backend, **s.chunks.counts(),
                "graph": bool(s.searcher.graph), "cache": cache().stats()}

    @app.get("/v1/search")
    def search(response: Response, q: str = Query(min_length=2, max_length=500),
               mode: str = Query("hybrid"), doc_id: str | None = None,
               page: int = Query(1, ge=1), page_size: int = Query(10, ge=1)):
        s = svc()
        if mode not in MODES:
            raise HTTPException(422, f"mode must be one of {MODES}")
        page_size = min(page_size, s.settings.max_page_size)
        # The whole ranked candidate pool is cached once per query, so paging through
        # results costs a slice, not a search.
        key = ResultCache.key("search", q=q, mode=mode, doc_id=doc_id)

        def compute():
            t0 = time.perf_counter()
            hits = [h.to_dict() for h in s.searcher.search(q, s.settings.candidate_pool, mode, doc_id)]
            s.chunks.log_query(q, mode, (time.perf_counter() - t0) * 1000, len(hits))
            return hits

        hits, cached = cache().get_or_compute(key, compute)
        response.headers["X-Cache"] = "HIT" if cached else "MISS"
        return {"query": q, "mode": mode, **_page(hits, page, page_size)}

    @app.post("/v1/ask")
    def ask(body: AskRequest, response: Response):
        s = svc()
        key = ResultCache.key("ask", q=body.question, k=body.top_k, doc_id=body.doc_id)

        def compute():
            out = s.qa_graph.invoke({"question": body.question, "top_k": body.top_k, "doc_id": body.doc_id})
            return {
                "answer": out["answer"],
                "abstained": out.get("abstained", False),
                "entities": out.get("entities", []),
                "citations": [dict(h.to_dict(), ref=i) for i, h in enumerate(out.get("hits", []), 1)],
            }

        result, cached = cache().get_or_compute(key, compute)
        response.headers["X-Cache"] = "HIT" if cached else "MISS"
        return result

    @app.get("/v1/documents")
    def documents(page: int = Query(1, ge=1), page_size: int = Query(20, ge=1)):
        s = svc()
        page_size = min(page_size, s.settings.max_page_size)
        rows, total = s.chunks.list_documents(page_size, (page - 1) * page_size)
        return _page(rows, page, page_size, total, sliced=True)

    @app.get("/v1/documents/{doc_id}")
    def document(doc_id: str):
        d = svc().chunks.get_document(doc_id)
        if not d:
            raise HTTPException(404, "document not found")
        return d

    @app.get("/v1/chunks/{chunk_id}")
    def chunk(chunk_id: str):
        c = svc().chunks.get_chunks([chunk_id]).get(chunk_id)
        if not c:
            raise HTTPException(404, "chunk not found")
        return c.to_dict()

    @app.get("/v1/graph/entities/{name}")
    def entity(name: str, limit: int = Query(10, ge=1, le=50)):
        g = svc().searcher.graph
        if not g or name not in g.graph:
            raise HTTPException(404, "entity not found")
        return {"entity": name, "mentions": g.graph.nodes[name]["mentions"],
                "neighbors": [{"entity": n, "weight": w} for n, w in g.neighbors(name, limit)]}

    @app.get("/v1/graph/communities")
    def communities(page: int = Query(1, ge=1), page_size: int = Query(10, ge=1)):
        g = svc().searcher.graph
        if not g:
            raise HTTPException(404, "graph not built")
        page_size = min(page_size, svc().settings.max_page_size)
        return _page(g.communities, page, page_size)

    @app.post("/v1/admin/cache/clear")
    def clear_cache():
        cache().clear()
        return {"cleared": True}

    return app


def app_factory() -> FastAPI:  # uvicorn --factory aasld_rag.api.app:app_factory
    return create_app()
