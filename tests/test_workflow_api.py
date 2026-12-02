import pytest
from fastapi.testclient import TestClient

from aasld_rag.api.app import create_app


@pytest.fixture
def client(services):
    return TestClient(create_app(services))


def test_ask_runs_langgraph_and_cites(client):
    r = client.post("/v1/ask", json={"question": "How is hepatic encephalopathy treated?"})
    body = r.json()
    assert r.status_code == 200 and not body["abstained"]
    assert "[" in body["answer"] and body["citations"]
    assert "hepatic encephalopathy" in body["entities"]


def test_ask_abstains_without_evidence(services):
    from aasld_rag.workflow import build_qa_graph

    class Empty:
        def search(self, *a, **k): return []
    services.searcher.vector = Empty()
    services.searcher.keyword = Empty()
    services.searcher.graph = None
    out = build_qa_graph(services.searcher, services.generator).invoke({"question": "zzz qqq", "top_k": 3})
    assert out["abstained"] is True


def test_search_pagination_and_cache(client):
    first = client.get("/v1/search", params={"q": "cirrhosis ascites", "page": 1, "page_size": 2})
    assert first.status_code == 200 and first.headers["X-Cache"] == "MISS"
    j = first.json()
    assert len(j["items"]) == 2 and j["total"] >= 2
    second = client.get("/v1/search", params={"q": "cirrhosis ascites", "page": 2, "page_size": 2})
    assert second.headers["X-Cache"] == "HIT"  # paging reuses the cached ranked list
    assert {i["chunk_id"] for i in second.json()["items"]}.isdisjoint({i["chunk_id"] for i in j["items"]})
    client.post("/v1/admin/cache/clear")
    assert client.get("/v1/search", params={"q": "cirrhosis ascites"}).headers["X-Cache"] == "MISS"


def test_page_size_is_capped_and_mode_validated(client):
    r = client.get("/v1/search", params={"q": "cirrhosis", "page_size": 10_000})
    assert r.json()["page_size"] == 50
    assert client.get("/v1/search", params={"q": "cirrhosis", "mode": "nope"}).status_code == 422


def test_documents_endpoints(client):
    j = client.get("/v1/documents", params={"page_size": 1}).json()
    assert j["total"] == 2 and len(j["items"]) == 1 and j["has_next"]
    assert client.get("/v1/documents/d1").json()["title"].startswith("AASLD")
    assert client.get("/v1/documents/missing").status_code == 404


def test_graph_endpoints_and_health(client):
    assert client.get("/v1/graph/entities/cirrhosis").json()["neighbors"]
    assert client.get("/v1/graph/entities/unknown").status_code == 404
    assert client.get("/v1/graph/communities").json()["items"]
    h = client.get("/health").json()
    assert h["status"] == "ok" and h["chunks"] > 0 and h["graph"]
