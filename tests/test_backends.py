"""Cloud backends exercised against fakes (no Elasticsearch / Vertex / Postgres / HDFS needed)."""
import json
import sys
import types

import pytest

from aasld_rag.chunking import chunk_document
from aasld_rag.hdfs import WebHDFS
from aasld_rag.ingest.flink_job import BatchedWriter, document_to_chunks
from aasld_rag.stores.keyword import ElasticsearchKeywordStore
from aasld_rag.stores.sql import PostgresStore
from aasld_rag.stores.vector import VertexVectorStore
from conftest import make_doc


class FakeES:
    def __init__(self):
        self.calls = []
        self.indices = types.SimpleNamespace(exists=lambda index: False, create=lambda index, **kw: self.calls.append(("create", index, kw)))

    def search(self, **kw):
        self.calls.append(("search", kw))
        return {"hits": {"hits": [{"_id": "c1", "_score": 3.2}, {"_id": "c2", "_score": 1.1}]}}

    def count(self, index):
        return {"count": 7}


def test_elasticsearch_store(monkeypatch):
    es = FakeES()
    bulk_calls = []
    import elasticsearch.helpers as h
    monkeypatch.setattr(h, "bulk", lambda client, actions, **kw: bulk_calls.append(list(actions)))
    store = ElasticsearchKeywordStore("idx", client=es)
    store.ensure_index()
    assert es.calls[0][0] == "create" and es.calls[0][2]["mappings"]["properties"]["doc_id"]["type"] == "keyword"
    chunks = chunk_document(make_doc(), min_chars=50)
    store.index(chunks)
    assert len(bulk_calls[0]) == len(chunks) and bulk_calls[0][0]["_id"] == chunks[0].chunk_id
    assert store.search("ascites", 5, doc_id="d1") == [("c1", 3.2), ("c2", 1.1)]
    q = es.calls[-1][1]["query"]["bool"]
    assert q["filter"] == [{"term": {"doc_id": "d1"}}] and "text" in q["must"]["multi_match"]["fields"]
    assert store.count() == 7


class FakeIndex:
    def __init__(self): self.upserts, self.removed = [], []
    def upsert_datapoints(self, datapoints): self.upserts.append(list(datapoints))
    def remove_datapoints(self, datapoint_ids): self.removed.append(list(datapoint_ids))


class FakeEndpoint:
    def __init__(self): self.last = None
    def find_neighbors(self, **kw):
        self.last = kw
        return [[types.SimpleNamespace(id="a", distance=0.9), types.SimpleNamespace(id="b", distance=0.4)]]


def test_vertex_store_batches_normalises_and_filters():
    idx, ep = FakeIndex(), FakeEndpoint()
    v = VertexVectorStore("dep1", index=idx, endpoint=ep)
    n = 250
    v.upsert([f"c{i}" for i in range(n)], [[3.0, 4.0]] * n, ["d"] * n)
    assert [len(b) for b in idx.upserts] == [100, 100, 50]
    p = idx.upserts[0][0]
    assert list(p.feature_vector) == pytest.approx([0.6, 0.8]) and p.restricts[0].namespace == "doc_id"
    assert v.search([2.0, 0.0], 2, doc_id="d") == [("a", 0.9), ("b", 0.4)]
    assert ep.last["deployed_index_id"] == "dep1" and ep.last["queries"] == [[1.0, 0.0]]
    assert ep.last["filter"][0].name == "doc_id"
    v.delete(["a"])
    assert idx.removed == [["a"]]


def test_postgres_store_uses_pool_and_pyformat_placeholders():
    executed = []

    class Cur:
        def execute(self, sql, params=None): executed.append((sql, params))
        def executemany(self, sql, rows): executed.append((sql, rows))
        def fetchone(self): return (0,)
        def fetchall(self): return []
        def __enter__(self): return self
        def __exit__(self, *a): return False

    class Conn:
        def cursor(self): return Cur()
        def __enter__(self): return self
        def __exit__(self, *a): return False

    pool = types.SimpleNamespace(connection=lambda: Conn())
    pg = PostgresStore("dsn", pool=pool)
    pg.upsert_document("d", "t", "u", "html", None, 3)
    sql, params = executed[-1]
    assert "%s" in sql and "?" not in sql and params[0] == "d"
    assert any("CREATE TABLE IF NOT EXISTS chunks" in s for s, _ in executed)


class FakeResp:
    def __init__(self, status=200, body=None, headers=None, content=b""):
        self.status_code, self._b, self.headers, self.content = status, body or {}, headers or {}, content
    def json(self): return self._b
    def raise_for_status(self):
        if self.status_code >= 400: raise RuntimeError(self.status_code)


def test_webhdfs_two_step_create_and_list():
    log = []

    class S:
        def get(self, url, **kw):
            log.append(("GET", url))
            return FakeResp(body={"FileStatuses": {"FileStatus": [{"pathSuffix": "a.ndjson"}]}})
        def put(self, url, data=None, **kw):
            log.append(("PUT", url, data))
            if "namenode" in url:
                return FakeResp(307, headers={"Location": "http://datanode:9864/webhdfs/v1/x?op=CREATE"})
            return FakeResp(201)

    fs = WebHDFS("http://namenode:9870", session=S())
    assert fs.list("/aasld")[0]["pathSuffix"] == "a.ndjson"
    fs.write("/aasld/x", b"hello")
    assert log[-1][0] == "PUT" and "datanode" in log[-1][1] and log[-1][2] == b"hello"


def test_flink_functions_chunk_and_skip_bad_lines(services):
    good = json.dumps(make_doc("d9"))
    recs = list(document_to_chunks(good, min_chars=50))
    assert recs and recs[0]["doc"]["n_chunks"] == len(recs)
    assert list(document_to_chunks("{not json")) == [] and list(document_to_chunks("  ")) == []
    w = BatchedWriter(services.ingest, batch_size=2)
    for r in recs:
        w.add(r)
    w.flush()
    assert w.written == len(recs)
    assert services.chunks.get_document("d9")["n_chunks"] == len(recs)
    assert services.searcher.search("lactulose rifaximin", 1, "keyword", doc_id="d9")
