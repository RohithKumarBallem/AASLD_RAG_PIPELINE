from aasld_rag.graph import GraphIndex, extract_entities
from aasld_rag.retrieval import HybridRetriever, rrf
from aasld_rag.stores.keyword import InMemoryBM25, tokenize
from aasld_rag.stores.vector import InMemoryVectorStore


def test_rrf_prefers_agreement():
    out = rrf({"a": ["x", "y", "z"], "b": ["y", "x", "w"]})
    assert {out[0][0], out[1][0]} == {"x", "y"}
    assert out[0][2].keys() == {"a", "b"}


def test_bm25_ranks_matching_chunk_first(services):
    top = services.searcher.search("lactulose rifaximin encephalopathy", 3, mode="keyword")
    assert "Hepatic encephalopathy" in top[0].chunk.section_path


def test_vector_search_and_doc_filter(services):
    hits = services.searcher.search("antiviral tenofovir entecavir", 3, mode="vector")
    assert hits[0].chunk.doc_id == "d2"
    only_d1 = services.searcher.search("antiviral tenofovir entecavir", 5, mode="vector", doc_id="d1")
    assert only_d1 and all(h.chunk.doc_id == "d1" for h in only_d1)


def test_hybrid_combines_sources(services):
    hits = services.searcher.search("carvedilol variceal bleeding portal hypertension", 3)
    assert "Varices" in hits[0].chunk.section_path
    assert {"vector", "keyword"} <= set(hits[0].sources)


def test_langchain_retriever(services):
    docs = HybridRetriever(searcher=services.searcher, top_k=2).invoke("paracentesis albumin ascites")
    assert len(docs) == 2 and docs[0].metadata["doc_id"] in {"d1", "d2"}


def test_entity_extraction_ignores_pronoun():
    assert "hepatic encephalopathy" not in extract_entities("He said the patient improved")
    assert "hepatic encephalopathy" in extract_entities("Overt HE is treated with lactulose")


def test_graph_search_and_communities(services):
    g = services.searcher.graph
    assert "cirrhosis" in g.graph and g.communities
    assert g.search("treatment of ascites")
    assert g.neighbors("cirrhosis")
    g2 = GraphIndex.from_json(g.to_json())
    assert g2.search("treatment of ascites") == g.search("treatment of ascites")


def test_graph_snapshot_roundtrip_in_sql(services):
    assert services.chunks.load_snapshot("graph")


def test_vector_store_delete_and_update():
    v = InMemoryVectorStore(3)
    v.upsert(["a", "b"], [[1, 0, 0], [0, 1, 0]], ["d", "d"])
    v.upsert(["a"], [[0, 0, 1]], ["d"])
    assert v.search([0, 0, 1], 1)[0][0] == "a" and v.count() == 2
    v.delete(["a"])
    assert [i for i, _ in v.search([0, 0, 1], 5)] == ["b"]


def test_tokenize_drops_stopwords():
    assert tokenize("What is the role of albumin?") == ["role", "albumin"]
