# AASLD Liver Disease Guidelines: RAG service

A retrieval-augmented generation service over AASLD practice guidelines. It combines
vector search, keyword search and a GraphRAG entity graph, orchestrates question
answering with LangGraph, and serves everything through FastAPI.

| Concern | Technology |
|---|---|
| Orchestration | LangGraph (parallel retrieval branches, fusion, conditional abstain) |
| RAG building blocks | LangChain (`Embeddings`, `BaseRetriever`, prompts, any chat model) |
| Graph retrieval | GraphRAG: entity graph, communities, local + global search (networkx) |
| Vector search | Google Vertex AI Vector Search (in-memory cosine for local runs) |
| Keyword search | Elasticsearch BM25 (in-memory BM25 for local runs) |
| System of record | PostgreSQL (documents, chunks, graph snapshot, query log) |
| Batch / stream ingest | Apache Flink (PyFlink) reading NDJSON from HDFS (WebHDFS) |
| API | FastAPI with a TTL cache and pagination |

## Architecture

```text
 cleaned guideline JSON ──► hdfs-load ──► HDFS (documents.ndjson)
                                              │
                                Flink job: chunk → embed → write
                                              │
              ┌───────────────────────────────┼───────────────────────────┐
              ▼                               ▼                           ▼
     Vertex AI Vector Search          Elasticsearch (BM25)         PostgreSQL (chunks,
     (vectors + doc restricts)        (text, section, title)       docs, graph snapshot)
              │                               │                           │
              └──────────────┬────────────────┴───────────────┬───────────┘
                             ▼                                ▼
                    HybridSearcher (RRF)              GraphIndex (GraphRAG)
                             └──────────────┬─────────────────┘
                                            ▼
                       LangGraph:  analyze ─► vector ┐
                                          ├─► keyword ├─► fuse ─► generate | abstain
                                          └─► graph ──┘
                                            ▼
                                  FastAPI (cache + pagination)
```

**Section-based chunking** (`aasld_rag/chunking.py`). Chunks never cross a section boundary and
carry their heading path (`Title > Section > Subsection`), which is also embedded and indexed so
a chunk about "dosing" knows which guideline and topic it belongs to. Reference lists, citation
lines and disclosure sections are dropped; tiny sections fold into the next one.

**Hybrid search** (`aasld_rag/retrieval.py`). Vector, keyword and graph candidates are retrieved
concurrently and combined with reciprocal rank fusion. Each hit reports which retrievers found it
and at which rank.

**GraphRAG** (`aasld_rag/graph/`). A hepatology lexicon (diseases, drugs, scores, procedures)
links chunks to entities; entities that co-occur form a weighted graph; greedy modularity
communities get extractive summaries.
*Local search* expands the entities in a question over the graph to find chunks;
*global search* adds the summaries of the communities the question touches as extra context.

**LangGraph workflow** (`aasld_rag/workflow.py`). The three retrievers are parallel branches that
join at `fuse`. A conditional edge routes to `abstain` if nothing was retrieved, so the generator
never answers from empty context.

**Generation** (`aasld_rag/generation.py`). `extractive` (default) returns cited sentences from the
retrieved chunks with no model at all. `vertex` plugs a LangChain `ChatVertexAI` model into a
citation-enforcing prompt.

**API** (`aasld_rag/api/`). The ranked candidate list for a query is cached once (TTL + LRU), so
paging through results is a slice, not a new search. `X-Cache: HIT|MISS` shows which path ran.
Page size is capped server-side.

| Endpoint | Purpose |
|---|---|
| `GET /v1/search?q=&mode=hybrid\|vector\|keyword\|graph&page=&page_size=&doc_id=` | paginated search |
| `POST /v1/ask` | LangGraph question answering with citations |
| `GET /v1/documents`, `/v1/documents/{id}`, `/v1/chunks/{id}` | browse the corpus (paginated) |
| `GET /v1/graph/entities/{name}`, `/v1/graph/communities` | inspect the entity graph |
| `POST /v1/admin/cache/clear`, `GET /health` | operations |

## Run it locally (no infrastructure)

```bash
pip install -e ".[dev]"
pytest                                   # tests use in-memory backends and fakes
aasld serve                              # loads Pipeline-1 Outputs/cleaned_data on first start
curl 'localhost:8000/v1/search?q=hepatic+encephalopathy+treatment&page_size=3'
curl -X POST localhost:8000/v1/ask -H 'content-type: application/json' \
     -d '{"question": "What is first line therapy for hepatic encephalopathy?"}'
```

The default `hashing` embedder is lexical, which keeps local runs dependency-free. For semantic
embeddings use `AASLD_EMBEDDER=sentence-transformers` (the S-BlueBERT model from the research
notebooks, `pip install -e ".[embeddings]"`) or `vertex`.

## Run the full stack

```bash
docker compose up -d postgres elasticsearch namenode datanode
docker compose run --rm hdfs-load        # cleaned JSON -> HDFS as NDJSON

# Vertex AI Vector Search (one-time; needs a GCP project and credentials)
export AASLD_GCP_PROJECT=my-project GOOGLE_CREDENTIALS_FILE=$HOME/gcp-key.json
aasld vertex-setup                       # prints index / endpoint ids -> AASLD_VERTEX_INDEX_ID, AASLD_VERTEX_ENDPOINT_ID

docker compose up -d flink-jobmanager flink-taskmanager api
scripts/submit_flink_job.sh              # Flink: HDFS -> chunk -> embed -> Vertex + ES + Postgres, then build the graph
```

All settings are `AASLD_*` environment variables; see [`aasld_rag/config.py`](aasld_rag/config.py).

## Reliability under concurrent load

- The vector, keyword and graph retrievers run in parallel for every query, and the LangGraph
  workflow fans them out as independent branches that join at fusion.
- FastAPI endpoints run in a worker thread pool; PostgreSQL access goes through a connection pool;
  the in-memory stores and the result cache are lock-protected, and a cache miss computes outside
  the lock so slow searches never serialise other requests.
- Caching, a server-side page-size cap and per-query candidate pools keep response time flat as
  clients page through results.
- Re-ingesting a document replaces its previous chunks in every store, so ingest is idempotent.

## Testing

`pytest` covers chunking, hybrid retrieval and rank fusion, GraphRAG, the LangGraph workflow, the
API (pagination, caching, validation), and the Elasticsearch, Vertex AI, PostgreSQL, WebHDFS and
Flink code paths. GitHub Actions runs the suite on every push.

## Repository layout

```text
aasld_rag/        the service (chunking, stores, graph, retrieval, workflow, api, ingest)
tests/            pytest suite
deploy/           Flink image and Hadoop config for docker compose
scripts/          Flink submission helper
Data_Extraction.py, clean_data.py   crawl and clean the AASLD guideline pages
Pipeline-1 Outputs/                 cleaned guideline JSON the service ingests
*.ipynb, Pipeline-2 Outputs/        original research notebooks (FAISS + Llama / Phi / Qwen) and their evaluation outputs
```
