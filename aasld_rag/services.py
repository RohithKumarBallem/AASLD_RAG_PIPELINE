"""Wires the backends together from settings."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import Settings
from .embeddings import build_embedder
from .generation import Generator, build_generator
from .graph import GraphIndex
from .ingest.pipeline import IngestPipeline, iter_cleaned_json
from .retrieval import HybridSearcher
from .stores.keyword import ElasticsearchKeywordStore, InMemoryBM25
from .stores.sql import PostgresStore, SqliteStore
from .stores.vector import InMemoryVectorStore, VertexVectorStore
from .workflow import build_qa_graph

log = logging.getLogger(__name__)


@dataclass
class Services:
    settings: Settings
    embedder: Any
    vector: Any
    keyword: Any
    chunks: Any
    searcher: HybridSearcher
    generator: Generator
    qa_graph: Any
    ingest: IngestPipeline

    def set_graph(self, graph: GraphIndex | None) -> None:
        self.searcher.graph = graph


def assemble(settings: Settings, embedder, vector, keyword, chunks, generator=None, graph=None) -> Services:
    searcher = HybridSearcher(embedder, vector, keyword, chunks, graph)
    generator = generator or build_generator(settings)
    return Services(
        settings, embedder, vector, keyword, chunks, searcher, generator,
        build_qa_graph(searcher, generator),
        IngestPipeline(embedder, vector, keyword, chunks, settings.chunk_max_chars, settings.chunk_min_chars),
    )


def build_services(settings: Settings) -> Services:
    embedder = build_embedder(settings)
    if settings.backend == "cloud":
        chunks = PostgresStore(settings.postgres_dsn, settings.postgres_pool_max)
        keyword = ElasticsearchKeywordStore(settings.es_index, url=settings.es_url)
        keyword.ensure_index()
        vector = VertexVectorStore(
            settings.vertex_deployed_index_id, project=settings.gcp_project, location=settings.gcp_location,
            index_id=settings.vertex_index_id, endpoint_id=settings.vertex_endpoint_id,
        )
    else:
        chunks = SqliteStore(settings.local_db_path)
        keyword = InMemoryBM25()
        vector = InMemoryVectorStore(getattr(embedder, "dim", settings.embedding_dim))
    svc = assemble(settings, embedder, vector, keyword, chunks)

    snap = chunks.load_snapshot("graph")
    if snap:
        svc.set_graph(GraphIndex.from_json(snap))
    elif settings.backend == "local" and settings.autoload_local and Path(settings.data_dir).is_dir():
        log.info("loading %s into the local backend", settings.data_dir)
        svc.ingest.ingest_documents(iter_cleaned_json(settings.data_dir))
        svc.set_graph(svc.ingest.build_graph(settings.graph_min_edge_weight))
    return svc
