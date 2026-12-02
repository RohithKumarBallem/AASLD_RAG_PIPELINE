from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Iterator, Sequence

from ..chunking import chunk_document
from ..graph import GraphIndex
from ..models import Chunk

log = logging.getLogger(__name__)


@dataclass
class IngestStats:
    documents: int = 0
    chunks: int = 0


class IngestPipeline:
    """chunk -> embed -> write to PostgreSQL, Elasticsearch and the vector store."""

    def __init__(self, embedder, vector, keyword, chunks, max_chars: int = 1800, min_chars: int = 250,
                 embed_batch: int = 64):
        self.embedder, self.vector, self.keyword, self.chunks = embedder, vector, keyword, chunks
        self.max_chars, self.min_chars, self.embed_batch = max_chars, min_chars, embed_batch

    def ingest_document(self, doc: dict) -> int:
        new = chunk_document(doc, self.max_chars, self.min_chars)
        doc_id = new[0].doc_id if new else doc.get("file_id", "")
        # re-ingesting a document replaces its previous chunks
        stale = self.chunks.delete_document_chunks(doc_id) if doc_id else []
        if stale:
            self.vector.delete(stale)
        self.chunks.upsert_document(
            doc_id, (doc.get("page_title") or "").strip(), doc.get("page_url", ""),
            doc.get("content_type"), doc.get("crawled_at"), len(new),
        )
        self.write_chunks(new)
        return len(new)

    def write_chunks(self, chunks: Sequence[Chunk]) -> None:
        if not chunks:
            return
        self.chunks.upsert_chunks(chunks)
        for i in range(0, len(chunks), self.embed_batch):
            batch = chunks[i : i + self.embed_batch]
            vecs = self.embedder.embed_documents([c.embedding_text for c in batch])
            self.vector.upsert([c.chunk_id for c in batch], vecs, [c.doc_id for c in batch])
        self.keyword.index(chunks)

    def ingest_documents(self, docs: Iterable[dict]) -> IngestStats:
        stats = IngestStats()
        for doc in docs:
            n = self.ingest_document(doc)
            stats.documents += 1
            stats.chunks += n
            log.info("ingested %s (%d chunks)", doc.get("page_title", "")[:60], n)
        return stats

    def build_graph(self, min_edge_weight: int = 2) -> GraphIndex:
        graph = GraphIndex.build(self.chunks.iter_chunks(), min_edge_weight)
        self.chunks.save_snapshot("graph", graph.to_json())
        return graph


def iter_cleaned_json(directory: str | Path) -> Iterator[dict]:
    for path in sorted(Path(directory).glob("*_cleaned.json")):
        doc = json.loads(path.read_text(encoding="utf-8"))
        if doc.get("accessible", True):
            yield doc
