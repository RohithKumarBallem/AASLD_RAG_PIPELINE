"""Apache Flink streaming ingest: HDFS NDJSON -> chunk -> embed -> stores.

Input is newline-delimited JSON on HDFS, one cleaned guideline document per line
(``aasld hdfs-load`` produces it). The pure functions here are unit-tested; PyFlink
is imported only inside ``run_job`` so the package imports without it.

    flink run -py aasld_rag/ingest/flink_job.py --input hdfs://namenode:8020/aasld/cleaned
"""
from __future__ import annotations

import argparse
import json
from typing import Iterator

from ..chunking import chunk_document
from ..models import Chunk


def document_to_chunks(line: str, max_chars: int = 1800, min_chars: int = 250) -> Iterator[dict]:
    """Flink flat-map body: one NDJSON line in, chunk dicts (+ doc metadata) out."""
    line = line.strip()
    if not line:
        return
    try:
        doc = json.loads(line)
    except json.JSONDecodeError:
        return  # malformed record: skip rather than fail the whole job
    if not doc.get("accessible", True):
        return
    chunks = chunk_document(doc, max_chars, min_chars)
    meta = {"title": (doc.get("page_title") or "").strip(), "url": doc.get("page_url", ""),
            "content_type": doc.get("content_type"), "crawled_at": doc.get("crawled_at"), "n_chunks": len(chunks)}
    for c in chunks:
        yield {"chunk": c.to_dict(), "doc": meta}


class BatchedWriter:
    """Buffers chunks and flushes them to the stores through an ``IngestPipeline``."""

    def __init__(self, pipeline, batch_size: int = 64):
        self.pipeline, self.batch_size = pipeline, batch_size
        self._buf: list[Chunk] = []
        self._docs: dict[str, dict] = {}
        self.written = 0

    def add(self, record: dict) -> None:
        c = Chunk.from_dict(record["chunk"])
        self._docs[c.doc_id] = record["doc"]
        self._buf.append(c)
        if len(self._buf) >= self.batch_size:
            self.flush()

    def flush(self) -> None:
        if not self._buf:
            return
        for doc_id, m in self._docs.items():
            self.pipeline.chunks.upsert_document(doc_id, m["title"], m["url"], m["content_type"], m["crawled_at"], m["n_chunks"])
        self.pipeline.write_chunks(self._buf)
        self.written += len(self._buf)
        self._buf, self._docs = [], {}


def run_job(input_path: str, parallelism: int = 2, batch_size: int = 64) -> None:
    from pyflink.common import Types
    from pyflink.common.serialization import SimpleStringSchema  # noqa: F401
    from pyflink.common.watermark_strategy import WatermarkStrategy
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.connectors.file_system import FileSource, StreamFormat
    from pyflink.datastream.functions import FlatMapFunction, RichMapFunction

    class ChunkFn(FlatMapFunction):
        def flat_map(self, value):
            for rec in document_to_chunks(value):
                yield json.dumps(rec)

    class WriteFn(RichMapFunction):
        """Builds the real backends once per task and writes in batches."""

        def open(self, runtime_context):
            from ..config import get_settings
            from ..services import build_services

            self.writer = BatchedWriter(build_services(get_settings()).ingest, batch_size)

        def map(self, value):
            self.writer.add(json.loads(value))
            return 1

        def close(self):
            self.writer.flush()

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(parallelism)
    source = FileSource.for_record_stream_format(StreamFormat.text_line_format(), input_path).build()
    (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "hdfs-ndjson")
        .flat_map(ChunkFn(), output_type=Types.STRING())
        .rebalance()
        .map(WriteFn(), output_type=Types.INT())
        .name("write-stores")
        .print()
    )
    env.execute("aasld-ingest")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--parallelism", type=int, default=2)
    ap.add_argument("--batch-size", type=int, default=64)
    a = ap.parse_args()
    run_job(a.input, a.parallelism, a.batch_size)
