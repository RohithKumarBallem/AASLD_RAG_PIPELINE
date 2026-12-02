"""System-of-record store for documents, chunks, graph snapshots and query log.

``PostgresStore`` is the production implementation (psycopg connection pool);
``SqliteStore`` has the same interface for local runs and tests.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Iterable, Iterator, Sequence

from ..models import Chunk


class _SqlChunkStore:
    PH = "?"  # parameter placeholder

    SCHEMA = [
        """CREATE TABLE IF NOT EXISTS documents (
            doc_id TEXT PRIMARY KEY, title TEXT NOT NULL, url TEXT NOT NULL,
            content_type TEXT, crawled_at TEXT, n_chunks INTEGER NOT NULL DEFAULT 0)""",
        """CREATE TABLE IF NOT EXISTS chunks (
            chunk_id TEXT PRIMARY KEY, doc_id TEXT NOT NULL, ordinal INTEGER NOT NULL,
            section_path TEXT NOT NULL, text TEXT NOT NULL)""",
        "CREATE INDEX IF NOT EXISTS chunks_doc_idx ON chunks (doc_id, ordinal)",
        "CREATE TABLE IF NOT EXISTS snapshots (name TEXT PRIMARY KEY, payload TEXT NOT NULL, updated_at DOUBLE PRECISION)",
        """CREATE TABLE IF NOT EXISTS query_log (
            ts DOUBLE PRECISION, query TEXT, mode TEXT, took_ms DOUBLE PRECISION, n_hits INTEGER)""",
    ]

    @contextmanager
    def _cursor(self) -> Iterator:  # pragma: no cover - overridden
        raise NotImplementedError

    def _q(self, sql: str) -> str:
        return sql.replace("?", self.PH)

    def init_schema(self) -> None:
        with self._cursor() as cur:
            for stmt in self.SCHEMA:
                cur.execute(stmt)

    # -- writes -----------------------------------------------------------
    def upsert_document(self, doc_id: str, title: str, url: str, content_type: str | None, crawled_at: str | None,
                        n_chunks: int) -> None:
        sql = self._q(
            """INSERT INTO documents (doc_id, title, url, content_type, crawled_at, n_chunks) VALUES (?,?,?,?,?,?)
               ON CONFLICT (doc_id) DO UPDATE SET title=excluded.title, url=excluded.url,
               content_type=excluded.content_type, crawled_at=excluded.crawled_at, n_chunks=excluded.n_chunks"""
        )
        with self._cursor() as cur:
            cur.execute(sql, (doc_id, title, url, content_type, crawled_at, n_chunks))

    def upsert_chunks(self, chunks: Sequence[Chunk]) -> None:
        sql = self._q(
            """INSERT INTO chunks (chunk_id, doc_id, ordinal, section_path, text) VALUES (?,?,?,?,?)
               ON CONFLICT (chunk_id) DO UPDATE SET text=excluded.text, section_path=excluded.section_path,
               ordinal=excluded.ordinal"""
        )
        rows = [(c.chunk_id, c.doc_id, c.ordinal, json.dumps(list(c.section_path)), c.text) for c in chunks]
        with self._cursor() as cur:
            cur.executemany(sql, rows)

    def delete_document_chunks(self, doc_id: str) -> list[str]:
        with self._cursor() as cur:
            cur.execute(self._q("SELECT chunk_id FROM chunks WHERE doc_id=?"), (doc_id,))
            ids = [r[0] for r in cur.fetchall()]
            cur.execute(self._q("DELETE FROM chunks WHERE doc_id=?"), (doc_id,))
        return ids

    def save_snapshot(self, name: str, payload: str) -> None:
        sql = self._q(
            """INSERT INTO snapshots (name, payload, updated_at) VALUES (?,?,?)
               ON CONFLICT (name) DO UPDATE SET payload=excluded.payload, updated_at=excluded.updated_at"""
        )
        with self._cursor() as cur:
            cur.execute(sql, (name, payload, time.time()))

    def log_query(self, query: str, mode: str, took_ms: float, n_hits: int) -> None:
        with self._cursor() as cur:
            cur.execute(self._q("INSERT INTO query_log VALUES (?,?,?,?,?)"), (time.time(), query, mode, took_ms, n_hits))

    # -- reads ------------------------------------------------------------
    def _chunk(self, row, title_url: dict[str, tuple[str, str]]) -> Chunk:
        cid, did, ordinal, path, text = row
        title, url = title_url.get(did, ("", ""))
        return Chunk(cid, did, title, url, tuple(json.loads(path)), ordinal, text)

    def get_chunks(self, ids: Sequence[str]) -> dict[str, Chunk]:
        if not ids:
            return {}
        marks = ",".join([self.PH] * len(ids))
        with self._cursor() as cur:
            cur.execute(f"SELECT chunk_id, doc_id, ordinal, section_path, text FROM chunks WHERE chunk_id IN ({marks})", list(ids))
            rows = cur.fetchall()
            docs = {r[1] for r in rows}
            tu: dict[str, tuple[str, str]] = {}
            if docs:
                dm = ",".join([self.PH] * len(docs))
                cur.execute(f"SELECT doc_id, title, url FROM documents WHERE doc_id IN ({dm})", list(docs))
                tu = {d: (t, u) for d, t, u in cur.fetchall()}
        return {r[0]: self._chunk(r, tu) for r in rows}

    def iter_chunks(self, batch: int = 1000) -> Iterable[Chunk]:
        offset = 0
        while True:
            with self._cursor() as cur:
                cur.execute(
                    self._q("SELECT chunk_id, doc_id, ordinal, section_path, text FROM chunks ORDER BY doc_id, ordinal LIMIT ? OFFSET ?"),
                    (batch, offset),
                )
                rows = cur.fetchall()
                if not rows:
                    return
                cur.execute("SELECT doc_id, title, url FROM documents")
                tu = {d: (t, u) for d, t, u in cur.fetchall()}
            yield from (self._chunk(r, tu) for r in rows)
            offset += batch

    def list_documents(self, limit: int, offset: int) -> tuple[list[dict], int]:
        with self._cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM documents")
            total = cur.fetchone()[0]
            cur.execute(
                self._q("SELECT doc_id, title, url, content_type, crawled_at, n_chunks FROM documents ORDER BY title, doc_id LIMIT ? OFFSET ?"),
                (limit, offset),
            )
            keys = ("doc_id", "title", "url", "content_type", "crawled_at", "n_chunks")
            return [dict(zip(keys, r)) for r in cur.fetchall()], total

    def get_document(self, doc_id: str) -> dict | None:
        with self._cursor() as cur:
            cur.execute(self._q("SELECT doc_id, title, url, content_type, crawled_at, n_chunks FROM documents WHERE doc_id=?"), (doc_id,))
            r = cur.fetchone()
        keys = ("doc_id", "title", "url", "content_type", "crawled_at", "n_chunks")
        return dict(zip(keys, r)) if r else None

    def load_snapshot(self, name: str) -> str | None:
        with self._cursor() as cur:
            cur.execute(self._q("SELECT payload FROM snapshots WHERE name=?"), (name,))
            r = cur.fetchone()
        return r[0] if r else None

    def counts(self) -> dict[str, int]:
        with self._cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM documents")
            d = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM chunks")
            c = cur.fetchone()[0]
        return {"documents": d, "chunks": c}


class SqliteStore(_SqlChunkStore):
    def __init__(self, path: str = ":memory:"):
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._lock = threading.RLock()
        self.init_schema()

    @contextmanager
    def _cursor(self):
        with self._lock:
            cur = self._conn.cursor()
            try:
                yield cur
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
            finally:
                cur.close()


class PostgresStore(_SqlChunkStore):
    PH = "%s"

    def __init__(self, dsn: str, max_size: int = 10, pool=None):
        if pool is None:
            from psycopg_pool import ConnectionPool

            pool = ConnectionPool(dsn, min_size=1, max_size=max_size, open=True)
        self.pool = pool
        self.init_schema()

    @contextmanager
    def _cursor(self):
        with self.pool.connection() as conn:  # commits on success, rolls back on error
            with conn.cursor() as cur:
                yield cur

    def close(self) -> None:
        self.pool.close()
