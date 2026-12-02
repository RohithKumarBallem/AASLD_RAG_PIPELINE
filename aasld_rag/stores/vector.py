"""Vector stores. Both return ``(chunk_id, similarity)`` pairs, best first."""
from __future__ import annotations

import threading
from typing import Protocol, Sequence

import numpy as np


class VectorStore(Protocol):
    def upsert(self, ids: Sequence[str], vectors: Sequence[Sequence[float]], doc_ids: Sequence[str]) -> None: ...
    def search(self, vector: Sequence[float], k: int, doc_id: str | None = None) -> list[tuple[str, float]]: ...
    def delete(self, ids: Sequence[str]) -> None: ...
    def count(self) -> int: ...


class InMemoryVectorStore:
    """Exact cosine search with numpy. Used for the local backend and tests."""

    def __init__(self, dim: int):
        self.dim = dim
        self._ids: list[str] = []
        self._docs: list[str] = []
        self._mat = np.zeros((0, dim), dtype=np.float32)
        self._pos: dict[str, int] = {}
        self._lock = threading.RLock()

    def upsert(self, ids, vectors, doc_ids) -> None:
        with self._lock:
            new_rows = []
            for cid, vec, did in zip(ids, vectors, doc_ids):
                v = np.asarray(vec, dtype=np.float32)
                n = np.linalg.norm(v)
                v = v / n if n else v
                if cid in self._pos:
                    self._mat[self._pos[cid]] = v
                    self._docs[self._pos[cid]] = did
                else:
                    self._pos[cid] = len(self._ids) + len(new_rows)
                    new_rows.append(v)
                    self._ids.append(cid)
                    self._docs.append(did)
            if new_rows:
                self._mat = np.vstack([self._mat, np.stack(new_rows)])

    def search(self, vector, k, doc_id=None):
        with self._lock:
            if not self._ids:
                return []
            q = np.asarray(vector, dtype=np.float32)
            n = np.linalg.norm(q)
            q = q / n if n else q
            sims = self._mat @ q
            if doc_id is not None:
                mask = np.fromiter((d == doc_id for d in self._docs), bool, len(self._docs))
                sims = np.where(mask, sims, -np.inf)
            k = min(k, len(sims))
            top = np.argpartition(-sims, k - 1)[:k]
            top = top[np.argsort(-sims[top])]
            return [(self._ids[i], float(sims[i])) for i in top if np.isfinite(sims[i])]

    def delete(self, ids) -> None:
        with self._lock:
            drop = set(ids)
            keep = [i for i, cid in enumerate(self._ids) if cid not in drop]
            self._mat = self._mat[keep] if keep else np.zeros((0, self.dim), dtype=np.float32)
            self._ids = [self._ids[i] for i in keep]
            self._docs = [self._docs[i] for i in keep]
            self._pos = {cid: i for i, cid in enumerate(self._ids)}

    def count(self) -> int:
        return len(self._ids)


class VertexVectorStore:
    """Google Vertex AI Vector Search (Matching Engine).

    The index must use DOT_PRODUCT_DISTANCE with L2-normalised vectors (so the dot
    product is cosine similarity); ``aasld vertex-setup`` creates one that way.
    Vertex stores only ids and vectors; chunk text lives in PostgreSQL.
    ``index`` / ``endpoint`` are injectable so tests can pass fakes.
    """

    BATCH = 100

    def __init__(self, deployed_index_id: str, index=None, endpoint=None, *, project=None, location=None,
                 index_id=None, endpoint_id=None):
        if index is None or endpoint is None:
            from google.cloud import aiplatform

            aiplatform.init(project=project, location=location)
            index = index or aiplatform.MatchingEngineIndex(index_name=index_id)
            endpoint = endpoint or aiplatform.MatchingEngineIndexEndpoint(index_endpoint_name=endpoint_id)
        self.index, self.endpoint, self.deployed_index_id = index, endpoint, deployed_index_id
        self._n = 0

    @staticmethod
    def _unit(vec) -> list[float]:
        v = np.asarray(vec, dtype=np.float32)
        n = np.linalg.norm(v)
        return (v / n if n else v).tolist()

    def upsert(self, ids, vectors, doc_ids) -> None:
        from google.cloud.aiplatform.compat.types import matching_engine_index as mei

        points = [
            mei.IndexDatapoint(
                datapoint_id=cid,
                feature_vector=self._unit(vec),
                restricts=[mei.IndexDatapoint.Restriction(namespace="doc_id", allow_list=[did])],
            )
            for cid, vec, did in zip(ids, vectors, doc_ids)
        ]
        for i in range(0, len(points), self.BATCH):
            self.index.upsert_datapoints(datapoints=points[i : i + self.BATCH])
        self._n += len(points)

    def search(self, vector, k, doc_id=None):
        from google.cloud.aiplatform.matching_engine.matching_engine_index_endpoint import Namespace

        flt = [Namespace(name="doc_id", allow_tokens=[doc_id])] if doc_id else None
        res = self.endpoint.find_neighbors(
            deployed_index_id=self.deployed_index_id,
            queries=[self._unit(vector)],
            num_neighbors=k,
            filter=flt,
        )
        return [(n.id, float(n.distance)) for n in (res[0] if res else [])]

    def delete(self, ids) -> None:
        self.index.remove_datapoints(datapoint_ids=list(ids))

    def count(self) -> int:
        return self._n  # Vertex has no cheap exact count; this is the count since startup
