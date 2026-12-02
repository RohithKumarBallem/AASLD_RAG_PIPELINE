"""Embedding models. All implement LangChain's `Embeddings` interface."""

from __future__ import annotations

import hashlib
import re

import numpy as np
from langchain_core.embeddings import Embeddings

_TOKEN = re.compile(r"[a-z0-9][a-z0-9\-]+|[a-z]")


def tokenize(text: str) -> list[str]:
    return _TOKEN.findall(text.lower())


class HashingEmbedder(Embeddings):
    """Deterministic, dependency-free embedder (signed feature hashing of uni+bigrams).

    Good enough to run the whole system offline and in tests; swap in a neural
    embedder (`SentenceTransformerEmbedder`, `VertexEmbedder`) for real retrieval quality.
    """

    def __init__(self, dim: int = 384):
        self.dim = dim

    def _vec(self, text: str) -> np.ndarray:
        v = np.zeros(self.dim, dtype=np.float32)
        toks = tokenize(text)
        feats = toks + [f"{a}_{b}" for a, b in zip(toks, toks[1:])]
        for f in feats:
            h = int.from_bytes(hashlib.blake2b(f.encode(), digest_size=8).digest(), "little")
            v[h % self.dim] += 1.0 if (h >> 63) & 1 else -1.0
        n = np.linalg.norm(v)
        return v / n if n else v

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return [self._vec(t).tolist() for t in texts]

    def embed_query(self, text: str) -> list[float]:
        return self._vec(text).tolist()


class SentenceTransformerEmbedder(Embeddings):
    """Local transformer embedder; the default model is the biomedical one used in the notebooks."""

    def __init__(self, model_name: str, device: str | None = None):
        from sentence_transformers import SentenceTransformer  # lazy: optional dependency

        self._model = SentenceTransformer(model_name, device=device)
        self.dim = int(self._model.get_sentence_embedding_dimension())

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return self._model.encode(texts, normalize_embeddings=True, batch_size=64).tolist()

    def embed_query(self, text: str) -> list[float]:
        return self._model.encode([text], normalize_embeddings=True)[0].tolist()


class VertexEmbedder(Embeddings):
    """Vertex AI text embeddings (normalised, so dot product == cosine)."""

    def __init__(self, project: str | None, location: str, model: str = "text-embedding-005", dim: int = 768):
        from langchain_google_vertexai import VertexAIEmbeddings

        self._inner = VertexAIEmbeddings(model_name=model, project=project, location=location)
        self.dim = dim

    @staticmethod
    def _norm(rows: list[list[float]]) -> list[list[float]]:
        a = np.asarray(rows, dtype=np.float32)
        a /= np.maximum(np.linalg.norm(a, axis=1, keepdims=True), 1e-12)
        return a.tolist()

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return self._norm(self._inner.embed_documents(texts))

    def embed_query(self, text: str) -> list[float]:
        return self._norm([self._inner.embed_query(text)])[0]


def build_embedder(settings) -> Embeddings:
    if settings.embedder == "sentence-transformers":
        return SentenceTransformerEmbedder(settings.embedding_model)
    if settings.embedder == "vertex":
        return VertexEmbedder(settings.gcp_project, settings.gcp_location, dim=settings.embedding_dim)
    return HashingEmbedder(settings.embedding_dim)
