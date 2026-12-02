from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    doc_id: str
    title: str
    url: str
    section_path: tuple[str, ...]
    ordinal: int
    text: str

    @property
    def breadcrumb(self) -> str:
        return " > ".join(p for p in (self.title, *self.section_path) if p)

    @property
    def embedding_text(self) -> str:
        """Text that is embedded and indexed: the text with its section context."""
        return f"{self.breadcrumb}\n{self.text}"

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["section_path"] = list(self.section_path)
        return d

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Chunk":
        d = dict(d)
        d["section_path"] = tuple(d.get("section_path") or ())
        return cls(**d)


@dataclass
class Hit:
    chunk: Chunk
    score: float
    # per-retriever rank (1-based) that contributed to the fused score
    sources: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "chunk_id": self.chunk.chunk_id,
            "doc_id": self.chunk.doc_id,
            "title": self.chunk.title,
            "url": self.chunk.url,
            "section": " > ".join(self.chunk.section_path),
            "text": self.chunk.text,
            "score": round(self.score, 6),
            "sources": self.sources,
        }
