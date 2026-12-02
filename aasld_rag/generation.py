"""Answer generators. ``ExtractiveGenerator`` needs no model; ``ChatModelGenerator``
wraps any LangChain chat model (e.g. Vertex AI Gemini)."""
from __future__ import annotations

import re
from typing import Protocol, Sequence

from langchain_core.language_models import BaseChatModel
from langchain_core.output_parsers import StrOutputParser
from langchain_core.prompts import ChatPromptTemplate

from .models import Hit

_SENT = re.compile(r"(?<=[.!?])\s+")
_WORD = re.compile(r"[a-z0-9]+")

PROMPT = ChatPromptTemplate.from_messages(
    [
        (
            "system",
            "You are a clinical-guideline assistant for liver disease. Answer ONLY from the numbered context. "
            "Cite sources inline as [1], [2]. If the context does not contain the answer, say you cannot "
            "answer from the provided guidelines. This is information, not medical advice.",
        ),
        ("human", "Community context:\n{community}\n\nContext:\n{context}\n\nQuestion: {question}"),
    ]
)


def format_context(hits: Sequence[Hit]) -> str:
    return "\n\n".join(f"[{i}] ({h.chunk.breadcrumb})\n{h.chunk.text}" for i, h in enumerate(hits, 1))


class Generator(Protocol):
    def generate(self, question: str, hits: Sequence[Hit], community: str = "") -> str: ...


class ExtractiveGenerator:
    """Returns the best-matching sentences from the retrieved chunks, with citations."""

    def __init__(self, max_sentences: int = 4):
        self.max_sentences = max_sentences

    def generate(self, question, hits, community=""):
        if not hits:
            return "I cannot answer this from the provided guidelines."
        q = set(_WORD.findall(question.lower()))
        scored = []
        for i, h in enumerate(hits, 1):
            for s in _SENT.split(h.chunk.text):
                toks = set(_WORD.findall(s.lower()))
                if len(s) > 40 and toks:
                    scored.append((len(q & toks) / (len(toks) ** 0.5), -i, s.strip(), i))
        scored.sort(reverse=True)
        chosen, seen = [], set()
        for _, _, s, i in scored:
            if s not in seen:
                seen.add(s)
                chosen.append(f"{s} [{i}]")
            if len(chosen) == self.max_sentences:
                break
        return " ".join(chosen) if chosen else "I cannot answer this from the provided guidelines."


class ChatModelGenerator:
    def __init__(self, model: BaseChatModel):
        self.chain = PROMPT | model | StrOutputParser()

    def generate(self, question, hits, community=""):
        return self.chain.invoke({"question": question, "context": format_context(hits), "community": community or "(none)"})


def build_generator(settings) -> Generator:
    if settings.llm_provider == "vertex":
        from langchain_google_vertexai import ChatVertexAI

        return ChatModelGenerator(
            ChatVertexAI(model_name=settings.llm_model, project=settings.gcp_project or None,
                         location=settings.gcp_location, temperature=0.1)
        )
    return ExtractiveGenerator()
