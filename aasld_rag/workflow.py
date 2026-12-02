"""LangGraph workflow for question answering.

    analyze -> [vector_search | keyword_search | graph_search] -> fuse -> (generate | abstain)

The three retrievers run in parallel as separate graph branches; ``fuse`` waits for
all of them (reciprocal rank fusion), and a conditional edge routes to ``abstain``
when nothing relevant was retrieved so the generator never answers from nothing.
"""
from __future__ import annotations

from typing import Any, TypedDict

from langgraph.graph import END, START, StateGraph

from .generation import Generator
from .retrieval import HybridSearcher


class QAState(TypedDict, total=False):
    question: str
    top_k: int
    doc_id: str | None
    entities: list[str]
    vector_ids: list[str]
    keyword_ids: list[str]
    graph_ids: list[str]
    hits: list[Any]
    community: str
    answer: str
    abstained: bool


def build_qa_graph(searcher: HybridSearcher, generator: Generator, pool_k: int = 30):
    def analyze(state: QAState) -> QAState:
        graph = searcher.graph
        return {"entities": graph.seeds(state["question"]) if graph else []}

    def vector_search(state: QAState) -> QAState:
        return {"vector_ids": searcher.vector_candidates(state["question"], pool_k, state.get("doc_id"))}

    def keyword_search(state: QAState) -> QAState:
        return {"keyword_ids": searcher.keyword_candidates(state["question"], pool_k, state.get("doc_id"))}

    def graph_search(state: QAState) -> QAState:
        return {"graph_ids": searcher.graph_candidates(state["question"], pool_k, state.get("doc_id"))}

    def fuse(state: QAState) -> QAState:
        hits = searcher.fuse(
            {"vector": state.get("vector_ids", []), "keyword": state.get("keyword_ids", []),
             "graph": state.get("graph_ids", [])},
            state.get("top_k", 5),
        )
        community = ""
        if searcher.graph:
            community = "\n".join(c["summary"] for c in searcher.graph.community_context(state["question"]) if c["summary"])
        return {"hits": hits, "community": community}

    def route(state: QAState) -> str:
        return "generate" if state.get("hits") else "abstain"

    def generate(state: QAState) -> QAState:
        return {"answer": generator.generate(state["question"], state["hits"], state.get("community", "")), "abstained": False}

    def abstain(state: QAState) -> QAState:
        return {"answer": "I cannot answer this from the provided guidelines.", "abstained": True}

    g = StateGraph(QAState)
    for name, fn in [("analyze", analyze), ("vector_search", vector_search), ("keyword_search", keyword_search),
                     ("graph_search", graph_search), ("fuse", fuse), ("generate", generate), ("abstain", abstain)]:
        g.add_node(name, fn)
    g.add_edge(START, "analyze")
    for branch in ("vector_search", "keyword_search", "graph_search"):
        g.add_edge("analyze", branch)
    g.add_edge(["vector_search", "keyword_search", "graph_search"], "fuse")
    g.add_conditional_edges("fuse", route, {"generate": "generate", "abstain": "abstain"})
    g.add_edge("generate", END)
    g.add_edge("abstain", END)
    return g.compile()
