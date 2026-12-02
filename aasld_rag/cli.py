from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

from .config import get_settings


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="aasld")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("ingest", help="chunk + embed + index cleaned JSON documents, then build the graph")
    p.add_argument("--data-dir")
    sub.add_parser("build-graph", help="rebuild the GraphRAG index from stored chunks")
    p = sub.add_parser("serve", help="run the FastAPI service")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=8000)
    p = sub.add_parser("hdfs-load", help="upload cleaned documents to HDFS as one NDJSON file")
    p.add_argument("--data-dir")
    p.add_argument("--dest", help="HDFS directory (default AASLD_HDFS_INPUT_DIR)")
    p = sub.add_parser("vertex-setup", help="create and deploy the Vertex AI Vector Search index")
    p.add_argument("--index-name", default="aasld-chunks")
    p = sub.add_parser("search", help="query the local index from the terminal")
    p.add_argument("query")
    p.add_argument("--mode", default="hybrid")
    p.add_argument("-k", type=int, default=5)

    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    s = get_settings()

    if a.cmd == "serve":
        import uvicorn

        uvicorn.run("aasld_rag.api.app:app_factory", factory=True, host=a.host, port=a.port)
    elif a.cmd == "ingest":
        from .ingest.pipeline import iter_cleaned_json
        from .services import build_services

        s.autoload_local = False
        svc = build_services(s)
        stats = svc.ingest.ingest_documents(iter_cleaned_json(a.data_dir or s.data_dir))
        svc.ingest.build_graph(s.graph_min_edge_weight)
        print(f"ingested {stats.documents} documents, {stats.chunks} chunks")
    elif a.cmd == "build-graph":
        from .services import build_services

        s.autoload_local = False
        g = build_services(s).ingest.build_graph(s.graph_min_edge_weight)
        print(f"graph: {g.graph.number_of_nodes()} entities, {g.graph.number_of_edges()} edges, {len(g.communities)} communities")
    elif a.cmd == "hdfs-load":
        from .hdfs import WebHDFS
        from .ingest.pipeline import iter_cleaned_json

        dest = (a.dest or s.hdfs_input_dir).rstrip("/")
        lines = []
        for doc in iter_cleaned_json(a.data_dir or s.data_dir):
            doc.get("content", {}).pop("full_text", None)  # sections carry the text; avoid doubling the payload
            lines.append(json.dumps(doc, ensure_ascii=False))
        fs = WebHDFS(s.hdfs_url, s.hdfs_user)
        fs.mkdirs(dest)
        fs.write(f"{dest}/documents.ndjson", ("\n".join(lines) + "\n").encode())
        print(f"wrote {len(lines)} documents to hdfs:{dest}/documents.ndjson")
    elif a.cmd == "vertex-setup":
        from .embeddings import build_embedder
        from .stores.vertex_admin import setup_vertex

        dim = getattr(build_embedder(s), "dim", s.embedding_dim)
        print(json.dumps(setup_vertex(s.gcp_project, s.gcp_location, dim, s.vertex_deployed_index_id, a.index_name), indent=2))
    elif a.cmd == "search":
        from .services import build_services

        svc = build_services(s)
        for i, h in enumerate(svc.searcher.search(a.query, a.k, a.mode), 1):
            print(f"{i}. [{h.score:.4f}] {h.chunk.breadcrumb}\n   {h.chunk.text[:200]}...")


if __name__ == "__main__":
    main()
