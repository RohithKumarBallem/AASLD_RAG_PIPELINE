from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All settings come from AASLD_* environment variables (or a .env file)."""

    model_config = SettingsConfigDict(env_prefix="AASLD_", env_file=".env", extra="ignore")

    # "local" runs fully in-process (in-memory vectors/BM25, SQLite); "cloud" uses
    # Vertex AI Vector Search, Elasticsearch and PostgreSQL.
    backend: Literal["local", "cloud"] = "local"
    data_dir: str = "Pipeline-1 Outputs/cleaned_data"
    local_db_path: str = ":memory:"
    autoload_local: bool = True

    # embeddings
    embedder: Literal["hashing", "sentence-transformers", "vertex"] = "hashing"
    embedding_model: str = "pritamdeka/S-Bluebert-snli-multinli-stsb"
    embedding_dim: int = 384
    vertex_embedding_model: str = "text-embedding-005"

    # chunking
    chunk_max_chars: int = 1800
    chunk_min_chars: int = 250

    # PostgreSQL
    postgres_dsn: str = "postgresql://aasld:aasld@localhost:5432/aasld"
    postgres_pool_max: int = 10

    # Elasticsearch
    es_url: str = "http://localhost:9200"
    es_index: str = "aasld-chunks"

    # Vertex AI Vector Search
    gcp_project: str = ""
    gcp_location: str = "us-central1"
    vertex_index_id: str = ""
    vertex_endpoint_id: str = ""
    vertex_deployed_index_id: str = "aasld_deployed"

    # generation (LangChain chat model). "extractive" needs no model at all.
    llm_provider: Literal["extractive", "vertex"] = "extractive"
    llm_model: str = "gemini-2.0-flash"

    # graph
    graph_path: str = "data/graph.json"
    graph_min_edge_weight: int = 2

    # API
    cache_ttl_seconds: int = 300
    cache_max_entries: int = 2048
    max_page_size: int = 50
    candidate_pool: int = 100

    # HDFS (WebHDFS)
    hdfs_url: str = "http://localhost:9870"
    hdfs_user: str = "root"
    hdfs_input_dir: str = "/aasld/cleaned"


@lru_cache
def get_settings() -> Settings:
    return Settings()
