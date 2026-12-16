"""Runtime configuration, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw not in (None, "") else default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw not in (None, "") else default


def _env_str(name: str, default: str | None = None) -> str | None:
    raw = os.getenv(name)
    return raw if raw not in (None, "") else default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw in (None, ""):
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    db_path: Path = Path("docqa.db")
    api_key: str | None = None
    max_upload_mb: float = 20.0

    # Chunking
    chunk_max_words: int = 120
    chunk_overlap_sentences: int = 1

    # Retrieval
    bm25_k1: float = 1.5
    bm25_b: float = 0.75
    rrf_k: int = 60
    bm25_weight: float = 1.0
    vector_weight: float = 1.0
    candidates: int = 50

    # Answering
    answer_k: int = 5
    min_support: float = 0.45
    citation_policy: str = "drop"  # drop or flag

    # Providers
    llm_provider: str | None = None  # stub, openai or anthropic; None means auto
    embeddings_provider: str | None = None  # hashing or openai; None means auto
    openai_api_key: str | None = None
    openai_model: str = "gpt-4o-mini"
    openai_base_url: str = "https://api.openai.com/v1"
    openai_embed_model: str = "text-embedding-3-small"
    anthropic_api_key: str | None = None
    anthropic_model: str = "claude-sonnet-5-5"
    http_timeout: float = 60.0

    # Ingestion mode and Kafka
    ingest_mode: str = "sync"  # sync (in the request) or kafka (202, worker ingests)
    blob_dir: Path = Path("blobs")  # uploaded files, content addressed, for the worker
    kafka_bootstrap_servers: str | None = None
    kafka_client_id: str = "docqa"
    topic_uploaded: str = "docqa.document.uploaded"
    topic_ingested: str = "docqa.document.ingested"
    topic_dead_letter: str = "docqa.document.uploaded.dlt"
    topic_questions: str = "docqa.question.answered"
    ingest_group_id: str = "docqa-ingest"
    analytics_group_id: str = "docqa-analytics"
    max_attempts: int = 3
    retry_backoff_ms: int = 500
    retry_backoff_max_ms: int = 8000
    publish_timeout_s: float = 10.0
    analytics_events: bool = True
    analytics_buffer_messages: int = 10000
    analytics_include_question: bool = False

    @classmethod
    def from_env(cls) -> "Settings":
        d = cls()
        return cls(
            db_path=Path(_env_str("DOCQA_DB", str(d.db_path))),
            api_key=_env_str("DOCQA_API_KEY"),
            max_upload_mb=_env_float("MAX_UPLOAD_MB", d.max_upload_mb),
            chunk_max_words=_env_int("CHUNK_MAX_WORDS", d.chunk_max_words),
            chunk_overlap_sentences=_env_int("CHUNK_OVERLAP_SENTENCES", d.chunk_overlap_sentences),
            bm25_k1=_env_float("BM25_K1", d.bm25_k1),
            bm25_b=_env_float("BM25_B", d.bm25_b),
            rrf_k=_env_int("RRF_K", d.rrf_k),
            bm25_weight=_env_float("BM25_WEIGHT", d.bm25_weight),
            vector_weight=_env_float("VECTOR_WEIGHT", d.vector_weight),
            candidates=_env_int("RETRIEVAL_CANDIDATES", d.candidates),
            answer_k=_env_int("ANSWER_K", d.answer_k),
            min_support=_env_float("MIN_SUPPORT", d.min_support),
            citation_policy=_env_str("CITATION_POLICY", d.citation_policy),
            llm_provider=_env_str("LLM_PROVIDER"),
            embeddings_provider=_env_str("EMBEDDINGS_PROVIDER"),
            openai_api_key=_env_str("OPENAI_API_KEY"),
            openai_model=_env_str("OPENAI_MODEL", d.openai_model),
            openai_base_url=_env_str("OPENAI_BASE_URL", d.openai_base_url).rstrip("/"),
            openai_embed_model=_env_str("OPENAI_EMBED_MODEL", d.openai_embed_model),
            anthropic_api_key=_env_str("ANTHROPIC_API_KEY"),
            anthropic_model=_env_str("ANTHROPIC_MODEL", d.anthropic_model),
            http_timeout=_env_float("HTTP_TIMEOUT", d.http_timeout),
            ingest_mode=(_env_str("INGEST_MODE", d.ingest_mode) or d.ingest_mode).lower(),
            blob_dir=Path(_env_str("DOCQA_BLOB_DIR", str(d.blob_dir))),
            kafka_bootstrap_servers=_env_str("KAFKA_BOOTSTRAP_SERVERS"),
            kafka_client_id=_env_str("KAFKA_CLIENT_ID", d.kafka_client_id),
            topic_uploaded=_env_str("KAFKA_TOPIC_UPLOADED", d.topic_uploaded),
            topic_ingested=_env_str("KAFKA_TOPIC_INGESTED", d.topic_ingested),
            topic_dead_letter=_env_str("KAFKA_TOPIC_DLT", d.topic_dead_letter),
            topic_questions=_env_str("KAFKA_TOPIC_QUESTIONS", d.topic_questions),
            ingest_group_id=_env_str("KAFKA_INGEST_GROUP", d.ingest_group_id),
            analytics_group_id=_env_str("KAFKA_ANALYTICS_GROUP", d.analytics_group_id),
            max_attempts=_env_int("KAFKA_MAX_ATTEMPTS", d.max_attempts),
            retry_backoff_ms=_env_int("KAFKA_RETRY_BACKOFF_MS", d.retry_backoff_ms),
            retry_backoff_max_ms=_env_int("KAFKA_RETRY_BACKOFF_MAX_MS", d.retry_backoff_max_ms),
            publish_timeout_s=_env_float("KAFKA_PUBLISH_TIMEOUT_S", d.publish_timeout_s),
            analytics_events=_env_bool("ANALYTICS_EVENTS", d.analytics_events),
            analytics_buffer_messages=_env_int("ANALYTICS_BUFFER_MESSAGES",
                                               d.analytics_buffer_messages),
            analytics_include_question=_env_bool("ANALYTICS_INCLUDE_QUESTION",
                                                 d.analytics_include_question),
        )

    def resolved_llm_provider(self) -> str:
        if self.llm_provider:
            provider = self.llm_provider.lower()
            if provider not in {"stub", "openai", "anthropic"}:
                raise ValueError(
                    f"LLM_PROVIDER must be stub, openai or anthropic, got {provider!r}"
                )
            return provider
        if self.anthropic_api_key:
            return "anthropic"
        if self.openai_api_key:
            return "openai"
        return "stub"

    def resolved_embeddings_provider(self) -> str:
        if self.embeddings_provider:
            provider = self.embeddings_provider.lower()
            if provider not in {"hashing", "openai"}:
                raise ValueError(f"EMBEDDINGS_PROVIDER must be hashing or openai, got {provider!r}")
            return provider
        return "openai" if self.openai_api_key else "hashing"

    def resolved_ingest_mode(self) -> str:
        mode = self.ingest_mode.lower()
        if mode not in {"sync", "kafka"}:
            raise ValueError(f"INGEST_MODE must be sync or kafka, got {mode!r}")
        if mode == "kafka" and not self.kafka_bootstrap_servers:
            raise ValueError("INGEST_MODE=kafka needs KAFKA_BOOTSTRAP_SERVERS")
        return mode
