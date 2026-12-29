# Author: Animesh Kumar Dubey

"""Runtime configuration, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import parse_qs, urlparse

KAFKA_PROTOCOLS = ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
KAFKA_SASL_MECHANISMS = ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512")
KAFKA_COMPRESSIONS = ("none", "gzip", "snappy", "lz4", "zstd")


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw in (None, ""):
        return default
    try:
        return int(raw)
    except ValueError:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from None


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


def postgres_sslmode(url: str) -> str:
    """The sslmode a DATABASE_URL asks for ("prefer" when it names none, as libpq does).

    The URL goes to libpq unchanged, so sslmode=require (what infra/terraform writes) makes
    the connection use TLS; this helper only reports it."""
    return parse_qs(urlparse(url).query).get("sslmode", ["prefer"])[0]


def redis_tls_options(url: str, ca_cert: str | None = None) -> dict[str, str]:
    """Extra redis-py options for REDIS_URL. ``rediss://`` turns on TLS (ElastiCache
    in-transit encryption, Azure Cache for Redis on 6380, Memorystore) and the server
    certificate is always verified. ``ca_cert`` (REDIS_CA_CERT) is the PEM text of a CA that
    is not in the system trust store (Memorystore's server CA) or the path of a file that
    holds it. A plain ``redis://`` URL gets no TLS options and ignores ``ca_cert``."""
    scheme = urlparse(url).scheme
    if scheme not in {"redis", "rediss"}:
        raise ValueError(f"REDIS_URL must start with redis:// or rediss://, got {scheme!r}://")
    if scheme == "redis":
        return {}
    options = {"ssl_cert_reqs": "required"}
    if ca_cert:
        if "-----BEGIN" in ca_cert:
            options["ssl_ca_data"] = ca_cert
        else:
            options["ssl_ca_certs"] = ca_cert
    return options


@dataclass(frozen=True)
class KafkaSecurity:
    """Kafka client security: PLAINTEXT locally; SASL_SSL with SCRAM (MSK, port 9096) or
    PLAIN (Event Hubs, Managed Service for Apache Kafka) in the cloud. Passed to every
    producer, consumer and admin client. The password never appears in repr() or in an
    error message."""

    protocol: str = "PLAINTEXT"
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = field(default=None, repr=False)
    ssl_ca_location: str | None = None

    def validate(self) -> "KafkaSecurity":
        if self.protocol not in KAFKA_PROTOCOLS:
            raise ValueError(f"KAFKA_SECURITY_PROTOCOL must be one of "
                             f"{', '.join(KAFKA_PROTOCOLS)}, got {self.protocol!r}")
        if self.protocol.startswith("SASL_"):
            if self.sasl_mechanism not in KAFKA_SASL_MECHANISMS:
                raise ValueError(f"KAFKA_SASL_MECHANISM must be one of "
                                 f"{', '.join(KAFKA_SASL_MECHANISMS)} with {self.protocol}, "
                                 f"got {self.sasl_mechanism!r}")
            missing = [name for name, value in (("KAFKA_SASL_USERNAME", self.sasl_username),
                                                ("KAFKA_SASL_PASSWORD", self.sasl_password))
                       if not value]
            if missing:
                raise ValueError(f"{self.protocol} with {self.sasl_mechanism} needs "
                                 f"{' and '.join(missing)}")
        elif self.sasl_mechanism and self.sasl_mechanism not in KAFKA_SASL_MECHANISMS:
            raise ValueError(f"KAFKA_SASL_MECHANISM must be one of "
                             f"{', '.join(KAFKA_SASL_MECHANISMS)}, got {self.sasl_mechanism!r}")
        if self.ssl_ca_location and self.protocol not in {"SSL", "SASL_SSL"}:
            raise ValueError("KAFKA_SSL_CA_LOCATION needs KAFKA_SECURITY_PROTOCOL SSL or SASL_SSL")
        return self

    def client_config(self) -> dict[str, str]:
        """librdkafka properties; the SASL ones only when the protocol uses SASL."""
        self.validate()
        conf = {"security.protocol": self.protocol}
        if self.protocol.startswith("SASL_"):
            conf["sasl.mechanism"] = str(self.sasl_mechanism)
            conf["sasl.username"] = str(self.sasl_username)
            conf["sasl.password"] = str(self.sasl_password)
        if self.ssl_ca_location:
            conf["ssl.ca.location"] = self.ssl_ca_location
        return conf

    @classmethod
    def from_env(cls) -> "KafkaSecurity":
        mechanism = _env_str("KAFKA_SASL_MECHANISM")
        return cls(
            protocol=(_env_str("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT") or "PLAINTEXT")
            .strip().upper(),
            sasl_mechanism=mechanism.strip().upper() if mechanism else None,
            sasl_username=_env_str("KAFKA_SASL_USERNAME"),
            sasl_password=os.getenv("KAFKA_SASL_PASSWORD") or None,
            ssl_ca_location=_env_str("KAFKA_SSL_CA_LOCATION"),
        )


@dataclass(frozen=True)
class Settings:
    db_path: Path = Path("docqa.db")
    api_key: str | None = None
    max_upload_mb: float = 20.0
    # What one document may cost to read (a small PDF can hold very many pages)
    max_pdf_pages: int = 2000
    max_document_chars: int = 5_000_000
    parse_timeout_s: float = 60.0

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
    kafka_security: KafkaSecurity = field(default_factory=KafkaSecurity)
    kafka_replication_factor: int = 1  # 3 on managed clusters
    kafka_create_topics: bool = True  # `docqa topics`: create missing topics, or only check
    kafka_compression: str = "lz4"  # Azure Event Hubs accepts only gzip or none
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

    # PostgreSQL (system of record when set) and Redis (cache, rate limit)
    database_url: str | None = None
    db_schema: str = "public"
    db_pool_min: int = 1
    db_pool_max: int = 5
    db_auto_migrate: bool = True
    hnsw_ef_search: int = 100
    ask_mode: str | None = None  # None: pg when DATABASE_URL is set, else hybrid
    redis_url: str | None = None
    redis_ca_cert: str | None = field(default=None, repr=False)  # PEM text or a file path
    redis_prefix: str = "docqa:"
    cache_answer_ttl_s: int = 300
    cache_embedding_ttl_s: int = 86400
    upload_rate_limit: int = 30
    upload_rate_window_s: int = 60
    worker_heartbeat_file: str | None = None

    @classmethod
    def from_env(cls) -> "Settings":
        d = cls()
        return cls(
            db_path=Path(_env_str("DOCQA_DB", str(d.db_path))),
            api_key=_env_str("DOCQA_API_KEY"),
            max_upload_mb=_env_float("MAX_UPLOAD_MB", d.max_upload_mb),
            max_pdf_pages=_env_int("MAX_PDF_PAGES", d.max_pdf_pages),
            max_document_chars=_env_int("MAX_DOCUMENT_CHARS", d.max_document_chars),
            parse_timeout_s=_env_float("PARSE_TIMEOUT_S", d.parse_timeout_s),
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
            kafka_security=KafkaSecurity.from_env(),
            kafka_replication_factor=_env_int("KAFKA_REPLICATION_FACTOR",
                                              d.kafka_replication_factor),
            kafka_create_topics=_env_bool("KAFKA_CREATE_TOPICS", d.kafka_create_topics),
            kafka_compression=(_env_str("KAFKA_COMPRESSION") or d.kafka_compression).lower(),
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
            database_url=_env_str("DATABASE_URL"),
            db_schema=_env_str("DB_SCHEMA", d.db_schema),
            db_pool_min=_env_int("DB_POOL_MIN", d.db_pool_min),
            db_pool_max=_env_int("DB_POOL_MAX", d.db_pool_max),
            db_auto_migrate=_env_bool("DB_AUTO_MIGRATE", d.db_auto_migrate),
            hnsw_ef_search=_env_int("HNSW_EF_SEARCH", d.hnsw_ef_search),
            ask_mode=_env_str("ASK_MODE"),
            redis_url=_env_str("REDIS_URL"),
            redis_ca_cert=_env_str("REDIS_CA_CERT"),
            redis_prefix=_env_str("REDIS_PREFIX", d.redis_prefix),
            cache_answer_ttl_s=_env_int("CACHE_ANSWER_TTL_S", d.cache_answer_ttl_s),
            cache_embedding_ttl_s=_env_int("CACHE_EMBEDDING_TTL_S", d.cache_embedding_ttl_s),
            upload_rate_limit=_env_int("UPLOAD_RATE_LIMIT", d.upload_rate_limit),
            upload_rate_window_s=_env_int("UPLOAD_RATE_WINDOW_S", d.upload_rate_window_s),
            worker_heartbeat_file=_env_str("WORKER_HEARTBEAT_FILE"),
        ).validate()

    def validate(self) -> "Settings":
        """Startup checks for the connection settings, so a bad value fails at once with
        the variable's name rather than on the first Kafka or Redis call."""
        self.kafka_security.validate()
        if self.kafka_replication_factor < 1:
            raise ValueError("KAFKA_REPLICATION_FACTOR must be at least 1, "
                             f"got {self.kafka_replication_factor}")
        if self.kafka_compression not in KAFKA_COMPRESSIONS:
            raise ValueError(f"KAFKA_COMPRESSION must be one of {', '.join(KAFKA_COMPRESSIONS)}, "
                             f"got {self.kafka_compression!r}")
        if self.redis_url:
            redis_tls_options(self.redis_url, self.redis_ca_cert)
        return self

    def api_keys(self) -> list[str]:
        """DOCQA_API_KEY may hold several keys separated by commas (one per client)."""
        return [k.strip() for k in (self.api_key or "").split(",") if k.strip()]

    def resolved_ask_mode(self) -> str:
        """Retrieval mode used by POST /ask and `ask` when the request names none."""
        from .retrieval import IN_PROCESS_MODES, PG_MODES

        mode = (self.ask_mode or ("pg" if self.database_url else "hybrid")).lower()
        if mode not in IN_PROCESS_MODES + PG_MODES:
            raise ValueError(f"ASK_MODE must be one of {', '.join(IN_PROCESS_MODES + PG_MODES)}")
        if mode in PG_MODES and not self.database_url:
            raise ValueError(f"ASK_MODE={mode} needs DATABASE_URL")
        return mode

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
