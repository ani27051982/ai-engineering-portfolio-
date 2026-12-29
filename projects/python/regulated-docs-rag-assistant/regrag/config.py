# Runtime settings, read once from environment variables, with validation of the Kafka and
# Redis security settings so a wrong value stops the process with the variable's name.
#
# Author: Animesh Kumar Dubey

"""Settings from the environment. Nothing here opens a connection."""

from __future__ import annotations

import os
from dataclasses import dataclass, field, replace
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
KAFKA_PROTOCOLS = ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
KAFKA_SASL_MECHANISMS = ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512")
KAFKA_COMPRESSIONS = ("none", "gzip", "snappy", "lz4", "zstd")
ASK_MODES = ("hybrid", "bm25", "dense")
GENERATORS = ("auto", "extractive", "misattributing", "openai", "anthropic")
EMBEDDERS = ("hashing", "openai", "voyage")
VOYAGE_DIMS = (256, 512, 1024, 2048)  # the sizes voyage-3.5-lite offers; none fits vector(384)
ASK_K = 5  # chunks retrieved per question; the generator reads the top ANSWER_TOP_N of them
SEARCH_BACKENDS = ("memory", "postgres")


class ConfigError(ValueError):
    """A setting has an invalid value; the message names the variable, never a secret."""


def _env(name: str, default: str = "") -> str:
    value = os.getenv(name)
    return default if value is None or value == "" else value


def _int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw in (None, ""):
        return default
    try:
        return int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be an integer") from None


def _float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw in (None, ""):
        return default
    try:
        return float(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a number") from None


def _bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw in (None, ""):
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str = ""
    topic_prefix: str = "regrag-py"
    client_id: str = "regrag-py"
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str = ""
    sasl_username: str = ""
    sasl_password: str = field(default="", repr=False)
    ssl_ca_location: str = ""
    compression: str = "zstd"  # Azure Event Hubs accepts only gzip or none
    replication_factor: int = 1
    partitions: int = 3
    create_topics: bool = True
    stats_group: str = "regrag-py-doc-stats"
    max_attempts: int = 3
    retry_backoff_ms: int = 200
    retry_backoff_max_ms: int = 5000
    publish_timeout_s: float = 10.0

    @property
    def enabled(self) -> bool:
        return bool(self.bootstrap_servers)

    @property
    def answers_topic(self) -> str:
        return f"{self.topic_prefix}.answers.v1"

    @property
    def answers_dlt(self) -> str:
        return f"{self.topic_prefix}.answers.v1.dlt"

    @property
    def corpus_topic(self) -> str:
        return f"{self.topic_prefix}.corpus.v1"

    @property
    def topics(self) -> tuple[str, ...]:
        return (self.answers_topic, self.answers_dlt, self.corpus_topic)

    def security_config(self) -> dict[str, str]:
        """librdkafka settings shared by every producer, consumer and admin client."""
        conf = {"security.protocol": self.security_protocol}
        if self.security_protocol.startswith("SASL"):
            conf["sasl.mechanism"] = self.sasl_mechanism
            conf["sasl.username"] = self.sasl_username
            conf["sasl.password"] = self.sasl_password
        if self.security_protocol in ("SSL", "SASL_SSL") and self.ssl_ca_location:
            conf["ssl.ca.location"] = self.ssl_ca_location
        return conf


@dataclass(frozen=True)
class Settings:
    corpus_dir: Path = PROJECT_ROOT / "data" / "corpus"
    golden_path: Path = PROJECT_ROOT / "data" / "eval" / "golden.jsonl"
    schema_dir: Path = PROJECT_ROOT / "schemas"
    api_keys: tuple[str, ...] = field(default=(), repr=False)
    chunk_max_words: int = 160
    chunk_overlap_sentences: int = 1
    bm25_k1: float = 1.2
    bm25_b: float = 0.75
    rrf_k: int = 60
    candidates: int = 50
    answer_top_n: int = 3
    min_support: float = 0.5
    citation_support: float = 0.6
    citation_check: bool = True
    ask_mode: str = "hybrid"
    search_backend: str = "memory"
    generator: str = "auto"
    embedder: str = "hashing"
    embedding_dim: int = 384
    openai_api_key: str = field(default="", repr=False)
    openai_model: str = "gpt-4o-mini"
    openai_base_url: str = "https://api.openai.com/v1"
    openai_embed_model: str = "text-embedding-3-small"
    anthropic_api_key: str = field(default="", repr=False)
    anthropic_model: str = "claude-sonnet-5-5"
    anthropic_base_url: str = "https://api.anthropic.com"
    voyage_api_key: str = field(default="", repr=False)
    voyage_model: str = "voyage-3.5-lite"
    voyage_base_url: str = "https://api.voyageai.com/v1"
    http_timeout: float = 60.0
    database_url: str = field(default="", repr=False)
    db_schema: str = "public"
    db_pool_min: int = 1
    db_pool_max: int = 5
    db_auto_migrate: bool = True
    hnsw_ef_search: int = 100
    redis_url: str = field(default="", repr=False)
    redis_prefix: str = "regrag:"
    redis_ca_cert: str = ""
    cache_answer_ttl_s: int = 300
    cache_embedding_ttl_s: int = 86400
    ask_rate_limit: int = 120
    ask_rate_window_s: int = 60
    kafka: KafkaSettings = field(default_factory=KafkaSettings)
    outbox_poll_interval_s: float = 1.0
    outbox_batch: int = 100
    heartbeat_file: str = ""
    log_level: str = "INFO"
    log_format: str = "json"

    def with_(self, **changes) -> Settings:
        return replace(self, **changes)

    def validate(self) -> Settings:
        if self.ask_mode not in ASK_MODES:
            raise ConfigError(f"ASK_MODE must be one of {', '.join(ASK_MODES)}")
        if self.search_backend not in SEARCH_BACKENDS:
            raise ConfigError(f"SEARCH_BACKEND must be one of {', '.join(SEARCH_BACKENDS)}")
        if self.search_backend == "postgres" and not self.database_url:
            raise ConfigError("SEARCH_BACKEND=postgres needs DATABASE_URL")
        if self.generator not in GENERATORS:
            raise ConfigError(f"GENERATOR must be one of {', '.join(GENERATORS)}")
        if self.embedder not in EMBEDDERS:
            raise ConfigError(f"EMBEDDINGS_PROVIDER must be one of {', '.join(EMBEDDERS)}")
        for name, chosen, provider, key in (
            ("LLM_PROVIDER", self.generator, "anthropic", self.anthropic_api_key),
            ("LLM_PROVIDER", self.generator, "openai", self.openai_api_key),
            ("EMBEDDINGS_PROVIDER", self.embedder, "openai", self.openai_api_key),
            ("EMBEDDINGS_PROVIDER", self.embedder, "voyage", self.voyage_api_key),
        ):
            if chosen == provider and not key:
                raise ConfigError(f"{name}={provider} needs {provider.upper()}_API_KEY")
        if self.embedder == "voyage":
            sizes = ", ".join(map(str, VOYAGE_DIMS))
            if self.database_url:
                raise ConfigError("EMBEDDINGS_PROVIDER=voyage works only in memory (without DATABASE_URL): the "
                                  f"database stores vector(384) and Voyage offers {sizes} dimensions")
            if self.embedding_dim not in VOYAGE_DIMS:
                raise ConfigError(f"EMBEDDING_DIM must be one of {sizes} with EMBEDDINGS_PROVIDER=voyage")
        if not 0.0 <= self.min_support <= 1.0:
            raise ConfigError("MIN_SUPPORT must be between 0 and 1")
        if not 0.0 < self.citation_support <= 1.0:
            raise ConfigError("CITATION_SUPPORT must be above 0 and at most 1")
        if not 1 <= self.answer_top_n <= ASK_K:
            raise ConfigError(f"ANSWER_TOP_N must be between 1 and {ASK_K}")
        if self.rrf_k < 1:
            raise ConfigError("RRF_K must be at least 1")
        if self.candidates < 1:
            raise ConfigError("RETRIEVAL_CANDIDATES must be at least 1")
        if self.chunk_overlap_sentences < 0:
            raise ConfigError("CHUNK_OVERLAP_SENTENCES must be 0 or more")
        if self.ask_rate_window_s < 1:
            raise ConfigError("ASK_RATE_WINDOW_S must be at least 1")
        if self.chunk_max_words < 20:
            raise ConfigError("CHUNK_MAX_WORDS must be at least 20")
        if self.embedding_dim < 8:
            raise ConfigError("EMBEDDING_DIM must be at least 8")
        if self.redis_url and not self.redis_url.startswith(("redis://", "rediss://")):
            raise ConfigError("REDIS_URL must start with redis:// or rediss://")
        k = self.kafka
        if k.security_protocol not in KAFKA_PROTOCOLS:
            raise ConfigError(f"KAFKA_SECURITY_PROTOCOL must be one of {', '.join(KAFKA_PROTOCOLS)}")
        if k.security_protocol.startswith("SASL"):
            if k.sasl_mechanism not in KAFKA_SASL_MECHANISMS:
                raise ConfigError(
                    f"KAFKA_SASL_MECHANISM must be one of {', '.join(KAFKA_SASL_MECHANISMS)} with SASL"
                )
            if not k.sasl_username or not k.sasl_password:
                raise ConfigError("KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD are required with SASL")
        if k.replication_factor < 1:
            raise ConfigError("KAFKA_REPLICATION_FACTOR must be at least 1")
        if k.max_attempts < 1:
            raise ConfigError("KAFKA_MAX_ATTEMPTS must be at least 1")
        if k.compression not in KAFKA_COMPRESSIONS:
            raise ConfigError(f"KAFKA_COMPRESSION must be one of {', '.join(KAFKA_COMPRESSIONS)}")
        return self


def load_settings() -> Settings:
    keys = tuple(k.strip() for k in _env("REGRAG_API_KEY").split(",") if k.strip())
    kafka = KafkaSettings(
        bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS"),
        topic_prefix=_env("KAFKA_TOPIC_PREFIX", "regrag-py"),
        client_id=_env("KAFKA_CLIENT_ID", "regrag-py"),
        security_protocol=_env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").upper(),
        sasl_mechanism=_env("KAFKA_SASL_MECHANISM").upper(),
        sasl_username=_env("KAFKA_SASL_USERNAME"),
        sasl_password=_env("KAFKA_SASL_PASSWORD"),
        ssl_ca_location=_env("KAFKA_SSL_CA_LOCATION"),
        compression=_env("KAFKA_COMPRESSION", "zstd").lower(),
        replication_factor=_int("KAFKA_REPLICATION_FACTOR", 1),
        partitions=_int("KAFKA_PARTITIONS", 3),
        create_topics=_bool("KAFKA_CREATE_TOPICS", True),
        stats_group=_env("KAFKA_STATS_GROUP", "regrag-py-doc-stats"),
        max_attempts=_int("KAFKA_MAX_ATTEMPTS", 3),
        retry_backoff_ms=_int("KAFKA_RETRY_BACKOFF_MS", 200),
        retry_backoff_max_ms=_int("KAFKA_RETRY_BACKOFF_MAX_MS", 5000),
        publish_timeout_s=_float("KAFKA_PUBLISH_TIMEOUT_S", 10.0),
    )
    openai_key = _env("OPENAI_API_KEY")
    anthropic_key = _env("ANTHROPIC_API_KEY")
    # an API key alone never moves the embeddings: that would re-embed the stored corpus
    embedder = _env("EMBEDDINGS_PROVIDER", "hashing").lower()
    settings = Settings(
        corpus_dir=Path(_env("CORPUS_DIR", str(PROJECT_ROOT / "data" / "corpus"))),
        golden_path=Path(_env("GOLDEN_PATH", str(PROJECT_ROOT / "data" / "eval" / "golden.jsonl"))),
        schema_dir=Path(_env("REGRAG_SCHEMA_DIR", str(PROJECT_ROOT / "schemas"))),
        api_keys=keys,
        chunk_max_words=_int("CHUNK_MAX_WORDS", 160),
        chunk_overlap_sentences=_int("CHUNK_OVERLAP_SENTENCES", 1),
        bm25_k1=_float("BM25_K1", 1.2),
        bm25_b=_float("BM25_B", 0.75),
        rrf_k=_int("RRF_K", 60),
        candidates=_int("RETRIEVAL_CANDIDATES", 50),
        answer_top_n=_int("ANSWER_TOP_N", 3),
        min_support=_float("MIN_SUPPORT", 0.5),
        citation_support=_float("CITATION_SUPPORT", 0.6),
        citation_check=_bool("CITATION_CHECK", True),
        ask_mode=_env("ASK_MODE", "hybrid").lower(),
        search_backend=_env("SEARCH_BACKEND", "memory").lower(),
        generator=_env("LLM_PROVIDER", "auto").lower(),
        embedder=embedder,
        embedding_dim=_int("EMBEDDING_DIM", 512 if embedder == "voyage" else 384),
        openai_api_key=openai_key,
        openai_model=_env("OPENAI_MODEL", "gpt-4o-mini"),
        openai_base_url=_env("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/"),
        openai_embed_model=_env("OPENAI_EMBED_MODEL", "text-embedding-3-small"),
        anthropic_api_key=anthropic_key,
        anthropic_model=_env("ANTHROPIC_MODEL", "claude-sonnet-5-5"),
        anthropic_base_url=_env("ANTHROPIC_BASE_URL", "https://api.anthropic.com").rstrip("/"),
        voyage_api_key=_env("VOYAGE_API_KEY"),
        voyage_model=_env("VOYAGE_MODEL", "voyage-3.5-lite"),
        voyage_base_url=_env("VOYAGE_BASE_URL", "https://api.voyageai.com/v1").rstrip("/"),
        http_timeout=_float("HTTP_TIMEOUT", 60.0),
        database_url=_env("DATABASE_URL"),
        db_schema=_env("DB_SCHEMA", "public"),
        db_pool_min=_int("DB_POOL_MIN", 1),
        db_pool_max=_int("DB_POOL_MAX", 5),
        db_auto_migrate=_bool("DB_AUTO_MIGRATE", True),
        hnsw_ef_search=_int("HNSW_EF_SEARCH", 100),
        redis_url=_env("REDIS_URL"),
        redis_prefix=_env("REDIS_PREFIX", "regrag:"),
        redis_ca_cert=_env("REDIS_CA_CERT"),
        cache_answer_ttl_s=_int("CACHE_ANSWER_TTL_S", 300),
        cache_embedding_ttl_s=_int("CACHE_EMBEDDING_TTL_S", 86400),
        ask_rate_limit=_int("ASK_RATE_LIMIT", 120),
        ask_rate_window_s=_int("ASK_RATE_WINDOW_S", 60),
        kafka=kafka,
        outbox_poll_interval_s=_float("OUTBOX_POLL_INTERVAL_S", 1.0),
        outbox_batch=_int("OUTBOX_BATCH", 100),
        heartbeat_file=_env("WORKER_HEARTBEAT_FILE"),
        log_level=_env("LOG_LEVEL", "INFO").upper(),
        log_format=_env("LOG_FORMAT", "json").lower(),
    )
    if settings.generator == "auto" and anthropic_key:
        settings = settings.with_(generator="anthropic")
    elif settings.generator == "auto" and openai_key:
        settings = settings.with_(generator="openai")
    return settings.validate()
