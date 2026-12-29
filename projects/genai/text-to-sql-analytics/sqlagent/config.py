# Author: Animesh Kumar Dubey

"""Settings read from the environment, plus connection settings for managed services.

Every variable has an offline default. ``DATABASE_URL``, ``REDIS_URL`` and
``KAFKA_BOOTSTRAP_SERVERS`` switch on Postgres, Redis and Kafka; without them the
warehouse is a local DuckDB file, the schema index and the logs live in memory, caches
are in process and no events are published.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import parse_qs, urlparse

PROJECT_ROOT = Path(__file__).resolve().parent.parent

_TRUE = {"1", "true", "yes", "on"}
_KAFKA_PROTOCOLS = {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"}
_KAFKA_MECHANISMS = {"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"}


class ConfigError(ValueError):
    pass


def _get(env: Mapping[str, str], name: str, default: str) -> str:
    value = env.get(name)
    return default if value is None or value == "" else value


def _int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = _get(env, name, str(default))
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc


def _float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = _get(env, name, str(default))
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc


def _bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    return _get(env, name, "true" if default else "false").strip().lower() in _TRUE


@dataclass(frozen=True)
class KafkaSecurity:
    """librdkafka security settings for a managed broker (MSK, Event Hubs, Managed Kafka)."""

    protocol: str = "PLAINTEXT"
    mechanism: str | None = None
    username: str | None = None
    password: str | None = None
    ca_location: str | None = None

    def client_config(self) -> dict[str, str]:
        conf: dict[str, str] = {"security.protocol": self.protocol}
        if self.protocol.startswith("SASL"):
            if not self.mechanism:
                raise ConfigError("KAFKA_SASL_MECHANISM is required with a SASL protocol")
            conf["sasl.mechanism"] = self.mechanism
            if not self.username or not self.password:
                raise ConfigError(f"{self.mechanism} needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")
            conf["sasl.username"] = self.username
            conf["sasl.password"] = self.password
        if self.ca_location:
            conf["ssl.ca.location"] = self.ca_location
        return conf


@dataclass(frozen=True)
class RedisConnection:
    url: str
    tls: bool
    db: int


def parse_redis_url(url: str) -> RedisConnection:
    try:
        parsed = urlparse(url)
        parsed.port  # noqa: B018 - raises for a port that is no number
    except ValueError as exc:
        raise ConfigError(f"REDIS_URL cannot be read: {exc}") from exc
    if parsed.scheme not in {"redis", "rediss"}:
        raise ConfigError(f"REDIS_URL must start with redis:// or rediss://, got {parsed.scheme!r}")
    db = parse_qs(parsed.query).get("db", [parsed.path.strip("/") or "0"])[0]  # as the client reads it
    if not (db.isascii() and db.isdigit()):
        raise ConfigError(f"REDIS_URL must end in a database number (redis://host:6379/14), got {db!r}")
    return RedisConnection(url=url, tls=parsed.scheme == "rediss", db=int(db))


def postgres_sslmode(url: str) -> str:
    """The sslmode a DATABASE_URL asks for ("prefer" when it names none, as libpq does)."""
    query = parse_qs(urlparse(url).query)
    return query.get("sslmode", ["prefer"])[0]


def parse_api_keys(raw: str) -> dict[str, str | None]:
    """``key=Region`` pairs, comma separated; ``key=*`` (or a bare key) sees every region. A key
    may contain ``=`` itself. ``key=`` without a region is an error: it must not open them all."""
    keys: dict[str, str | None] = {}
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        key, _, tenant = item.rpartition("=") if "=" in item else (item, "", "*")
        key, tenant = key.strip(), tenant.strip()
        if not key:
            raise ConfigError("SQLAGENT_API_KEYS has an empty key")
        if not tenant:
            raise ConfigError("SQLAGENT_API_KEYS has a key without a region; write key=* for every region")
        keys[key] = None if tenant == "*" else tenant
    return keys


@dataclass(frozen=True)
class Settings:
    # stores
    database_url: str | None = None
    db_schema: str = "public"
    db_pool_size: int = 4
    warehouse_backend: str = "duckdb"
    warehouse_path: Path = Path("var/retail.duckdb")
    warehouse_schema: str = "warehouse"
    warehouse_database_url: str | None = None
    reader_role: str = "texttosql_reader"
    eval_report_path: Path = Path("var/eval_report.json")
    redis_url: str | None = None
    redis_prefix: str = "sql:"
    redis_ca_cert: str | None = None
    kafka_bootstrap_servers: str | None = None
    kafka: KafkaSecurity = field(default_factory=KafkaSecurity)
    topic_prefix: str = "sql."
    kafka_max_attempts: int = 3
    kafka_backoff_ms: int = 500
    kafka_backoff_max_ms: int = 8000
    kafka_publish_timeout_s: float = 10.0
    kafka_create_topics: bool = True
    kafka_replication_factor: int = 1

    # models
    llm_provider: str = "standin"
    openai_api_key: str | None = None
    openai_base_url: str = "https://api.openai.com/v1"
    openai_model: str = "gpt-4o-mini"
    openai_embed_model: str = "text-embedding-3-small"
    anthropic_api_key: str | None = None
    anthropic_base_url: str = "https://api.anthropic.com"
    anthropic_model: str = "claude-sonnet-5-5"
    embeddings_provider: str = "hashing"
    embedding_dim: int = 384
    http_timeout_s: float = 60.0
    http_max_retries: int = 3
    price_input_per_mtok: float = 0.0
    price_output_per_mtok: float = 0.0
    summary_use_llm: bool = True

    # retrieval and generation
    retrieval_top_k: int = 24
    context_token_budget: int = 1800
    context_max_tables: int = 6
    context_max_examples: int = 3
    max_repairs: int = 2

    # SQL guard and execution
    max_rows: int = 500
    max_sql_chars: int = 8000
    statement_timeout_ms: int = 5000
    max_plan_cost: float = 2_000_000.0
    max_plan_rows: float = 50_000_000.0

    # API
    api_keys: dict[str, str | None] = field(default_factory=dict)
    require_api_keys: bool = False
    result_cache_ttl_s: int = 600
    llm_cache_ttl_s: int = 7 * 24 * 3600
    rate_limit_per_minute: int = 60
    path_prefix: str = "/api"

    @property
    def topic_query_executed(self) -> str:
        return f"{self.topic_prefix}query.executed"

    @property
    def topic_query_executed_dlt(self) -> str:
        return f"{self.topic_prefix}query.executed.dlt"

    @property
    def topic_feedback(self) -> str:
        return f"{self.topic_prefix}feedback.submitted"

    @property
    def topic_feedback_dlt(self) -> str:
        return f"{self.topic_prefix}feedback.submitted.dlt"

    @property
    def audit_group(self) -> str:
        return "sql-audit"

    @property
    def feedback_group(self) -> str:
        return "sql-feedback"

    @property
    def model_configured(self) -> bool:
        return self.llm_provider != "standin"

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if env is None else env
        openai_key = env.get("OPENAI_API_KEY") or None
        anthropic_key = env.get("ANTHROPIC_API_KEY") or None
        default_llm = "anthropic" if anthropic_key else ("openai" if openai_key else "standin")
        llm_provider = _get(env, "LLM_PROVIDER", default_llm).lower()
        if llm_provider not in {"standin", "openai", "anthropic"}:
            raise ConfigError(f"LLM_PROVIDER must be standin, openai or anthropic, got {llm_provider!r}")
        embeddings = _get(env, "EMBEDDINGS_PROVIDER", "openai" if openai_key else "hashing").lower()
        if embeddings not in {"hashing", "openai"}:
            raise ConfigError(f"EMBEDDINGS_PROVIDER must be hashing or openai, got {embeddings!r}")

        protocol = _get(env, "KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").upper()
        if protocol not in _KAFKA_PROTOCOLS:
            raise ConfigError(f"KAFKA_SECURITY_PROTOCOL must be one of {sorted(_KAFKA_PROTOCOLS)}")
        mechanism = env.get("KAFKA_SASL_MECHANISM") or None
        if mechanism is not None:
            mechanism = mechanism.upper()
            if mechanism not in _KAFKA_MECHANISMS:
                raise ConfigError(f"KAFKA_SASL_MECHANISM must be one of {sorted(_KAFKA_MECHANISMS)}")
        kafka = KafkaSecurity(
            protocol=protocol,
            mechanism=mechanism,
            username=env.get("KAFKA_SASL_USERNAME") or None,
            password=env.get("KAFKA_SASL_PASSWORD") or None,
            ca_location=env.get("KAFKA_SSL_CA_LOCATION") or None,
        )

        redis_url = env.get("REDIS_URL") or None
        if redis_url:
            parse_redis_url(redis_url)  # validate early
        database_url = env.get("DATABASE_URL") or None
        backend = _get(env, "WAREHOUSE_BACKEND", "postgres" if database_url else "duckdb").lower()
        if backend not in {"duckdb", "postgres"}:
            raise ConfigError(f"WAREHOUSE_BACKEND must be duckdb or postgres, got {backend!r}")
        if backend == "postgres" and not (database_url or env.get("WAREHOUSE_DATABASE_URL")):
            raise ConfigError("WAREHOUSE_BACKEND=postgres needs DATABASE_URL or WAREHOUSE_DATABASE_URL")
        prefix = _get(env, "API_PATH_PREFIX", "/api").rstrip("/")
        if prefix and not prefix.startswith("/"):
            raise ConfigError("API_PATH_PREFIX must start with /")

        settings = cls(
            database_url=database_url,
            db_schema=_get(env, "DB_SCHEMA", "public"),
            db_pool_size=_int(env, "DB_POOL_SIZE", 4),
            warehouse_backend=backend,
            warehouse_path=Path(_get(env, "WAREHOUSE_PATH", "var/retail.duckdb")),
            warehouse_schema=_get(env, "WAREHOUSE_SCHEMA", "warehouse"),
            warehouse_database_url=env.get("WAREHOUSE_DATABASE_URL") or None,
            reader_role=_get(env, "WAREHOUSE_READER_ROLE", "texttosql_reader"),
            eval_report_path=Path(_get(env, "EVAL_REPORT_PATH", "var/eval_report.json")),
            redis_url=redis_url,
            redis_prefix=_get(env, "REDIS_KEY_PREFIX", "sql:"),
            redis_ca_cert=env.get("REDIS_CA_CERT") or None,
            kafka_bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS") or None,
            kafka=kafka,
            topic_prefix=_get(env, "KAFKA_TOPIC_PREFIX", "sql."),
            kafka_max_attempts=_int(env, "KAFKA_MAX_ATTEMPTS", 3),
            kafka_backoff_ms=_int(env, "KAFKA_RETRY_BACKOFF_MS", 500),
            kafka_backoff_max_ms=_int(env, "KAFKA_RETRY_BACKOFF_MAX_MS", 8000),
            kafka_publish_timeout_s=_float(env, "KAFKA_PUBLISH_TIMEOUT_S", 10.0),
            kafka_create_topics=_bool(env, "KAFKA_CREATE_TOPICS", True),
            kafka_replication_factor=_int(env, "KAFKA_REPLICATION_FACTOR", 1),
            llm_provider=llm_provider,
            openai_api_key=openai_key,
            openai_base_url=_get(env, "OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/"),
            openai_model=_get(env, "OPENAI_MODEL", "gpt-4o-mini"),
            openai_embed_model=_get(env, "OPENAI_EMBED_MODEL", "text-embedding-3-small"),
            anthropic_api_key=anthropic_key,
            anthropic_base_url=_get(env, "ANTHROPIC_BASE_URL", "https://api.anthropic.com").rstrip("/"),
            anthropic_model=_get(env, "ANTHROPIC_MODEL", "claude-sonnet-5-5"),
            embeddings_provider=embeddings,
            embedding_dim=_int(env, "EMBEDDING_DIM", 384),
            http_timeout_s=_float(env, "HTTP_TIMEOUT_S", 60.0),
            http_max_retries=_int(env, "HTTP_MAX_RETRIES", 3),
            price_input_per_mtok=_float(env, "LLM_PRICE_INPUT_PER_MTOK", 0.0),
            price_output_per_mtok=_float(env, "LLM_PRICE_OUTPUT_PER_MTOK", 0.0),
            summary_use_llm=_bool(env, "SUMMARY_USE_LLM", True),
            retrieval_top_k=_int(env, "RETRIEVAL_TOP_K", 24),
            context_token_budget=_int(env, "CONTEXT_TOKEN_BUDGET", 1800),
            context_max_tables=_int(env, "CONTEXT_MAX_TABLES", 6),
            context_max_examples=_int(env, "CONTEXT_MAX_EXAMPLES", 3),
            max_repairs=_int(env, "MAX_REPAIRS", 2),
            max_rows=_int(env, "MAX_ROWS", 500),
            max_sql_chars=_int(env, "MAX_SQL_CHARS", 8000),
            statement_timeout_ms=_int(env, "STATEMENT_TIMEOUT_MS", 5000),
            max_plan_cost=_float(env, "MAX_PLAN_COST", 2_000_000.0),
            max_plan_rows=_float(env, "MAX_PLAN_ROWS", 50_000_000.0),
            api_keys=parse_api_keys(_get(env, "SQLAGENT_API_KEYS", "")),
            require_api_keys=_bool(env, "REQUIRE_API_KEYS", False),
            result_cache_ttl_s=_int(env, "RESULT_CACHE_TTL_S", 600),
            llm_cache_ttl_s=_int(env, "LLM_CACHE_TTL_S", 7 * 24 * 3600),
            rate_limit_per_minute=_int(env, "RATE_LIMIT_PER_MINUTE", 60),
            path_prefix=prefix,
        )
        if settings.embedding_dim < 8:
            raise ConfigError("EMBEDDING_DIM must be at least 8")
        if not 0 <= settings.max_repairs <= 5:
            raise ConfigError("MAX_REPAIRS must be between 0 and 5")
        if settings.max_rows < 1 or settings.max_rows > 10_000:
            raise ConfigError("MAX_ROWS must be between 1 and 10000")
        if settings.statement_timeout_ms < 100:
            raise ConfigError("STATEMENT_TIMEOUT_MS must be at least 100")
        for name, value in (("WAREHOUSE_SCHEMA", settings.warehouse_schema), ("DB_SCHEMA", settings.db_schema)):
            if not value.replace("_", "a").isalnum() or not value[0].isalpha() or value.lower() != value:
                raise ConfigError(f"{name} must be a lower case identifier, got {value!r}")
        if not settings.reader_role.replace("_", "a").isalnum():
            raise ConfigError("WAREHOUSE_READER_ROLE must be an identifier")
        return settings

    def kafka_client_config(self) -> dict[str, str]:
        if not self.kafka_bootstrap_servers:
            raise ConfigError("KAFKA_BOOTSTRAP_SERVERS is not set")
        return {"bootstrap.servers": self.kafka_bootstrap_servers, **self.kafka.client_config()}
