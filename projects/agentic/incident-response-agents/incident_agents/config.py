# Author: Animesh Kumar Dubey

"""Settings from environment variables.

Everything has an offline default: without DATABASE_URL, REDIS_URL or KAFKA_BOOTSTRAP_SERVERS the
service keeps its state in memory (optionally snapshotted to a JSON file for the CLI) and publishes
events to an in-memory bus. The helpers at the bottom turn the platform settings into client
configuration for managed services (TLS Redis, Postgres sslmode, Kafka SASL_SSL).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field, replace
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

PROJECT_ROOT = Path(__file__).resolve().parent.parent

RISK_LEVELS = ("low", "medium", "high")


def _bool(value: str | None, default: bool) -> bool:
    if value is None or value == "":
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _int(env: dict[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    return default if raw in (None, "") else int(raw)


def _float(env: dict[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    return default if raw in (None, "") else float(raw)


@dataclass(frozen=True)
class Settings:
    # data
    scenarios_dir: Path = PROJECT_ROOT / "data" / "scenarios"
    runbooks_dir: Path = PROJECT_ROOT / "data" / "runbooks"
    history_file: Path = PROJECT_ROOT / "data" / "incident_history.yaml"
    schemas_dir: Path = PROJECT_ROOT / "schemas"
    state_file: Path | None = None  # JSON snapshot of the memory store (CLI only)

    # platform
    database_url: str | None = None
    db_schema: str = "public"
    db_pool_max: int = 5
    redis_url: str | None = None
    redis_key_prefix: str = "agent:"
    redis_ca_cert: str | None = None  # PEM; Memorystore's server CA for rediss://
    kafka_bootstrap_servers: str | None = None
    kafka_security_protocol: str = "PLAINTEXT"
    kafka_sasl_mechanism: str | None = None
    kafka_sasl_username: str | None = None
    kafka_sasl_password: str | None = None
    kafka_topic_prefix: str = "ops."
    kafka_group: str = "ops-agents"
    kafka_max_attempts: int = 3
    kafka_retry_backoff_ms: int = 200
    kafka_retry_backoff_max_ms: int = 5000
    ingest_mode: str = "sync"  # sync | kafka

    # models
    llm_provider: str = "standin"  # standin | reckless | openai | anthropic
    openai_api_key: str | None = None
    openai_model: str = "gpt-4o-mini"
    openai_base_url: str = "https://api.openai.com/v1"
    openai_embed_model: str = "text-embedding-3-small"
    anthropic_api_key: str | None = None
    anthropic_model: str = "claude-sonnet-5-5"
    anthropic_base_url: str = "https://api.anthropic.com/v1"
    embeddings_provider: str = "hashing"  # hashing | openai
    embedding_dim: int = 384
    http_timeout_s: float = 120.0
    llm_max_retries: int = 2
    llm_rate_limit_per_min: int = 120

    # orchestration budgets
    max_steps: int = 40
    max_tool_calls: int = 30
    max_tokens: int = 120_000
    max_wall_clock_s: float = 300.0
    max_investigation_rounds: int = 3
    max_react_iterations: int = 14
    max_run_age_s: int = 86_400  # an older unfinished run goes to a human and does not act

    # policy and safety
    dry_run: bool = False
    auto_approve_max_risk: str = "medium"
    blast_radius_max: int = 5
    max_actions_per_incident: int = 3
    action_rate_limit: int = 10
    action_rate_window_s: int = 600
    deny_targets: tuple[str, ...] = ("*-db",)
    max_scale_factor: float = 2.0
    max_restart_batch_percent: int = 50
    approver_api_keys: tuple[str, ...] = ()

    # coordination
    lock_ttl_ms: int = 60_000
    dedup_window_s: int = 900
    scratchpad_ttl_s: int = 3600

    # simulation clock
    approval_wait_sim_minutes: int = 5

    extra: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Settings:
        env = dict(os.environ if env is None else env)
        openai_key = env.get("OPENAI_API_KEY") or None
        anthropic_key = env.get("ANTHROPIC_API_KEY") or None
        provider = env.get("LLM_PROVIDER") or (
            "anthropic" if anthropic_key else "openai" if openai_key else "standin"
        )
        embeddings = env.get("EMBEDDINGS_PROVIDER") or ("openai" if openai_key else "hashing")
        state_file = env.get("AGENTOPS_STATE_FILE")
        deny = tuple(t.strip() for t in env.get("DENY_TARGETS", "*-db").split(",") if t.strip())
        keys = tuple(k.strip() for k in env.get("APPROVER_API_KEYS", "").split(",") if k.strip())
        risk = env.get("AUTO_APPROVE_MAX_RISK", "medium").lower()
        if risk not in RISK_LEVELS + ("none",):
            raise ValueError(
                f"AUTO_APPROVE_MAX_RISK must be none, low, medium or high, got {risk!r}"
            )
        mode = env.get("INGEST_MODE", "sync")
        if mode not in {"sync", "kafka"}:
            raise ValueError(f"INGEST_MODE must be sync or kafka, got {mode!r}")
        max_run_age = _int(env, "MAX_RUN_AGE_S", 86_400)
        if max_run_age <= 0:
            raise ValueError(f"MAX_RUN_AGE_S must be positive, got {max_run_age}")
        return cls(
            state_file=Path(state_file) if state_file else None,
            database_url=env.get("DATABASE_URL") or None,
            db_schema=env.get("DB_SCHEMA", "public"),
            db_pool_max=_int(env, "DB_POOL_MAX", 5),
            redis_url=env.get("REDIS_URL") or None,
            redis_key_prefix=env.get("REDIS_KEY_PREFIX", "agent:"),
            redis_ca_cert=env.get("REDIS_CA_CERT") or None,
            kafka_bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS") or None,
            kafka_security_protocol=env.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").upper(),
            kafka_sasl_mechanism=env.get("KAFKA_SASL_MECHANISM") or None,
            kafka_sasl_username=env.get("KAFKA_SASL_USERNAME") or None,
            kafka_sasl_password=env.get("KAFKA_SASL_PASSWORD") or None,
            kafka_topic_prefix=env.get("KAFKA_TOPIC_PREFIX", "ops."),
            kafka_group=env.get("KAFKA_GROUP", "ops-agents"),
            kafka_max_attempts=_int(env, "KAFKA_MAX_ATTEMPTS", 3),
            kafka_retry_backoff_ms=_int(env, "KAFKA_RETRY_BACKOFF_MS", 200),
            kafka_retry_backoff_max_ms=_int(env, "KAFKA_RETRY_BACKOFF_MAX_MS", 5000),
            ingest_mode=mode,
            llm_provider=provider,
            openai_api_key=openai_key,
            openai_model=env.get("OPENAI_MODEL", "gpt-4o-mini"),
            openai_base_url=env.get("OPENAI_BASE_URL", "https://api.openai.com/v1"),
            openai_embed_model=env.get("OPENAI_EMBED_MODEL", "text-embedding-3-small"),
            anthropic_api_key=anthropic_key,
            anthropic_model=env.get("ANTHROPIC_MODEL", "claude-sonnet-5-5"),
            anthropic_base_url=env.get("ANTHROPIC_BASE_URL", "https://api.anthropic.com/v1"),
            embeddings_provider=embeddings,
            http_timeout_s=_float(env, "HTTP_TIMEOUT_S", 120.0),
            llm_max_retries=_int(env, "LLM_MAX_RETRIES", 2),
            llm_rate_limit_per_min=_int(env, "LLM_RATE_LIMIT_PER_MIN", 120),
            max_steps=_int(env, "MAX_STEPS", 40),
            max_tool_calls=_int(env, "MAX_TOOL_CALLS", 30),
            max_tokens=_int(env, "MAX_TOKENS", 120_000),
            max_wall_clock_s=_float(env, "MAX_WALL_CLOCK_S", 300.0),
            max_run_age_s=max_run_age,
            dry_run=_bool(env.get("DRY_RUN"), False),
            auto_approve_max_risk=risk,
            blast_radius_max=_int(env, "BLAST_RADIUS_MAX", 5),
            max_actions_per_incident=_int(env, "MAX_ACTIONS_PER_INCIDENT", 3),
            action_rate_limit=_int(env, "ACTION_RATE_LIMIT", 10),
            action_rate_window_s=_int(env, "ACTION_RATE_WINDOW_S", 600),
            deny_targets=deny,
            approver_api_keys=keys,
            lock_ttl_ms=_int(env, "LOCK_TTL_MS", 60_000),
            dedup_window_s=_int(env, "DEDUP_WINDOW_S", 900),
            approval_wait_sim_minutes=_int(env, "APPROVAL_WAIT_SIM_MINUTES", 5),
        )

    def with_(self, **changes) -> Settings:
        return replace(self, **changes)

    def topic(self, name: str) -> str:
        return f"{self.kafka_topic_prefix}{name}"


# Client configuration for managed services -------------------------------------------------------


def kafka_client_config(settings: Settings) -> dict[str, str]:
    """librdkafka settings for the broker, including SASL and TLS for managed Kafka.

    PLAINTEXT locally; MSK (SASL_SSL with SCRAM or TLS on 9094/9096), Event Hubs (SASL_SSL PLAIN
    with the connection string as password) and Google Managed Kafka (SASL_SSL PLAIN or
    OAUTHBEARER).
    """
    if not settings.kafka_bootstrap_servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS is not set")
    protocol = settings.kafka_security_protocol
    if protocol not in {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"}:
        raise ValueError(f"unsupported KAFKA_SECURITY_PROTOCOL {protocol!r}")
    conf = {"bootstrap.servers": settings.kafka_bootstrap_servers, "security.protocol": protocol}
    if protocol.startswith("SASL"):
        mechanism = (settings.kafka_sasl_mechanism or "PLAIN").upper()
        if mechanism not in {"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER"}:
            raise ValueError(f"unsupported KAFKA_SASL_MECHANISM {mechanism!r}")
        conf["sasl.mechanisms"] = mechanism
        if mechanism == "OAUTHBEARER":
            # librdkafka's OIDC client credentials flow; token endpoint and client come from env
            conf["sasl.oauthbearer.method"] = "oidc"
        else:
            if not settings.kafka_sasl_username or not settings.kafka_sasl_password:
                raise ValueError("SASL needs KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")
            conf["sasl.username"] = settings.kafka_sasl_username
            conf["sasl.password"] = settings.kafka_sasl_password
    return conf


def redis_uses_tls(url: str) -> bool:
    """rediss:// means TLS (ElastiCache in transit encryption, Azure Cache on 6380, Memorystore)."""
    return urlsplit(url).scheme == "rediss"


def postgres_sslmode(url: str) -> str:
    """The sslmode a Postgres URL asks for (psycopg passes it to libpq unchanged)."""
    query = parse_qs(urlsplit(url).query)
    return query.get("sslmode", ["prefer"])[0]


def redact_url(url: str | None) -> str | None:
    if not url:
        return url
    parts = urlsplit(url)
    if parts.password:
        netloc = parts.netloc.replace(f":{parts.password}@", ":***@")
        return parts._replace(netloc=netloc).geturl()
    return url
